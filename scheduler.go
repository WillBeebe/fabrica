package fabrica

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
)

type accelState struct {
	model   string
	vramMiB int64
	total   int64
	used    int64
}

type machineState struct {
	id              string
	labels          map[string]string
	cordoned        bool
	cpuTotal        int64
	cpuUsed         int64
	memTotal        int64
	memUsed         int64
	accelOrder      []string
	accels          map[string]*accelState
	accelTotalUnits int64
	accelUsedUnits  int64
	cost            CostModel
	activeCount     int
}

type requestRecord struct {
	fingerprint   string
	reservationID string
}

// Scheduler coordinates deterministic, time-bounded compute reservations across
// a fixed local machine inventory. All exported methods are safe for concurrent
// use by multiple goroutines.
type Scheduler struct {
	mu             sync.Mutex
	clock          Clock
	defaultPacking PackingPolicy
	totalBudget    int64
	totalSpent     int64
	ownerBudgets   map[string]int64
	ownerSpent     map[string]int64
	machineOrder   []string
	machines       map[string]*machineState
	nextSeq        uint64
	byID           map[string]*Reservation
	active         map[string]*Reservation
	byRequestID    map[string]requestRecord
}

// Option configures a Scheduler constructed by NewScheduler.
type Option func(*schedulerConfig)

type schedulerConfig struct {
	clock Clock
}

// WithClock configures the Clock used for reservation timestamps and expiry.
func WithClock(clock Clock) Option {
	return func(cfg *schedulerConfig) {
		if clock != nil {
			cfg.clock = clock
		}
	}
}

// ValidateInventory validates inv for structural correctness and integer
// overflow safety without constructing a Scheduler.
func ValidateInventory(inv Inventory) error {
	if len(inv.Machines) == 0 {
		return fmt.Errorf("%w: at least one machine is required", ErrInvalidInventory)
	}
	if !inv.DefaultPacking.Valid() {
		return fmt.Errorf("%w: unsupported default_packing %q", ErrInvalidInventory, inv.DefaultPacking)
	}
	if inv.TotalBudget < 0 {
		return fmt.Errorf("%w: total_budget must be non-negative", ErrInvalidInventory)
	}
	for owner, limit := range inv.OwnerBudgets {
		if strings.TrimSpace(owner) == "" {
			return fmt.Errorf("%w: owner_budgets contains empty owner", ErrInvalidInventory)
		}
		if limit < 0 {
			return fmt.Errorf("%w: owner_budgets[%q] must be non-negative", ErrInvalidInventory, owner)
		}
	}

	seenMachines := make(map[string]struct{}, len(inv.Machines))
	var clusterCPU, clusterMem, clusterAccel int64

	for i, m := range inv.Machines {
		if strings.TrimSpace(m.ID) == "" || m.ID != strings.TrimSpace(m.ID) {
			return fmt.Errorf("%w: machine[%d] has empty or padded id %q", ErrInvalidInventory, i, m.ID)
		}
		if _, dup := seenMachines[m.ID]; dup {
			return fmt.Errorf("%w: duplicate machine id %q", ErrInvalidInventory, m.ID)
		}
		seenMachines[m.ID] = struct{}{}

		if m.CPUMilli < 0 {
			return fmt.Errorf("%w: machine %q has negative cpu_milli", ErrInvalidInventory, m.ID)
		}
		if m.MemoryMiB < 0 {
			return fmt.Errorf("%w: machine %q has negative memory_mib", ErrInvalidInventory, m.ID)
		}
		if m.Cost.BasePerSec < 0 || m.Cost.CPUCorePerSec < 0 || m.Cost.MemoryGiBPerSec < 0 {
			return fmt.Errorf("%w: machine %q has negative cost rate", ErrInvalidInventory, m.ID)
		}
		for model, rate := range m.Cost.AccelPerUnitPerSec {
			if strings.TrimSpace(model) == "" {
				return fmt.Errorf("%w: machine %q has empty accelerator cost key", ErrInvalidInventory, m.ID)
			}
			if rate < 0 {
				return fmt.Errorf("%w: machine %q has negative accelerator cost rate for %q", ErrInvalidInventory, m.ID, model)
			}
		}

		seenModels := make(map[string]struct{}, len(m.Accelerators))
		var machineAccel int64
		for j, a := range m.Accelerators {
			if strings.TrimSpace(a.Model) == "" || a.Model != strings.TrimSpace(a.Model) {
				return fmt.Errorf("%w: machine %q accelerator[%d] has empty or padded model", ErrInvalidInventory, m.ID, j)
			}
			if _, dup := seenModels[a.Model]; dup {
				return fmt.Errorf("%w: machine %q has duplicate accelerator model %q", ErrInvalidInventory, m.ID, a.Model)
			}
			seenModels[a.Model] = struct{}{}
			if a.Count <= 0 {
				return fmt.Errorf("%w: machine %q accelerator %q count must be positive", ErrInvalidInventory, m.ID, a.Model)
			}
			if a.VRAMMiB < 0 {
				return fmt.Errorf("%w: machine %q accelerator %q vram_mib must be non-negative", ErrInvalidInventory, m.ID, a.Model)
			}
			var err error
			machineAccel, err = checkedAddInt64(machineAccel, a.Count)
			if err != nil {
				return fmt.Errorf("%w: machine %q accelerator count sum overflows", err, m.ID)
			}
		}

		if m.CPUMilli == 0 && m.MemoryMiB == 0 && machineAccel == 0 {
			return fmt.Errorf("%w: machine %q must advertise positive CPU, memory, or accelerator capacity", ErrInvalidInventory, m.ID)
		}

		var err error
		clusterCPU, err = checkedAddInt64(clusterCPU, m.CPUMilli)
		if err != nil {
			return fmt.Errorf("%w: cluster total cpu_milli overflows", err)
		}
		clusterMem, err = checkedAddInt64(clusterMem, m.MemoryMiB)
		if err != nil {
			return fmt.Errorf("%w: cluster total memory_mib overflows", err)
		}
		clusterAccel, err = checkedAddInt64(clusterAccel, machineAccel)
		if err != nil {
			return fmt.Errorf("%w: cluster total accelerator count overflows", err)
		}
	}
	return nil
}

// NewScheduler constructs a new Scheduler from inv.
func NewScheduler(inv Inventory, opts ...Option) (*Scheduler, error) {
	if err := ValidateInventory(inv); err != nil {
		return nil, err
	}
	cfg := schedulerConfig{clock: RealClock{}}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	s := &Scheduler{
		clock:          cfg.clock,
		defaultPacking: inv.DefaultPacking.normalized(),
		totalBudget:    inv.TotalBudget,
		ownerBudgets:   make(map[string]int64, len(inv.OwnerBudgets)),
		ownerSpent:     make(map[string]int64, len(inv.OwnerBudgets)),
		machineOrder:   make([]string, 0, len(inv.Machines)),
		machines:       make(map[string]*machineState, len(inv.Machines)),
		byID:           make(map[string]*Reservation),
		active:         make(map[string]*Reservation),
		byRequestID:    make(map[string]requestRecord),
	}
	maps.Copy(s.ownerBudgets, inv.OwnerBudgets)

	for _, m := range inv.Machines {
		ms := &machineState{
			id:       m.ID,
			labels:   cloneStringMap(m.Labels),
			cordoned: m.Cordoned,
			cpuTotal: m.CPUMilli,
			memTotal: m.MemoryMiB,
			accels:   make(map[string]*accelState, len(m.Accelerators)),
			cost: CostModel{
				BasePerSec:         m.Cost.BasePerSec,
				CPUCorePerSec:      m.Cost.CPUCorePerSec,
				MemoryGiBPerSec:    m.Cost.MemoryGiBPerSec,
				AccelPerUnitPerSec: cloneInt64Map(m.Cost.AccelPerUnitPerSec),
			},
		}
		for _, a := range m.Accelerators {
			ms.accels[a.Model] = &accelState{
				model:   a.Model,
				vramMiB: a.VRAMMiB,
				total:   a.Count,
			}
			ms.accelOrder = append(ms.accelOrder, a.Model)
			ms.accelTotalUnits += a.Count
		}
		slices.Sort(ms.accelOrder)
		s.machines[m.ID] = ms
		s.machineOrder = append(s.machineOrder, m.ID)
	}
	slices.Sort(s.machineOrder)
	return s, nil
}

type normalizedRequest struct {
	requestID       string
	owner           string
	cpuMilli        int64
	memMiB          int64
	ttl             time.Duration
	billableSec     int64
	maxBudget       int64
	packing         PackingPolicy
	requiredLabels  map[string]string
	forbiddenLabels map[string]string
	allowedSet      map[string]struct{}
	excludedSet     map[string]struct{}
	exactAccels     []AcceleratorRequirement
	wildcardAccels  []AcceleratorRequirement
	totalAccelUnits int64
	fingerprint     string
}

func (s *Scheduler) normalizeRequest(req ReserveRequest) (normalizedRequest, error) {
	if strings.TrimSpace(req.RequestID) == "" || req.RequestID != strings.TrimSpace(req.RequestID) {
		return normalizedRequest{}, fmt.Errorf("%w: request_id must be non-empty without surrounding whitespace", ErrInvalidRequest)
	}
	if strings.TrimSpace(req.Owner) == "" || req.Owner != strings.TrimSpace(req.Owner) {
		return normalizedRequest{}, fmt.Errorf("%w: owner must be non-empty without surrounding whitespace", ErrInvalidRequest)
	}
	if req.CPUMilli < 0 {
		return normalizedRequest{}, fmt.Errorf("%w: cpu_milli must be non-negative", ErrInvalidRequest)
	}
	if req.MemoryMiB < 0 {
		return normalizedRequest{}, fmt.Errorf("%w: memory_mib must be non-negative", ErrInvalidRequest)
	}
	if req.MaxBudget < 0 {
		return normalizedRequest{}, fmt.Errorf("%w: max_budget must be non-negative", ErrInvalidRequest)
	}
	if !req.Packing.Valid() {
		return normalizedRequest{}, fmt.Errorf("%w: unsupported packing policy %q", ErrInvalidRequest, req.Packing)
	}

	var ttl time.Duration
	switch {
	case req.TTL != 0 && req.DurationSeconds != 0:
		fromSec, err := durationFromSeconds(req.DurationSeconds)
		if err != nil {
			return normalizedRequest{}, fmt.Errorf("%w: invalid duration_seconds", err)
		}
		if req.TTL != fromSec {
			return normalizedRequest{}, fmt.Errorf("%w: conflicting ttl and duration_seconds", ErrInvalidRequest)
		}
		ttl = req.TTL
	case req.TTL != 0:
		if req.TTL < 0 {
			return normalizedRequest{}, fmt.Errorf("%w: ttl must be positive", ErrInvalidRequest)
		}
		ttl = req.TTL
	default:
		fromSec, err := durationFromSeconds(req.DurationSeconds)
		if err != nil {
			return normalizedRequest{}, fmt.Errorf("%w: duration_seconds must be positive", err)
		}
		ttl = fromSec
	}

	billableSec, err := ceilSeconds(ttl)
	if err != nil {
		return normalizedRequest{}, err
	}

	packing := req.Packing
	if packing == "" {
		packing = s.defaultPacking
	}

	seenExact := make(map[string]struct{})
	var exactAccels, wildcardAccels []AcceleratorRequirement
	var totalAccel int64
	for i, a := range req.Accelerators {
		if a.Model != strings.TrimSpace(a.Model) {
			return normalizedRequest{}, fmt.Errorf("%w: accelerators[%d].model has surrounding whitespace", ErrInvalidRequest, i)
		}
		if a.Count <= 0 {
			return normalizedRequest{}, fmt.Errorf("%w: accelerators[%d].count must be positive", ErrInvalidRequest, i)
		}
		if a.MinVRAMMiB < 0 {
			return normalizedRequest{}, fmt.Errorf("%w: accelerators[%d].min_vram_mib must be non-negative", ErrInvalidRequest, i)
		}
		totalAccel, err = checkedAddInt64(totalAccel, a.Count)
		if err != nil {
			return normalizedRequest{}, fmt.Errorf("%w: requested accelerator count overflows", err)
		}
		if a.Model != "" {
			if _, dup := seenExact[a.Model]; dup {
				return normalizedRequest{}, fmt.Errorf("%w: duplicate accelerator model %q in request", ErrInvalidRequest, a.Model)
			}
			seenExact[a.Model] = struct{}{}
			exactAccels = append(exactAccels, a)
		} else {
			wildcardAccels = append(wildcardAccels, a)
		}
	}

	if req.CPUMilli == 0 && req.MemoryMiB == 0 && totalAccel == 0 {
		return normalizedRequest{}, fmt.Errorf("%w: request must ask for positive CPU, memory, or accelerators", ErrInvalidRequest)
	}

	slices.SortFunc(exactAccels, func(a, b AcceleratorRequirement) int {
		return strings.Compare(a.Model, b.Model)
	})
	slices.SortFunc(wildcardAccels, func(a, b AcceleratorRequirement) int {
		if a.MinVRAMMiB != b.MinVRAMMiB {
			if a.MinVRAMMiB > b.MinVRAMMiB {
				return -1
			}
			return 1
		}
		if a.Count != b.Count {
			if a.Count > b.Count {
				return -1
			}
			return 1
		}
		return 0
	})

	allowedSet := make(map[string]struct{}, len(req.AllowedMachines))
	for _, id := range req.AllowedMachines {
		if strings.TrimSpace(id) == "" {
			return normalizedRequest{}, fmt.Errorf("%w: allowed_machines contains empty id", ErrInvalidRequest)
		}
		allowedSet[id] = struct{}{}
	}
	excludedSet := make(map[string]struct{}, len(req.ExcludedMachines))
	for _, id := range req.ExcludedMachines {
		if strings.TrimSpace(id) == "" {
			return normalizedRequest{}, fmt.Errorf("%w: excluded_machines contains empty id", ErrInvalidRequest)
		}
		excludedSet[id] = struct{}{}
	}

	nr := normalizedRequest{
		requestID:       req.RequestID,
		owner:           req.Owner,
		cpuMilli:        req.CPUMilli,
		memMiB:          req.MemoryMiB,
		ttl:             ttl,
		billableSec:     billableSec,
		maxBudget:       req.MaxBudget,
		packing:         packing,
		requiredLabels:  cloneStringMap(req.RequiredLabels),
		forbiddenLabels: cloneStringMap(req.ForbiddenLabels),
		allowedSet:      allowedSet,
		excludedSet:     excludedSet,
		exactAccels:     exactAccels,
		wildcardAccels:  wildcardAccels,
		totalAccelUnits: totalAccel,
	}
	nr.fingerprint = fingerprintRequest(nr)
	return nr, nil
}

func fingerprintRequest(nr normalizedRequest) string {
	h := sha256.New()
	fmt.Fprintf(h, "req=%q\nowner=%q\ncpu=%d\nmem=%d\nttl=%d\nmax_budget=%d\npacking=%q\n",
		nr.requestID, nr.owner, nr.cpuMilli, nr.memMiB, nr.ttl.Nanoseconds(), nr.maxBudget, nr.packing)

	writeSortedMap(h, "req_labels", nr.requiredLabels)
	writeSortedMap(h, "forbid_labels", nr.forbiddenLabels)
	writeSortedSet(h, "allowed", nr.allowedSet)
	writeSortedSet(h, "excluded", nr.excludedSet)

	fmt.Fprintf(h, "exact_accels=%d\n", len(nr.exactAccels))
	for _, a := range nr.exactAccels {
		fmt.Fprintf(h, "  %q:%d:%d\n", a.Model, a.Count, a.MinVRAMMiB)
	}
	fmt.Fprintf(h, "wild_accels=%d\n", len(nr.wildcardAccels))
	for _, a := range nr.wildcardAccels {
		fmt.Fprintf(h, "  *:%d:%d\n", a.Count, a.MinVRAMMiB)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func writeSortedMap(h interface{ Write([]byte) (int, error) }, label string, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	fmt.Fprintf(h, "%s=%d\n", label, len(keys))
	for _, k := range keys {
		fmt.Fprintf(h, "  %q=%q\n", k, m[k])
	}
}

func writeSortedSet(h interface{ Write([]byte) (int, error) }, label string, set map[string]struct{}) {
	items := make([]string, 0, len(set))
	for item := range set {
		items = append(items, item)
	}
	slices.Sort(items)
	fmt.Fprintf(h, "%s=%d\n", label, len(items))
	for _, item := range items {
		fmt.Fprintf(h, "  %q\n", item)
	}
}

// Reserve attempts to place req onto a single eligible machine according to
// constraints, deterministic packing, available capacity, and credit budgets.
//
// Idempotency and conflict semantics:
//   - If req.RequestID was previously granted with identical normalized
//     parameters, Reserve returns a copy of the original Reservation with
//     Replayed=true without allocating additional capacity or budget.
//   - If req.RequestID was previously granted with different parameters,
//     Reserve returns ErrRequestConflict (even if the original lease has
//     already expired or been released).
//   - Failed reservation attempts do not bind RequestID, allowing callers to
//     retry once capacity becomes available.
func (s *Scheduler) Reserve(req ReserveRequest) (Reservation, error) {
	nr, err := s.normalizeRequest(req)
	if err != nil {
		return Reservation{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now().UTC()
	s.expireLocked(now)

	// Check idempotency / conflict before checking expiry overflow or capacity.
	if rec, exists := s.byRequestID[nr.requestID]; exists {
		if rec.fingerprint != nr.fingerprint {
			return Reservation{}, fmt.Errorf("%w: request_id %q already bound to different parameters", ErrRequestConflict, nr.requestID)
		}
		orig := cloneReservation(s.byID[rec.reservationID])
		orig.Replayed = true
		return orig, nil
	}

	expiresAt, err := checkedAddTime(now, nr.ttl)
	if err != nil {
		return Reservation{}, fmt.Errorf("%w: reservation expiry timestamp overflows", err)
	}

	best, err := s.selectCandidateLocked(nr)
	if err != nil {
		return Reservation{}, err
	}

	// Commit capacity and budget atomically under s.mu.
	m := best.machine
	newCPUUsed, err := checkedAddInt64(m.cpuUsed, nr.cpuMilli)
	if err != nil || newCPUUsed > m.cpuTotal {
		return Reservation{}, ErrOverflow
	}
	newMemUsed, err := checkedAddInt64(m.memUsed, nr.memMiB)
	if err != nil || newMemUsed > m.memTotal {
		return Reservation{}, ErrOverflow
	}
	newAccelTotalUsed, err := checkedAddInt64(m.accelUsedUnits, nr.totalAccelUnits)
	if err != nil || newAccelTotalUsed > m.accelTotalUnits {
		return Reservation{}, ErrOverflow
	}
	newOwnerSpent, err := checkedAddInt64(s.ownerSpent[nr.owner], best.cost)
	if err != nil {
		return Reservation{}, ErrOverflow
	}
	newTotalSpent, err := checkedAddInt64(s.totalSpent, best.cost)
	if err != nil {
		return Reservation{}, ErrOverflow
	}

	m.cpuUsed = newCPUUsed
	m.memUsed = newMemUsed
	m.accelUsedUnits = newAccelTotalUsed
	for _, g := range best.grants {
		as := m.accels[g.Model]
		as.used += g.Count
	}
	m.activeCount++
	s.ownerSpent[nr.owner] = newOwnerSpent
	s.totalSpent = newTotalSpent

	s.nextSeq++
	resID := fmt.Sprintf("res-%06d", s.nextSeq)
	res := &Reservation{
		ID:              resID,
		RequestID:       nr.requestID,
		Owner:           nr.owner,
		MachineID:       m.id,
		CPUMilli:        nr.cpuMilli,
		MemoryMiB:       nr.memMiB,
		Accelerators:    best.grants,
		CreatedAt:       now,
		ExpiresAt:       expiresAt,
		DurationSeconds: nr.billableSec,
		Cost:            best.cost,
		FinalCost:       best.cost,
		Packing:         nr.packing,
		Status:          StatusActive,
	}
	s.byID[resID] = res
	s.active[resID] = res
	s.byRequestID[nr.requestID] = requestRecord{
		fingerprint:   nr.fingerprint,
		reservationID: resID,
	}

	return cloneReservation(res), nil
}

// Plan evaluates req against the current scheduler state without mutating
// capacity, budgets, or RequestID records. It returns the prospective
// Reservation (with ID="plan") or the exact scheduling error.
func (s *Scheduler) Plan(req ReserveRequest) (Reservation, error) {
	nr, err := s.normalizeRequest(req)
	if err != nil {
		return Reservation{}, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now().UTC()
	s.expireLocked(now)

	expiresAt, err := checkedAddTime(now, nr.ttl)
	if err != nil {
		return Reservation{}, fmt.Errorf("%w: reservation expiry timestamp overflows", err)
	}

	best, err := s.selectCandidateLocked(nr)
	if err != nil {
		return Reservation{}, err
	}
	return Reservation{
		ID:              "plan",
		RequestID:       nr.requestID,
		Owner:           nr.owner,
		MachineID:       best.machine.id,
		CPUMilli:        nr.cpuMilli,
		MemoryMiB:       nr.memMiB,
		Accelerators:    best.grants,
		CreatedAt:       now,
		ExpiresAt:       expiresAt,
		DurationSeconds: nr.billableSec,
		Cost:            best.cost,
		FinalCost:       best.cost,
		Packing:         nr.packing,
		Status:          StatusActive,
	}, nil
}

type scoredCandidate struct {
	machine     *machineState
	grants      []AcceleratorGrant
	cost        int64
	accelWaste  int64
	residualPPM uint64
}

func (s *Scheduler) selectCandidateLocked(nr normalizedRequest) (scoredCandidate, error) {
	var (
		matchedStatic     int
		sawBudgetExceeded bool
		sawOverflow       bool
		candidates        []scoredCandidate
	)

	for _, id := range s.machineOrder {
		m := s.machines[id]
		if !matchesStaticConstraints(m, nr) {
			continue
		}
		matchedStatic++

		freeCPU := m.cpuTotal - m.cpuUsed
		freeMem := m.memTotal - m.memUsed
		if nr.cpuMilli > freeCPU || nr.memMiB > freeMem {
			continue
		}

		grants, ok := matchDynamicAccelerators(m, nr)
		if !ok {
			continue
		}

		cost, err := estimateMachineCost(m, nr.cpuMilli, nr.memMiB, grants, nr.billableSec)
		if err != nil {
			sawOverflow = true
			continue
		}

		if nr.maxBudget > 0 && cost > nr.maxBudget {
			sawBudgetExceeded = true
			continue
		}

		if ownerLimit, hasLimit := s.ownerBudgets[nr.owner]; hasLimit && ownerLimit > 0 {
			projected, err := checkedAddInt64(s.ownerSpent[nr.owner], cost)
			if err != nil {
				sawOverflow = true
				continue
			}
			if projected > ownerLimit {
				sawBudgetExceeded = true
				continue
			}
		}

		if s.totalBudget > 0 {
			projected, err := checkedAddInt64(s.totalSpent, cost)
			if err != nil {
				sawOverflow = true
				continue
			}
			if projected > s.totalBudget {
				sawBudgetExceeded = true
				continue
			}
		}

		freeCPUAfter := freeCPU - nr.cpuMilli
		freeMemAfter := freeMem - nr.memMiB
		freeAccelAfter := (m.accelTotalUnits - m.accelUsedUnits) - nr.totalAccelUnits

		residualPPM := ratioPPM(freeCPUAfter, m.cpuTotal) +
			ratioPPM(freeMemAfter, m.memTotal) +
			ratioPPM(freeAccelAfter, m.accelTotalUnits)

		var accelWaste int64
		if nr.totalAccelUnits == 0 {
			accelWaste = m.accelTotalUnits - m.accelUsedUnits
		}

		candidates = append(candidates, scoredCandidate{
			machine:     m,
			grants:      grants,
			cost:        cost,
			accelWaste:  accelWaste,
			residualPPM: residualPPM,
		})
	}

	if len(candidates) == 0 {
		switch {
		case matchedStatic == 0:
			return scoredCandidate{}, ErrNoMatchingMachine
		case sawOverflow:
			return scoredCandidate{}, ErrOverflow
		case sawBudgetExceeded:
			return scoredCandidate{}, ErrBudgetExceeded
		default:
			return scoredCandidate{}, ErrInsufficientCapacity
		}
	}

	best := candidates[0]
	for _, cand := range candidates[1:] {
		if candidateBetter(cand, best, nr.packing) {
			best = cand
		}
	}
	return best, nil
}

func candidateBetter(a, b scoredCandidate, policy PackingPolicy) bool {
	switch policy {
	case PackingLowestCost:
		if a.cost != b.cost {
			return a.cost < b.cost
		}
		if a.accelWaste != b.accelWaste {
			return a.accelWaste < b.accelWaste
		}
		if a.residualPPM != b.residualPPM {
			return a.residualPPM < b.residualPPM
		}
		return a.machine.id < b.machine.id

	case PackingLeastAllocated:
		if a.residualPPM != b.residualPPM {
			return a.residualPPM > b.residualPPM
		}
		if a.cost != b.cost {
			return a.cost < b.cost
		}
		return a.machine.id < b.machine.id

	default: // PackingBestFit
		if a.accelWaste != b.accelWaste {
			return a.accelWaste < b.accelWaste
		}
		if a.residualPPM != b.residualPPM {
			return a.residualPPM < b.residualPPM
		}
		if a.cost != b.cost {
			return a.cost < b.cost
		}
		return a.machine.id < b.machine.id
	}
}

func matchesStaticConstraints(m *machineState, nr normalizedRequest) bool {
	if m.cordoned {
		return false
	}
	if len(nr.allowedSet) > 0 {
		if _, ok := nr.allowedSet[m.id]; !ok {
			return false
		}
	}
	if _, excluded := nr.excludedSet[m.id]; excluded {
		return false
	}
	for k, want := range nr.requiredLabels {
		if got, ok := m.labels[k]; !ok || got != want {
			return false
		}
	}
	for k, forbid := range nr.forbiddenLabels {
		if got, ok := m.labels[k]; ok && got == forbid {
			return false
		}
	}
	// Verify machine physically possesses requested accelerator models / VRAM tiers.
	for _, req := range nr.exactAccels {
		as, ok := m.accels[req.Model]
		if !ok || as.vramMiB < req.MinVRAMMiB {
			return false
		}
	}
	for _, req := range nr.wildcardAccels {
		foundPool := false
		for _, model := range m.accelOrder {
			if m.accels[model].vramMiB >= req.MinVRAMMiB {
				foundPool = true
				break
			}
		}
		if !foundPool {
			return false
		}
	}
	return true
}

func matchDynamicAccelerators(m *machineState, nr normalizedRequest) ([]AcceleratorGrant, bool) {
	if nr.totalAccelUnits == 0 {
		return nil, true
	}
	freeByModel := make(map[string]int64, len(m.accels))
	for _, model := range m.accelOrder {
		as := m.accels[model]
		freeByModel[model] = as.total - as.used
	}
	assigned := make(map[string]int64)

	for _, req := range nr.exactAccels {
		as, ok := m.accels[req.Model]
		if !ok || as.vramMiB < req.MinVRAMMiB || freeByModel[req.Model] < req.Count {
			return nil, false
		}
		freeByModel[req.Model] -= req.Count
		assigned[req.Model] += req.Count
	}

	for _, req := range nr.wildcardAccels {
		var bestModel string
		var bestVRAM, bestFree int64
		for _, model := range m.accelOrder {
			as := m.accels[model]
			free := freeByModel[model]
			if as.vramMiB < req.MinVRAMMiB || free < req.Count {
				continue
			}
			if bestModel == "" ||
				as.vramMiB < bestVRAM ||
				(as.vramMiB == bestVRAM && free < bestFree) ||
				(as.vramMiB == bestVRAM && free == bestFree && model < bestModel) {
				bestModel = model
				bestVRAM = as.vramMiB
				bestFree = free
			}
		}
		if bestModel == "" {
			return nil, false
		}
		freeByModel[bestModel] -= req.Count
		assigned[bestModel] += req.Count
	}

	models := make([]string, 0, len(assigned))
	for model := range assigned {
		models = append(models, model)
	}
	slices.Sort(models)

	grants := make([]AcceleratorGrant, 0, len(models))
	for _, model := range models {
		grants = append(grants, AcceleratorGrant{
			Model:   model,
			Count:   assigned[model],
			VRAMMiB: m.accels[model].vramMiB,
		})
	}
	return grants, true
}

func estimateMachineCost(m *machineState, cpuMilli, memMiB int64, grants []AcceleratorGrant, durationSec int64) (int64, error) {
	if durationSec == 0 {
		return 0, nil
	}
	if durationSec < 0 {
		return 0, ErrInvalidRequest
	}

	total, err := checkedMulNonNegInt64(m.cost.BasePerSec, durationSec)
	if err != nil {
		return 0, err
	}

	cpuPerSec, err := checkedCeilDivMulNonNeg(cpuMilli, m.cost.CPUCorePerSec, 1000)
	if err != nil {
		return 0, err
	}
	cpuCost, err := checkedMulNonNegInt64(cpuPerSec, durationSec)
	if err != nil {
		return 0, err
	}
	total, err = checkedAddInt64(total, cpuCost)
	if err != nil {
		return 0, err
	}

	memPerSec, err := checkedCeilDivMulNonNeg(memMiB, m.cost.MemoryGiBPerSec, 1024)
	if err != nil {
		return 0, err
	}
	memCost, err := checkedMulNonNegInt64(memPerSec, durationSec)
	if err != nil {
		return 0, err
	}
	total, err = checkedAddInt64(total, memCost)
	if err != nil {
		return 0, err
	}

	for _, g := range grants {
		rate, ok := m.cost.AccelPerUnitPerSec[g.Model]
		if !ok {
			rate = m.cost.AccelPerUnitPerSec["*"]
		}
		accelPerSec, err := checkedMulNonNegInt64(g.Count, rate)
		if err != nil {
			return 0, err
		}
		accelCost, err := checkedMulNonNegInt64(accelPerSec, durationSec)
		if err != nil {
			return 0, err
		}
		total, err = checkedAddInt64(total, accelCost)
		if err != nil {
			return 0, err
		}
	}

	return total, nil
}

// Release frees an active reservation before its expiration time, reclaiming
// its compute capacity and refunding credits for unused whole seconds.
func (s *Scheduler) Release(reservationID string) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.releaseLocked(reservationID)
}

// ReleaseByRequestID releases the reservation associated with requestID.
func (s *Scheduler) ReleaseByRequestID(requestID string) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byRequestID[requestID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: unknown request_id %q", ErrNotFound, requestID)
	}
	return s.releaseLocked(rec.reservationID)
}

func (s *Scheduler) releaseLocked(reservationID string) (Reservation, error) {
	now := s.clock.Now().UTC()
	s.expireLocked(now)

	res, ok := s.byID[reservationID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: %q", ErrNotFound, reservationID)
	}
	switch res.Status {
	case StatusReleased:
		return Reservation{}, fmt.Errorf("%w: %q", ErrAlreadyReleased, reservationID)
	case StatusExpired:
		return Reservation{}, fmt.Errorf("%w: %q", ErrAlreadyExpired, reservationID)
	}

	m := s.machines[res.MachineID]
	s.reclaimCapacityLocked(m, res)

	var usedSec int64
	if elapsed := now.Sub(res.CreatedAt); elapsed > 0 {
		sec, err := ceilSeconds(elapsed)
		if err != nil || sec > res.DurationSeconds {
			usedSec = res.DurationSeconds
		} else {
			usedSec = sec
		}
	}

	actualCost, err := estimateMachineCost(m, res.CPUMilli, res.MemoryMiB, res.Accelerators, usedSec)
	if err != nil || actualCost > res.Cost {
		actualCost = res.Cost
	}
	refund := res.Cost - actualCost

	s.ownerSpent[res.Owner] -= refund
	s.totalSpent -= refund

	releasedAt := now
	res.Status = StatusReleased
	res.ReleasedAt = &releasedAt
	res.FinalCost = actualCost
	res.Refunded = refund
	delete(s.active, res.ID)

	return cloneReservation(res), nil
}

// Expire sweeps all reservations whose ExpiresAt <= clock.Now(), reclaiming
// their capacity and returning copies of the newly expired reservations in
// deterministic ID order.
func (s *Scheduler) Expire() []Reservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.expireLocked(s.clock.Now().UTC())
}

func (s *Scheduler) expireLocked(now time.Time) []Reservation {
	if len(s.active) == 0 {
		return nil
	}
	var expiredIDs []string
	for id, res := range s.active {
		if !now.Before(res.ExpiresAt) {
			expiredIDs = append(expiredIDs, id)
		}
	}
	if len(expiredIDs) == 0 {
		return nil
	}
	slices.Sort(expiredIDs)

	out := make([]Reservation, 0, len(expiredIDs))
	for _, id := range expiredIDs {
		res := s.active[id]
		m := s.machines[res.MachineID]
		s.reclaimCapacityLocked(m, res)
		res.Status = StatusExpired
		delete(s.active, id)
		out = append(out, cloneReservation(res))
	}
	return out
}

func (s *Scheduler) reclaimCapacityLocked(m *machineState, res *Reservation) {
	m.cpuUsed -= res.CPUMilli
	m.memUsed -= res.MemoryMiB
	for _, g := range res.Accelerators {
		m.accels[g.Model].used -= g.Count
		m.accelUsedUnits -= g.Count
	}
	m.activeCount--
}

// Get returns a copy of the reservation by ID after sweeping expired leases.
func (s *Scheduler) Get(reservationID string) (Reservation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(s.clock.Now().UTC())
	res, ok := s.byID[reservationID]
	if !ok {
		return Reservation{}, false
	}
	return cloneReservation(res), true
}

// ListReservations returns all known reservations in deterministic ID order.
// When activeOnly is true, only currently active reservations are returned.
func (s *Scheduler) ListReservations(activeOnly bool) []Reservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(s.clock.Now().UTC())

	src := s.byID
	if activeOnly {
		src = s.active
	}
	ids := make([]string, 0, len(src))
	for id := range src {
		ids = append(ids, id)
	}
	slices.Sort(ids)

	out := make([]Reservation, 0, len(ids))
	for _, id := range ids {
		out = append(out, cloneReservation(src[id]))
	}
	return out
}

// Snapshot returns a deterministic point-in-time cluster utilization view
// after expiring any elapsed leases.
func (s *Scheduler) Snapshot() Snapshot {
	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now().UTC()
	s.expireLocked(now)

	snap := Snapshot{
		At:                 now,
		TotalBudget:        s.totalBudget,
		TotalSpent:         s.totalSpent,
		ActiveReservations: len(s.active),
		Machines:           make([]MachineStatus, 0, len(s.machineOrder)),
	}

	for _, id := range s.machineOrder {
		m := s.machines[id]
		ms := MachineStatus{
			ID:                 m.id,
			Labels:             cloneStringMap(m.labels),
			Cordoned:           m.cordoned,
			CPUMilliTotal:      m.cpuTotal,
			CPUMilliUsed:       m.cpuUsed,
			CPUMilliFree:       m.cpuTotal - m.cpuUsed,
			MemoryMiBTotal:     m.memTotal,
			MemoryMiBUsed:      m.memUsed,
			MemoryMiBFree:      m.memTotal - m.memUsed,
			ActiveReservations: m.activeCount,
		}
		if len(m.accelOrder) > 0 {
			ms.Accelerators = make([]AcceleratorStatus, 0, len(m.accelOrder))
			for _, model := range m.accelOrder {
				as := m.accels[model]
				ms.Accelerators = append(ms.Accelerators, AcceleratorStatus{
					Model:   as.model,
					VRAMMiB: as.vramMiB,
					Total:   as.total,
					Used:    as.used,
					Free:    as.total - as.used,
				})
			}
		}
		snap.TotalCPUMilli += m.cpuTotal
		snap.UsedCPUMilli += m.cpuUsed
		snap.TotalMemoryMiB += m.memTotal
		snap.UsedMemoryMiB += m.memUsed
		snap.TotalAccelerators += m.accelTotalUnits
		snap.UsedAccelerators += m.accelUsedUnits
		snap.Machines = append(snap.Machines, ms)
	}
	snap.FreeCPUMilli = snap.TotalCPUMilli - snap.UsedCPUMilli
	snap.FreeMemoryMiB = snap.TotalMemoryMiB - snap.UsedMemoryMiB
	snap.FreeAccelerators = snap.TotalAccelerators - snap.UsedAccelerators

	ownerSet := make(map[string]struct{}, len(s.ownerBudgets)+len(s.ownerSpent))
	for owner := range s.ownerBudgets {
		ownerSet[owner] = struct{}{}
	}
	for owner := range s.ownerSpent {
		ownerSet[owner] = struct{}{}
	}
	owners := make([]string, 0, len(ownerSet))
	for owner := range ownerSet {
		owners = append(owners, owner)
	}
	slices.Sort(owners)

	if len(owners) > 0 {
		snap.Owners = make([]OwnerBudgetStatus, 0, len(owners))
		for _, owner := range owners {
			limit := s.ownerBudgets[owner]
			spent := s.ownerSpent[owner]
			obs := OwnerBudgetStatus{
				Owner: owner,
				Limit: limit,
				Spent: spent,
			}
			if limit > 0 {
				obs.Remaining = limit - spent
			} else {
				obs.Unlimited = true
			}
			snap.Owners = append(snap.Owners, obs)
		}
	}
	return snap
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]string, len(in))
	maps.Copy(out, in)
	return out
}

func cloneInt64Map(in map[string]int64) map[string]int64 {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]int64, len(in))
	maps.Copy(out, in)
	return out
}

func cloneReservation(r *Reservation) Reservation {
	cp := *r
	if len(r.Accelerators) > 0 {
		cp.Accelerators = slices.Clone(r.Accelerators)
	}
	if r.ReleasedAt != nil {
		t := *r.ReleasedAt
		cp.ReleasedAt = &t
	}
	return cp
}
