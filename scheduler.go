package fabrica

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"time"
)

const maxExplicitDeviceIDs = 1024

type accelState struct {
	model       string
	vramMiB     int64
	total       int64
	used        int64
	usedDevices map[int64]struct{}
}

type machineState struct {
	controls        *Controls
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
	mu                sync.Mutex
	clock             Clock
	defaultPacking    PackingPolicy
	totalBudget       int64
	totalSpent        int64
	ownerBudgets      map[string]int64
	ownerSpent        map[string]int64
	machineOrder      []string
	machines          map[string]*machineState
	nextSeq           uint64
	maxRequestHistory int
	byID              map[string]*Reservation
	active            map[string]*Reservation
	byRequestID       map[string]requestRecord
	requestOrder      []string
}

// Option configures a Scheduler constructed by NewScheduler.
type Option func(*schedulerConfig)

type schedulerConfig struct {
	clock             Clock
	maxRequestHistory int
}

// WithClock configures the Clock used for reservation timestamps and expiry.
func WithClock(clock Clock) Option {
	return func(cfg *schedulerConfig) {
		if clock != nil {
			cfg.clock = clock
		}
	}
}

// WithMaxRequestHistory bounds retained terminal request-ID fingerprint records
// used for post-completion conflict detection. Active reservations are never
// evicted. A non-positive limit keeps full history (default).
func WithMaxRequestHistory(limit int) Option {
	return func(cfg *schedulerConfig) {
		if limit > 0 {
			cfg.maxRequestHistory = limit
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
		if strings.TrimSpace(owner) == "" || owner != strings.TrimSpace(owner) {
			return fmt.Errorf("%w: owner_budgets contains empty or padded owner %q", ErrInvalidInventory, owner)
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

		machineAccel, err := validateMachine(m)
		if err != nil {
			return err
		}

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

func validateMachine(m Machine) (int64, error) {
	if err := validateControls(m.Controls); err != nil {
		return 0, err
	}
	if strings.TrimSpace(m.ID) == "" || m.ID != strings.TrimSpace(m.ID) {
		return 0, fmt.Errorf("%w: machine has empty or padded id %q", ErrInvalidInventory, m.ID)
	}
	if m.CPUMilli < 0 {
		return 0, fmt.Errorf("%w: machine %q has negative cpu_milli", ErrInvalidInventory, m.ID)
	}
	if m.MemoryMiB < 0 {
		return 0, fmt.Errorf("%w: machine %q has negative memory_mib", ErrInvalidInventory, m.ID)
	}
	if m.Cost.BasePerSec < 0 || m.Cost.CPUCorePerSec < 0 || m.Cost.MemoryGiBPerSec < 0 {
		return 0, fmt.Errorf("%w: machine %q has negative cost rate", ErrInvalidInventory, m.ID)
	}
	for model, rate := range m.Cost.AccelPerUnitPerSec {
		if strings.TrimSpace(model) == "" || model != strings.TrimSpace(model) {
			return 0, fmt.Errorf("%w: machine %q has empty or padded accelerator cost key %q", ErrInvalidInventory, m.ID, model)
		}
		if rate < 0 {
			return 0, fmt.Errorf("%w: machine %q has negative accelerator cost rate for %q", ErrInvalidInventory, m.ID, model)
		}
	}

	seenModels := make(map[string]struct{}, len(m.Accelerators))
	var machineAccel int64
	for j, a := range m.Accelerators {
		if strings.TrimSpace(a.Model) == "" || a.Model != strings.TrimSpace(a.Model) {
			return 0, fmt.Errorf("%w: machine %q accelerator[%d] has empty or padded model", ErrInvalidInventory, m.ID, j)
		}
		if _, dup := seenModels[a.Model]; dup {
			return 0, fmt.Errorf("%w: machine %q has duplicate accelerator model %q", ErrInvalidInventory, m.ID, a.Model)
		}
		seenModels[a.Model] = struct{}{}
		if a.Count <= 0 {
			return 0, fmt.Errorf("%w: machine %q accelerator %q count must be positive", ErrInvalidInventory, m.ID, a.Model)
		}
		if a.VRAMMiB < 0 {
			return 0, fmt.Errorf("%w: machine %q accelerator %q vram_mib must be non-negative", ErrInvalidInventory, m.ID, a.Model)
		}
		var err error
		machineAccel, err = checkedAddInt64(machineAccel, a.Count)
		if err != nil {
			return 0, fmt.Errorf("%w: machine %q accelerator count sum overflows", err, m.ID)
		}
	}

	if m.CPUMilli == 0 && m.MemoryMiB == 0 && machineAccel == 0 {
		return 0, fmt.Errorf("%w: machine %q must advertise positive CPU, memory, or accelerator capacity", ErrInvalidInventory, m.ID)
	}
	return machineAccel, nil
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
		clock:             cfg.clock,
		defaultPacking:    inv.DefaultPacking.normalized(),
		totalBudget:       inv.TotalBudget,
		ownerBudgets:      make(map[string]int64, len(inv.OwnerBudgets)),
		ownerSpent:        make(map[string]int64, len(inv.OwnerBudgets)),
		machineOrder:      make([]string, 0, len(inv.Machines)),
		machines:          make(map[string]*machineState, len(inv.Machines)),
		maxRequestHistory: cfg.maxRequestHistory,
		byID:              make(map[string]*Reservation),
		active:            make(map[string]*Reservation),
		byRequestID:       make(map[string]requestRecord),
	}
	maps.Copy(s.ownerBudgets, inv.OwnerBudgets)

	for _, m := range inv.Machines {
		ms := &machineState{
			controls: cloneControls(m.Controls),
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
	grants          *Grants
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
	priority        int64
	preemptible     bool
	fingerprint     string
}

// ValidateReserveRequest validates a ReserveRequest's fields independently of
// cluster inventory or runtime contention.
func ValidateReserveRequest(req ReserveRequest) error {
	_, err := normalizeRequestWithDefault(req, PackingBestFit)
	return err
}

func (s *Scheduler) normalizeRequest(req ReserveRequest) (normalizedRequest, error) {
	return normalizeRequestWithDefault(req, s.defaultPacking)
}

func normalizeRequestWithDefault(req ReserveRequest, defaultPacking PackingPolicy) (normalizedRequest, error) {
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
	if ttl > maxReservationTTL {
		return normalizedRequest{}, fmt.Errorf("%w: reservation ttl exceeds maximum horizon", ErrOverflow)
	}

	billableSec, err := ceilSeconds(ttl)
	if err != nil {
		return normalizedRequest{}, err
	}

	packing := req.Packing
	if packing == "" {
		packing = defaultPacking.normalized()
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
		if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) {
			return normalizedRequest{}, fmt.Errorf("%w: allowed_machines contains empty or padded id %q", ErrInvalidRequest, id)
		}
		allowedSet[id] = struct{}{}
	}
	excludedSet := make(map[string]struct{}, len(req.ExcludedMachines))
	for _, id := range req.ExcludedMachines {
		if strings.TrimSpace(id) == "" || id != strings.TrimSpace(id) {
			return normalizedRequest{}, fmt.Errorf("%w: excluded_machines contains empty or padded id %q", ErrInvalidRequest, id)
		}
		excludedSet[id] = struct{}{}
	}

	grants, err := NormalizeGrants(req.Grants)
	if err != nil {
		return normalizedRequest{}, err
	}
	nr := normalizedRequest{
		grants:          grants,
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
		priority:        req.Priority,
		preemptible:     req.Preemptible,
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
	fmt.Fprintf(h, "priority=%d\npreemptible=%t\n", nr.priority, nr.preemptible)
	return hex.EncodeToString(h.Sum(nil)) + grantFingerprint(nr.grants)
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
	return s.reserveLocked(nr, now, "", nil)
}

func (s *Scheduler) reserveLocked(nr normalizedRequest, now time.Time, groupID string, extraExcluded map[string]struct{}) (Reservation, error) {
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

	best, err := s.selectCandidateLocked(nr, extraExcluded)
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
	for i := range best.grants {
		g := &best.grants[i]
		as := m.accels[g.Model]
		g.DeviceIDs = assignDeviceIDsLocked(as, g.Count)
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
		Grants:          nr.grants,
		FenceToken:      s.nextSeq,
		GroupID:         groupID,
		Owner:           nr.owner,
		MachineID:       m.id,
		CPUMilli:        nr.cpuMilli,
		MemoryMiB:       nr.memMiB,
		Accelerators:    best.grants,
		CreatedAt:       now,
		ExpiresAt:       expiresAt,
		DurationSeconds: nr.billableSec,
		MaxBudget:       nr.maxBudget,
		Priority:        nr.priority,
		Preemptible:     nr.preemptible,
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
	s.requestOrder = append(s.requestOrder, nr.requestID)
	s.trimRequestHistoryLocked()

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

	best, err := s.selectCandidateLocked(nr, nil)
	if err != nil {
		return Reservation{}, err
	}
	return Reservation{
		ID:              "plan",
		RequestID:       nr.requestID,
		Grants:          nr.grants,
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

func (s *Scheduler) selectCandidateLocked(nr normalizedRequest, extraExcluded map[string]struct{}) (scoredCandidate, error) {
	var (
		matchedStatic     int
		sawBudgetExceeded bool
		sawOverflow       bool
		candidates        []scoredCandidate
	)

	for _, id := range s.machineOrder {
		if _, skip := extraExcluded[id]; skip {
			continue
		}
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

		assign := s.findBestMachineAssignmentLocked(m, nr)
		if !assign.found {
			if assign.sawOverflow {
				sawOverflow = true
			}
			if assign.sawBudgetExceeded {
				sawBudgetExceeded = true
			}
			continue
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
			grants:      assign.grants,
			cost:        assign.cost,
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
	if m.cordoned || !controlsMatch(m.controls, nr.grants, nr.cpuMilli, nr.memMiB) {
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

const maxAccelSearchNodes = 100_000

type machineAssignment struct {
	found             bool
	sawOverflow       bool
	sawBudgetExceeded bool
	grants            []AcceleratorGrant
	cost              int64
}

type uint128 struct {
	hi uint64
	lo uint64
}

func (a uint128) less(b uint128) bool {
	if a.hi != b.hi {
		return a.hi < b.hi
	}
	return a.lo < b.lo
}

func addUint128Product(sum uint128, count, vram int64) uint128 {
	pHi, pLo := bits.Mul64(uint64(count), uint64(vram))
	lo, carry := bits.Add64(sum.lo, pLo, 0)
	hi, _ := bits.Add64(sum.hi, pHi, carry)
	return uint128{hi: hi, lo: lo}
}

func (s *Scheduler) checkBudgetLocked(owner string, maxBudget, cost int64) (budgetExceeded, overflow bool) {
	if maxBudget > 0 && cost > maxBudget {
		return true, false
	}
	if _, err := checkedAddInt64(s.ownerSpent[owner], cost); err != nil {
		return false, true
	}
	if _, err := checkedAddInt64(s.totalSpent, cost); err != nil {
		return false, true
	}
	if ownerLimit, hasLimit := s.ownerBudgets[owner]; hasLimit && ownerLimit > 0 {
		if s.ownerSpent[owner]+cost > ownerLimit {
			return true, false
		}
	}
	if s.totalBudget > 0 && s.totalSpent+cost > s.totalBudget {
		return true, false
	}
	return false, false
}

func (s *Scheduler) effectiveBudgetCapLocked(owner string, maxBudget int64) (hasCap bool, capVal int64) {
	capVal = math.MaxInt64
	if maxBudget > 0 {
		hasCap = true
		if maxBudget < capVal {
			capVal = maxBudget
		}
	}
	if ownerLimit, hasLimit := s.ownerBudgets[owner]; hasLimit && ownerLimit > 0 {
		hasCap = true
		rem := ownerLimit - s.ownerSpent[owner]
		if rem < capVal {
			capVal = rem
		}
	}
	if s.totalBudget > 0 {
		hasCap = true
		rem := s.totalBudget - s.totalSpent
		if rem < capVal {
			capVal = rem
		}
	}
	return hasCap, capVal
}

// findBestMachineAssignmentLocked searches for the best feasible, budget-valid
// accelerator assignment on m for nr, trying alternative wildcard assignments
// before rejecting for capacity or budget and ranking feasible grants according
// to nr.packing (cost-first under PackingLowestCost, tightest-VRAM-first under
// PackingBestFit and PackingLeastAllocated).
func (s *Scheduler) findBestMachineAssignmentLocked(m *machineState, nr normalizedRequest) machineAssignment {
	numPools := len(m.accelOrder)
	modelToIdx := make(map[string]int, numPools)
	poolFree := make([]int64, numPools)
	poolVRAM := make([]int64, numPools)
	for i, model := range m.accelOrder {
		as := m.accels[model]
		modelToIdx[model] = i
		poolFree[i] = as.total - as.used
		poolVRAM[i] = as.vramMiB
	}

	assigned := make([]int64, numPools)
	for _, req := range nr.exactAccels {
		pIdx, ok := modelToIdx[req.Model]
		if !ok || poolVRAM[pIdx] < req.MinVRAMMiB || poolFree[pIdx] < req.Count {
			return machineAssignment{}
		}
		poolFree[pIdx] -= req.Count
		assigned[pIdx] += req.Count
	}

	exactGrants := grantsFromCounts(m, assigned)
	baseCost, baseErr := estimateMachineCost(m, nr.cpuMilli, nr.memMiB, exactGrants, nr.billableSec)

	// Fast path: no wildcard accelerator requirements.
	if len(nr.wildcardAccels) == 0 {
		if baseErr != nil {
			return machineAssignment{sawOverflow: true}
		}
		budgetExceeded, overflow := s.checkBudgetLocked(nr.owner, nr.maxBudget, baseCost)
		if overflow {
			return machineAssignment{sawOverflow: true}
		}
		if budgetExceeded {
			return machineAssignment{sawBudgetExceeded: true}
		}
		return machineAssignment{
			found:  true,
			grants: exactGrants,
			cost:   baseCost,
		}
	}

	// Precompute per-pool per-unit cost over billableSec.
	poolUnitCost := make([]int64, numPools)
	poolUnitOverflow := make([]bool, numPools)
	for i, model := range m.accelOrder {
		rate, ok := m.cost.AccelPerUnitPerSec[model]
		if !ok {
			rate = m.cost.AccelPerUnitPerSec["*"]
		}
		uc, err := checkedMulNonNegInt64(rate, nr.billableSec)
		if err != nil {
			poolUnitOverflow[i] = true
		} else {
			poolUnitCost[i] = uc
		}
	}

	type wildItem struct {
		req      AcceleratorRequirement
		eligible []int
	}
	items := make([]wildItem, len(nr.wildcardAccels))
	for i, w := range nr.wildcardAccels {
		var elig []int
		for p := range numPools {
			if poolVRAM[p] >= w.MinVRAMMiB && poolFree[p] >= w.Count {
				elig = append(elig, p)
			}
		}
		if len(elig) == 0 {
			return machineAssignment{}
		}
		slices.SortFunc(elig, func(a, b int) int {
			if nr.packing == PackingLowestCost {
				if poolUnitOverflow[a] != poolUnitOverflow[b] {
					if !poolUnitOverflow[a] {
						return -1
					}
					return 1
				}
				if poolUnitCost[a] != poolUnitCost[b] {
					if poolUnitCost[a] < poolUnitCost[b] {
						return -1
					}
					return 1
				}
				if poolVRAM[a] != poolVRAM[b] {
					if poolVRAM[a] < poolVRAM[b] {
						return -1
					}
					return 1
				}
				return a - b
			}
			if poolVRAM[a] != poolVRAM[b] {
				if poolVRAM[a] < poolVRAM[b] {
					return -1
				}
				return 1
			}
			if poolUnitOverflow[a] != poolUnitOverflow[b] {
				if !poolUnitOverflow[a] {
					return -1
				}
				return 1
			}
			if poolUnitCost[a] != poolUnitCost[b] {
				if poolUnitCost[a] < poolUnitCost[b] {
					return -1
				}
				return 1
			}
			return a - b
		})
		items[i] = wildItem{req: w, eligible: elig}
	}

	// Order wildcards most-constrained first so infeasible branches prune early.
	slices.SortFunc(items, func(a, b wildItem) int {
		if len(a.eligible) != len(b.eligible) {
			return len(a.eligible) - len(b.eligible)
		}
		if a.req.MinVRAMMiB != b.req.MinVRAMMiB {
			if a.req.MinVRAMMiB > b.req.MinVRAMMiB {
				return -1
			}
			return 1
		}
		if a.req.Count != b.req.Count {
			if a.req.Count > b.req.Count {
				return -1
			}
			return 1
		}
		return 0
	})

	// Precompute optimistic minimum additional cost for remaining wildcards[idx:].
	minSuffixCost := make([]int64, len(items)+1)
	minSuffixOverflow := make([]bool, len(items)+1)
	for i := len(items) - 1; i >= 0; i-- {
		minStep := int64(math.MaxInt64)
		foundFinite := false
		for _, p := range items[i].eligible {
			if poolUnitOverflow[p] {
				continue
			}
			stepCost, err := checkedMulNonNegInt64(items[i].req.Count, poolUnitCost[p])
			if err != nil {
				continue
			}
			if !foundFinite || stepCost < minStep {
				minStep = stepCost
				foundFinite = true
			}
		}
		if !foundFinite || minSuffixOverflow[i+1] {
			minSuffixOverflow[i] = true
			continue
		}
		sum, err := checkedAddInt64(minStep, minSuffixCost[i+1])
		if err != nil {
			minSuffixOverflow[i] = true
		} else {
			minSuffixCost[i] = sum
		}
	}

	hasBudgetCap, budgetCap := s.effectiveBudgetCapLocked(nr.owner, nr.maxBudget)

	var (
		baseVRAM uint128
	)
	for p, cnt := range assigned {
		if cnt > 0 {
			baseVRAM = addUint128Product(baseVRAM, cnt, poolVRAM[p])
		}
	}

	var (
		nodesVisited      int
		capacityFeasible  bool
		sawOverflow       bool
		sawBudgetExceeded bool
		hasBest           bool
		bestCost          int64
		bestVRAM          uint128
		bestAssigned      []int64
	)

	var dfs func(idx, prevPos int, curCost int64, curOverflow bool, curVRAM uint128)
	dfs = func(idx, prevPos int, curCost int64, curOverflow bool, curVRAM uint128) {
		nodesVisited++
		if nodesVisited > maxAccelSearchNodes {
			return
		}

		if idx == len(items) {
			capacityFeasible = true
			if curOverflow {
				sawOverflow = true
				return
			}
			budgetExceeded, overflow := s.checkBudgetLocked(nr.owner, nr.maxBudget, curCost)
			if overflow {
				sawOverflow = true
				return
			}
			if budgetExceeded {
				sawBudgetExceeded = true
				return
			}
			if !hasBest || assignmentBetter(nr.packing, curCost, curVRAM, assigned, bestCost, bestVRAM, bestAssigned) {
				hasBest = true
				bestCost = curCost
				bestVRAM = curVRAM
				bestAssigned = slices.Clone(assigned)
			}
			return
		}

		// Once at least one capacity-feasible assignment is known, prune branches
		// that provably overflow, exceed budget, or cannot beat bestCost under lowest_cost.
		if capacityFeasible {
			if curOverflow || minSuffixOverflow[idx] {
				sawOverflow = true
				return
			}
			lowerBound, err := checkedAddInt64(curCost, minSuffixCost[idx])
			if err != nil {
				sawOverflow = true
				return
			}
			if hasBudgetCap && lowerBound > budgetCap {
				sawBudgetExceeded = true
				return
			}
			if hasBest && nr.packing == PackingLowestCost && lowerBound > bestCost {
				return
			}
		}

		item := items[idx]
		startPos := 0
		if idx > 0 && item.req == items[idx-1].req {
			startPos = prevPos
		}

		for pos := startPos; pos < len(item.eligible); pos++ {
			p := item.eligible[pos]
			if poolFree[p] < item.req.Count {
				continue
			}

			nextOverflow := curOverflow || poolUnitOverflow[p]
			nextCost := curCost
			if !nextOverflow {
				stepCost, err := checkedMulNonNegInt64(item.req.Count, poolUnitCost[p])
				if err != nil {
					nextOverflow = true
				} else {
					nextCost, err = checkedAddInt64(curCost, stepCost)
					if err != nil {
						nextOverflow = true
					}
				}
			}

			poolFree[p] -= item.req.Count
			assigned[p] += item.req.Count
			nextVRAM := addUint128Product(curVRAM, item.req.Count, poolVRAM[p])

			dfs(idx+1, pos, nextCost, nextOverflow, nextVRAM)

			assigned[p] -= item.req.Count
			poolFree[p] += item.req.Count
		}
	}

	dfs(0, 0, baseCost, baseErr != nil, baseVRAM)

	if hasBest {
		return machineAssignment{
			found:  true,
			grants: grantsFromCounts(m, bestAssigned),
			cost:   bestCost,
		}
	}
	if !capacityFeasible {
		return machineAssignment{}
	}
	return machineAssignment{
		sawOverflow:       sawOverflow,
		sawBudgetExceeded: sawBudgetExceeded,
	}
}

func assignmentBetter(policy PackingPolicy, aCost int64, aVRAM uint128, aCounts []int64, bCost int64, bVRAM uint128, bCounts []int64) bool {
	if policy == PackingLowestCost {
		if aCost != bCost {
			return aCost < bCost
		}
		if aVRAM != bVRAM {
			return aVRAM.less(bVRAM)
		}
		return countsLexGreater(aCounts, bCounts)
	}
	if aVRAM != bVRAM {
		return aVRAM.less(bVRAM)
	}
	if aCost != bCost {
		return aCost < bCost
	}
	return countsLexGreater(aCounts, bCounts)
}

// countsLexGreater prefers assigning units to lexicographically earlier model
// names when cost and total VRAM are identical.
func countsLexGreater(a, b []int64) bool {
	for i := range a {
		if a[i] != b[i] {
			return a[i] > b[i]
		}
	}
	return false
}

func grantsFromCounts(m *machineState, counts []int64) []AcceleratorGrant {
	var grants []AcceleratorGrant
	for i, cnt := range counts {
		if cnt <= 0 {
			continue
		}
		model := m.accelOrder[i]
		grants = append(grants, AcceleratorGrant{
			Model:   model,
			Count:   cnt,
			VRAMMiB: m.accels[model].vramMiB,
		})
	}
	return grants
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
	case StatusPreempted:
		return Reservation{}, fmt.Errorf("%w: %q", ErrAlreadyPreempted, reservationID)
	}

	m := s.machines[res.MachineID]
	s.reclaimCapacityLocked(m, res)

	actualCost, refund := usedCostAndRefund(m, res, now)

	s.ownerSpent[res.Owner] -= refund
	s.totalSpent -= refund

	releasedAt := now
	res.Status = StatusReleased
	res.ReleasedAt = &releasedAt
	res.FinalCost = actualCost
	res.Refunded = refund
	delete(s.active, res.ID)
	s.trimRequestHistoryLocked()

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
	s.trimRequestHistoryLocked()
	return out
}

func (s *Scheduler) reclaimCapacityLocked(m *machineState, res *Reservation) {
	m.cpuUsed -= res.CPUMilli
	m.memUsed -= res.MemoryMiB
	for _, g := range res.Accelerators {
		as := m.accels[g.Model]
		as.used -= g.Count
		for _, devID := range g.DeviceIDs {
			delete(as.usedDevices, devID)
		}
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
			Controls:           cloneControls(m.controls),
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
	cp.Grants = cloneGrants(r.Grants)
	cp.ModelCalls = maps.Clone(r.ModelCalls)
	cp.charged = nil
	if len(r.Accelerators) > 0 {
		cp.Accelerators = make([]AcceleratorGrant, len(r.Accelerators))
		for i, g := range r.Accelerators {
			cp.Accelerators[i] = g
			if len(g.DeviceIDs) > 0 {
				cp.Accelerators[i].DeviceIDs = slices.Clone(g.DeviceIDs)
			}
		}
	}
	if r.ReleasedAt != nil {
		t := *r.ReleasedAt
		cp.ReleasedAt = &t
	}
	if r.PreemptedAt != nil {
		t := *r.PreemptedAt
		cp.PreemptedAt = &t
	}
	return cp
}
