package fabrica

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/fabrica/internal/fariarith"
	"github.com/WillBeebe/fabrica/internal/farisched"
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

func mapSchedErr(code, msg string, fallback error) error {
	switch code {
	case "invalid_inventory":
		return fmt.Errorf("%w: %s", ErrInvalidInventory, msg)
	case "invalid_request":
		return fmt.Errorf("%w: %s", ErrInvalidRequest, msg)
	case "request_conflict":
		return fmt.Errorf("%w: %s", ErrRequestConflict, msg)
	case "no_matching_machine":
		return ErrNoMatchingMachine
	case "insufficient_capacity":
		return ErrInsufficientCapacity
	case "budget_exceeded":
		return ErrBudgetExceeded
	case "overflow":
		return fmt.Errorf("%w: %s", ErrOverflow, msg)
	case "machine_busy":
		return fmt.Errorf("%w: %s", ErrMachineBusy, msg)
	case "not_found":
		return fmt.Errorf("%w: %s", ErrNotFound, msg)
	default:
		if fallback != nil {
			return fmt.Errorf("%w: %s", fallback, msg)
		}
		return fmt.Errorf("%w: %s", ErrInvalidRequest, msg)
	}
}

func toFariMachineValidateInput(m Machine) farisched.MachineValidateInput {
	var ctrlErr string
	ctrlOK := true
	if err := validateControls(m.Controls); err != nil {
		ctrlOK = false
		ctrlErr = err.Error()
	}
	rates := make([]farisched.AccelRateEntry, 0, len(m.Cost.AccelPerUnitPerSec))
	for model, rate := range m.Cost.AccelPerUnitPerSec {
		rates = append(rates, farisched.AccelRateEntry{Model: model, RatePerSec: rate})
	}
	accels := make([]farisched.AccelSpec, 0, len(m.Accelerators))
	for _, a := range m.Accelerators {
		accels = append(accels, farisched.AccelSpec{Model: a.Model, Count: a.Count, VramMib: a.VRAMMiB})
	}
	return farisched.MachineValidateInput{
		Id:           m.ID,
		CpuMilli:     m.CPUMilli,
		MemoryMib:    m.MemoryMiB,
		Accelerators: accels,
		Cost: farisched.CostModelRec{
			BasePerSec:      m.Cost.BasePerSec,
			CpuCorePerSec:   m.Cost.CPUCorePerSec,
			MemoryGibPerSec: m.Cost.MemoryGiBPerSec,
			AccelRates:      rates,
		},
		ControlsValid: ctrlOK,
		ControlsErr:   ctrlErr,
	}
}

// ValidateInventory validates inv for structural correctness and integer
// overflow safety without constructing a Scheduler.
func ValidateInventory(inv Inventory) error {
	machines := make([]farisched.MachineValidateInput, len(inv.Machines))
	for i, m := range inv.Machines {
		machines[i] = toFariMachineValidateInput(m)
	}
	budgets := make([]farisched.OwnerBudgetEntry, 0, len(inv.OwnerBudgets))
	for owner, limit := range inv.OwnerBudgets {
		budgets = append(budgets, farisched.OwnerBudgetEntry{Owner: owner, Limit: limit})
	}
	out, err := farisched.TryValidateInventory(machines, string(inv.DefaultPacking), inv.TotalBudget, budgets)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInventory, err)
	}
	if !out.Ok {
		return mapSchedErr(out.ErrCode, out.Message, ErrInvalidInventory)
	}
	return nil
}

func validateMachine(m Machine) (int64, error) {
	out, err := farisched.TryValidateMachine(toFariMachineValidateInput(m))
	if err != nil {
		return 0, fmt.Errorf("%w: %v", ErrInvalidInventory, err)
	}
	if !out.Ok {
		return 0, mapSchedErr(out.ErrCode, out.Message, ErrInvalidInventory)
	}
	return out.AccelSum, nil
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
	grants           *Grants
	requestID        string
	owner            string
	cpuMilli         int64
	memMiB           int64
	ttl              time.Duration
	billableSec      int64
	maxBudget        int64
	packing          PackingPolicy
	reqLabels        []farisched.KV
	forbidLabels     []farisched.KV
	allowedMachines  []string
	excludedMachines []string
	exactAccels      []farisched.AccelReqInput
	wildcardAccels   []farisched.AccelReqInput
	totalAccelUnits  int64
	priority         int64
	preemptible      bool
	fingerprint      string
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

func mapToKV(m map[string]string) []farisched.KV {
	if len(m) == 0 {
		return nil
	}
	out := make([]farisched.KV, 0, len(m))
	for k, v := range m {
		out = append(out, farisched.KV{K: k, V: v})
	}
	return out
}

func normalizeRequestWithDefault(req ReserveRequest, defaultPacking PackingPolicy) (normalizedRequest, error) {
	accels := make([]farisched.AccelReqInput, len(req.Accelerators))
	for i, a := range req.Accelerators {
		accels[i] = farisched.AccelReqInput{Model: a.Model, Count: a.Count, MinVramMib: a.MinVRAMMiB}
	}
	in := farisched.ReserveRequestInput{
		RequestId:        req.RequestID,
		Owner:            req.Owner,
		CpuMilli:         req.CPUMilli,
		MemoryMib:        req.MemoryMiB,
		Accelerators:     accels,
		HasTtl:           req.TTL != 0,
		TtlNs:            int64(req.TTL),
		HasDurationSec:   req.DurationSeconds != 0,
		DurationSeconds:  req.DurationSeconds,
		MaxBudget:        req.MaxBudget,
		Packing:          string(req.Packing),
		DefaultPacking:   string(defaultPacking),
		RequiredLabels:   mapToKV(req.RequiredLabels),
		ForbiddenLabels:  mapToKV(req.ForbiddenLabels),
		AllowedMachines:  req.AllowedMachines,
		ExcludedMachines: req.ExcludedMachines,
	}
	out, err := farisched.TryNormalizeRequest(in)
	if err != nil {
		return normalizedRequest{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !out.Ok {
		return normalizedRequest{}, mapSchedErr(out.ErrCode, out.Message, ErrInvalidRequest)
	}
	grants, gErr := NormalizeGrants(req.Grants)
	if gErr != nil {
		return normalizedRequest{}, gErr
	}
	nr := normalizedRequest{
		grants:           grants,
		requestID:        req.RequestID,
		owner:            req.Owner,
		cpuMilli:         req.CPUMilli,
		memMiB:           req.MemoryMiB,
		ttl:              time.Duration(out.TtlNs),
		billableSec:      out.BillableSec,
		maxBudget:        req.MaxBudget,
		packing:          PackingPolicy(out.Packing),
		reqLabels:        out.RequiredLabels,
		forbidLabels:     out.ForbiddenLabels,
		allowedMachines:  out.AllowedMachines,
		excludedMachines: out.ExcludedMachines,
		exactAccels:      out.ExactAccels,
		wildcardAccels:   out.WildcardAccels,
		totalAccelUnits:  out.TotalAccelUnits,
		priority:         req.Priority,
		preemptible:      req.Preemptible,
	}
	nr.fingerprint = fingerprintRequest(nr)
	return nr, nil
}

func fingerprintRequest(nr normalizedRequest) string {
	h := sha256.New()
	fmt.Fprintf(h, "req=%q\nowner=%q\ncpu=%d\nmem=%d\nttl=%d\nmax_budget=%d\npacking=%q\n",
		nr.requestID, nr.owner, nr.cpuMilli, nr.memMiB, nr.ttl.Nanoseconds(), nr.maxBudget, nr.packing)
	fmt.Fprintf(h, "req_labels=%d\n", len(nr.reqLabels))
	for _, kv := range nr.reqLabels {
		fmt.Fprintf(h, "  %q=%q\n", kv.K, kv.V)
	}
	fmt.Fprintf(h, "forbid_labels=%d\n", len(nr.forbidLabels))
	for _, kv := range nr.forbidLabels {
		fmt.Fprintf(h, "  %q=%q\n", kv.K, kv.V)
	}
	fmt.Fprintf(h, "allowed=%d\n", len(nr.allowedMachines))
	for _, id := range nr.allowedMachines {
		fmt.Fprintf(h, "  %q\n", id)
	}
	fmt.Fprintf(h, "excluded=%d\n", len(nr.excludedMachines))
	for _, id := range nr.excludedMachines {
		fmt.Fprintf(h, "  %q\n", id)
	}
	fmt.Fprintf(h, "exact_accels=%d\n", len(nr.exactAccels))
	for _, a := range nr.exactAccels {
		fmt.Fprintf(h, "  %q:%d:%d\n", a.Model, a.Count, a.MinVramMib)
	}
	fmt.Fprintf(h, "wild_accels=%d\n", len(nr.wildcardAccels))
	for _, a := range nr.wildcardAccels {
		fmt.Fprintf(h, "  *:%d:%d\n", a.Count, a.MinVramMib)
	}
	fmt.Fprintf(h, "priority=%d\npreemptible=%t\n", nr.priority, nr.preemptible)
	return hex.EncodeToString(h.Sum(nil)) + grantFingerprint(nr.grants)
}

// Reserve attempts to place req onto a single eligible machine according to
// constraints, deterministic packing, available capacity, and credit budgets.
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
	machines := make([]farisched.MachineCandidateInput, len(s.machineOrder))
	for i, id := range s.machineOrder {
		m := s.machines[id]
		pools := make([]farisched.PoolStateRec, len(m.accelOrder))
		for pi, model := range m.accelOrder {
			as := m.accels[model]
			rate, ok := m.cost.AccelPerUnitPerSec[model]
			if !ok {
				rate = m.cost.AccelPerUnitPerSec["*"]
			}
			pools[pi] = farisched.PoolStateRec{
				Model:      model,
				VramMib:    as.vramMiB,
				Free:       as.total - as.used,
				RatePerSec: rate,
			}
		}
		machines[i] = farisched.MachineCandidateInput{
			Id:              m.id,
			Cordoned:        m.cordoned,
			ControlsOk:      controlsMatch(m.controls, nr.grants, nr.cpuMilli, nr.memMiB),
			Labels:          mapToKV(m.labels),
			CpuTotal:        m.cpuTotal,
			CpuUsed:         m.cpuUsed,
			MemTotal:        m.memTotal,
			MemUsed:         m.memUsed,
			AccelTotalUnits: m.accelTotalUnits,
			AccelUsedUnits:  m.accelUsedUnits,
			Pools:           pools,
			BasePerSec:      m.cost.BasePerSec,
			CpuCorePerSec:   m.cost.CPUCorePerSec,
			MemoryGibPerSec: m.cost.MemoryGiBPerSec,
		}
	}
	var extraSlice []string
	if len(extraExcluded) > 0 {
		extraSlice = make([]string, 0, len(extraExcluded))
		for id := range extraExcluded {
			extraSlice = append(extraSlice, id)
		}
	}
	ownerLimit, hasOwnerLimit := s.ownerBudgets[nr.owner]
	bud := farisched.BudgetState{
		OwnerSpent:    s.ownerSpent[nr.owner],
		HasOwnerLimit: hasOwnerLimit,
		OwnerLimit:    ownerLimit,
		TotalSpent:    s.totalSpent,
		TotalBudget:   s.totalBudget,
		MaxBudget:     nr.maxBudget,
	}
	sel, err := farisched.TrySelectCandidate(
		machines, extraSlice, nr.reqLabels, nr.forbidLabels,
		nr.allowedMachines, nr.excludedMachines, nr.exactAccels, nr.wildcardAccels,
		nr.cpuMilli, nr.memMiB, nr.totalAccelUnits, nr.billableSec, string(nr.packing), bud,
	)
	if err != nil {
		return scoredCandidate{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !sel.Ok {
		return scoredCandidate{}, mapSchedErr(sel.ErrCode, sel.Message, ErrInsufficientCapacity)
	}
	var grants []AcceleratorGrant
	if len(sel.Grants) > 0 {
		grants = make([]AcceleratorGrant, len(sel.Grants))
		for i, g := range sel.Grants {
			grants[i] = AcceleratorGrant{Model: g.Model, Count: g.Count, VRAMMiB: g.VramMib}
		}
	}
	return scoredCandidate{
		machine:     s.machines[sel.MachineId],
		grants:      grants,
		cost:        sel.Cost,
		accelWaste:  sel.AccelWaste,
		residualPPM: sel.ResidualPpm,
	}, nil
}

func candidateBetter(a, b scoredCandidate, policy PackingPolicy) bool {
	return farisched.CandidateBetter(
		a.machine.id, a.cost, a.accelWaste, a.residualPPM,
		b.machine.id, b.cost, b.accelWaste, b.residualPPM,
		string(policy),
	)
}

func matchesStaticConstraints(m *machineState, nr normalizedRequest) bool {
	if m.cordoned || !controlsMatch(m.controls, nr.grants, nr.cpuMilli, nr.memMiB) {
		return false
	}
	pools := make([]farisched.PoolStateRec, len(m.accelOrder))
	for i, model := range m.accelOrder {
		as := m.accels[model]
		pools[i] = farisched.PoolStateRec{Model: model, VramMib: as.vramMiB, Free: as.total - as.used}
	}
	mc := farisched.MachineCandidateInput{
		Id:         m.id,
		Cordoned:   m.cordoned,
		ControlsOk: true,
		Labels:     mapToKV(m.labels),
		Pools:      pools,
	}
	return farisched.MatchesStaticConstraints(
		mc, nr.reqLabels, nr.forbidLabels, nr.allowedMachines, nr.excludedMachines, nr.exactAccels, nr.wildcardAccels,
	)
}

func (s *Scheduler) checkBudgetLocked(owner string, maxBudget, cost int64) (budgetExceeded, overflow bool) {
	ownerLimit, hasLimit := s.ownerBudgets[owner]
	res := farisched.CheckBudget(farisched.BudgetState{
		OwnerSpent:    s.ownerSpent[owner],
		HasOwnerLimit: hasLimit,
		OwnerLimit:    ownerLimit,
		TotalSpent:    s.totalSpent,
		TotalBudget:   s.totalBudget,
		MaxBudget:     maxBudget,
	}, cost)
	return res.F0, res.F1
}

func estimateMachineCost(m *machineState, cpuMilli, memMiB int64, grants []AcceleratorGrant, durationSec int64) (int64, error) {
	items := make([]fariarith.AccelCostItem, len(grants))
	for i, g := range grants {
		rate, ok := m.cost.AccelPerUnitPerSec[g.Model]
		if !ok {
			rate = m.cost.AccelPerUnitPerSec["*"]
		}
		items[i] = fariarith.AccelCostItem{Count: g.Count, RatePerSec: rate}
	}
	cm := fariarith.CostModelInput{
		BasePerSec:      m.cost.BasePerSec,
		CpuCorePerSec:   m.cost.CPUCorePerSec,
		MemoryGibPerSec: m.cost.MemoryGiBPerSec,
	}
	return int64Outcome(fariarith.TryEstimateMachineCost(cm, cpuMilli, memMiB, items, durationSec))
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
	if res.Status != StatusActive {
		return Reservation{}, inactiveStatusError(res)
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
	snapInputs := make([]farisched.SnapshotMachineInput, 0, len(s.machineOrder))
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
		snapInputs = append(snapInputs, farisched.SnapshotMachineInput{
			CpuTotal:   m.cpuTotal,
			CpuUsed:    m.cpuUsed,
			MemTotal:   m.memTotal,
			MemUsed:    m.memUsed,
			AccelTotal: m.accelTotalUnits,
			AccelUsed:  m.accelUsedUnits,
		})
		snap.Machines = append(snap.Machines, ms)
	}
	totals := farisched.ComputeSnapshotTotals(snapInputs)
	snap.TotalCPUMilli = totals.TotalCpu
	snap.UsedCPUMilli = totals.UsedCpu
	snap.FreeCPUMilli = totals.FreeCpu
	snap.TotalMemoryMiB = totals.TotalMem
	snap.UsedMemoryMiB = totals.UsedMem
	snap.FreeMemoryMiB = totals.FreeMem
	snap.TotalAccelerators = totals.TotalAccel
	snap.UsedAccelerators = totals.UsedAccel
	snap.FreeAccelerators = totals.FreeAccel

	ownerSet := make(map[string]struct{}, len(s.ownerBudgets)+len(s.ownerSpent))
	for owner := range s.ownerBudgets {
		ownerSet[owner] = struct{}{}
	}
	for owner := range s.ownerSpent {
		ownerSet[owner] = struct{}{}
	}
	if len(ownerSet) > 0 {
		ownerInputs := make([]farisched.OwnerBudgetInput, 0, len(ownerSet))
		for owner := range ownerSet {
			ownerInputs = append(ownerInputs, farisched.OwnerBudgetInput{
				Owner: owner,
				Limit: s.ownerBudgets[owner],
				Spent: s.ownerSpent[owner],
			})
		}
		obs := farisched.BuildOwnerBudgetStatuses(ownerInputs)
		snap.Owners = make([]OwnerBudgetStatus, len(obs))
		for i, o := range obs {
			snap.Owners[i] = OwnerBudgetStatus{
				Owner:     o.Owner,
				Limit:     o.Limit,
				Spent:     o.Spent,
				Remaining: o.Remaining,
				Unlimited: o.Unlimited,
			}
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
