package fabrica

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

func assignDeviceIDsLocked(as *accelState, count int64) []int64 {
	if count <= 0 || count > maxExplicitDeviceIDs || int64(len(as.usedDevices)) != as.used {
		return nil
	}
	if as.usedDevices == nil {
		as.usedDevices = make(map[int64]struct{}, count)
	}
	ids := make([]int64, 0, count)
	for dev := int64(0); int64(len(ids)) < count && dev < as.total; dev++ {
		if _, taken := as.usedDevices[dev]; taken {
			continue
		}
		as.usedDevices[dev] = struct{}{}
		ids = append(ids, dev)
	}
	if int64(len(ids)) != count {
		for _, dev := range ids {
			delete(as.usedDevices, dev)
		}
		return nil
	}
	return ids
}

func usedCostAndRefund(m *machineState, res *Reservation, now time.Time) (actualCost, refund int64) {
	var usedSec int64
	if elapsed := now.Sub(res.CreatedAt); elapsed > 0 {
		if !res.CreatedAt.Add(elapsed).Equal(now) {
			usedSec = res.DurationSeconds
		} else if sec, err := ceilSeconds(elapsed); err != nil || sec > res.DurationSeconds {
			usedSec = res.DurationSeconds
		} else {
			usedSec = sec
		}
	}
	actualCost, err := estimateMachineCost(m, res.CPUMilli, res.MemoryMiB, res.Accelerators, usedSec)
	if err != nil || actualCost > res.Cost {
		actualCost = res.Cost
	}
	return actualCost, res.Cost - actualCost
}

func (s *Scheduler) trimRequestHistoryLocked() {
	if s.maxRequestHistory <= 0 {
		return
	}
	terminal := len(s.byRequestID) - len(s.active)
	if terminal <= s.maxRequestHistory {
		return
	}
	kept := s.requestOrder[:0]
	for _, reqID := range s.requestOrder {
		rec, ok := s.byRequestID[reqID]
		if !ok {
			continue
		}
		if terminal > s.maxRequestHistory {
			if _, isActive := s.active[rec.reservationID]; !isActive {
				delete(s.byRequestID, reqID)
				terminal--
				continue
			}
		}
		kept = append(kept, reqID)
	}
	clear(s.requestOrder[len(kept):])
	s.requestOrder = kept
}

func inactiveStatusError(res *Reservation) error {
	switch res.Status {
	case StatusReleased:
		return fmt.Errorf("%w: %q", ErrAlreadyReleased, res.ID)
	case StatusExpired:
		return fmt.Errorf("%w: %q", ErrAlreadyExpired, res.ID)
	case StatusPreempted:
		return fmt.Errorf("%w: %q", ErrAlreadyPreempted, res.ID)
	default:
		return fmt.Errorf("%w: reservation %q has unknown status %q", ErrCorruptState, res.ID, res.Status)
	}
}

// ReleaseFenced releases reservationID only when fenceToken matches the token
// minted when the reservation was granted. A stale token returns ErrFenced.
func (s *Scheduler) ReleaseFenced(reservationID string, fenceToken uint64) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock.Now().UTC()
	s.expireLocked(now)
	res, ok := s.byID[reservationID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: %q", ErrNotFound, reservationID)
	}
	if fenceToken == 0 || res.FenceToken != fenceToken {
		return Reservation{}, fmt.Errorf("%w: %q expected %d, got %d", ErrFenced, reservationID, res.FenceToken, fenceToken)
	}
	return s.releaseLocked(reservationID)
}

// CheckCurrent verifies that reservationID exists, is still active after
// sweeping expired leases, and matches fenceToken.
func (s *Scheduler) CheckCurrent(reservationID string, fenceToken uint64) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(s.clock.Now().UTC())
	res, ok := s.byID[reservationID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: %q", ErrNotFound, reservationID)
	}
	if fenceToken == 0 || res.FenceToken != fenceToken {
		return Reservation{}, fmt.Errorf("%w: %q expected %d, got %d", ErrFenced, reservationID, res.FenceToken, fenceToken)
	}
	if res.Status != StatusActive {
		return Reservation{}, inactiveStatusError(res)
	}
	return cloneReservation(res), nil
}

// Extend lengthens an active reservation by extra, charging incremental credits
// against the reservation's original max_budget (if set), owner budget, and total budget.
func (s *Scheduler) Extend(reservationID string, extra time.Duration) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.extendLocked(reservationID, 0, extra)
}

// ExtendByRequestID lengthens the active reservation associated with requestID.
func (s *Scheduler) ExtendByRequestID(requestID string, extra time.Duration) (Reservation, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byRequestID[requestID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: unknown request_id %q", ErrNotFound, requestID)
	}
	return s.extendLocked(rec.reservationID, 0, extra)
}

// ExtendFenced lengthens reservationID by extra only when fenceToken matches.
func (s *Scheduler) ExtendFenced(reservationID string, fenceToken uint64, extra time.Duration) (Reservation, error) {
	if fenceToken == 0 {
		return Reservation{}, fmt.Errorf("%w: zero fence token", ErrFenced)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.extendLocked(reservationID, fenceToken, extra)
}

func (s *Scheduler) extendLocked(reservationID string, fenceToken uint64, extra time.Duration) (Reservation, error) {
	if extra <= 0 {
		return Reservation{}, fmt.Errorf("%w: extension duration must be positive", ErrInvalidRequest)
	}
	s.expireLocked(s.clock.Now().UTC())
	res, ok := s.byID[reservationID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: %q", ErrNotFound, reservationID)
	}
	if fenceToken != 0 && res.FenceToken != fenceToken {
		return Reservation{}, fmt.Errorf("%w: %q expected %d, got %d", ErrFenced, reservationID, res.FenceToken, fenceToken)
	}
	if res.Status != StatusActive {
		return Reservation{}, inactiveStatusError(res)
	}
	newExpiresAt, err := checkedAddTime(res.ExpiresAt, extra)
	if err != nil {
		return Reservation{}, fmt.Errorf("%w: extended expiry timestamp overflows", err)
	}
	totalDur := newExpiresAt.Sub(res.CreatedAt)
	if totalDur <= 0 || totalDur > maxReservationTTL || !res.CreatedAt.Add(totalDur).Equal(newExpiresAt) {
		return Reservation{}, fmt.Errorf("%w: total reservation ttl exceeds maximum horizon", ErrOverflow)
	}
	newBillableSec, err := ceilSeconds(totalDur)
	if err != nil {
		return Reservation{}, err
	}
	m := s.machines[res.MachineID]
	newCost, err := estimateMachineCost(m, res.CPUMilli, res.MemoryMiB, res.Accelerators, newBillableSec)
	if err != nil {
		return Reservation{}, err
	}
	if res.MaxBudget > 0 && newCost > res.MaxBudget {
		return Reservation{}, fmt.Errorf("%w: extended cost %d exceeds max_budget %d", ErrBudgetExceeded, newCost, res.MaxBudget)
	}
	delta := newCost - res.Cost
	if delta < 0 {
		delta = 0
	}
	budgetExceeded, overflow := s.checkBudgetLocked(res.Owner, 0, delta)
	if overflow {
		return Reservation{}, ErrOverflow
	}
	if budgetExceeded {
		return Reservation{}, ErrBudgetExceeded
	}
	newOwnerSpent, err := checkedAddInt64(s.ownerSpent[res.Owner], delta)
	if err != nil {
		return Reservation{}, ErrOverflow
	}
	newTotalSpent, err := checkedAddInt64(s.totalSpent, delta)
	if err != nil {
		return Reservation{}, ErrOverflow
	}

	res.ExpiresAt = newExpiresAt
	res.DurationSeconds = newBillableSec
	res.Cost = newCost
	res.FinalCost = newCost
	s.ownerSpent[res.Owner] = newOwnerSpent
	s.totalSpent = newTotalSpent
	return cloneReservation(res), nil
}

// ReserveWithPreemption attempts Reserve first and, if blocked by
// ErrInsufficientCapacity or ErrBudgetExceeded, atomically evicts the smallest
// deterministic set of strictly lower-priority Preemptible active reservations
// on a single statically eligible machine (lowest priority, newest created_at,
// lexicographical id) to place req. Returns the granted reservation and the
// preempted victims (refunded pro-rata at the current clock time).
func (s *Scheduler) ReserveWithPreemption(req ReserveRequest) (Reservation, []Reservation, error) {
	nr, err := s.normalizeRequest(req)
	if err != nil {
		return Reservation{}, nil, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now().UTC()
	s.expireLocked(now)

	granted, err := s.reserveLocked(nr, now, "", nil)
	if err == nil {
		return granted, nil, nil
	}
	if !errors.Is(err, ErrInsufficientCapacity) && !errors.Is(err, ErrBudgetExceeded) {
		return Reservation{}, nil, err
	}
	origErr := err

	baseState := s.exportStateLocked()
	type planChoice struct {
		machineID     string
		victimIDs     []string
		maxVictimPrio int64
		cost          int64
		accelWaste    int64
		residualPPM   uint64
		found         bool
	}
	var best planChoice

	for _, mid := range s.machineOrder {
		m := s.machines[mid]
		if !matchesStaticConstraints(m, nr) {
			continue
		}
		var eligible []*Reservation
		for _, res := range s.active {
			if res.MachineID == mid && res.Preemptible && res.Priority < nr.priority {
				eligible = append(eligible, res)
			}
		}
		if len(eligible) == 0 {
			continue
		}
		slices.SortFunc(eligible, func(a, b *Reservation) int {
			if a.Priority != b.Priority {
				if a.Priority < b.Priority {
					return -1
				}
				return 1
			}
			if !a.CreatedAt.Equal(b.CreatedAt) {
				if a.CreatedAt.After(b.CreatedAt) {
					return -1
				}
				return 1
			}
			return strings.Compare(a.ID, b.ID)
		})

		excluded := make(map[string]struct{}, len(s.machineOrder)-1)
		for _, other := range s.machineOrder {
			if other != mid {
				excluded[other] = struct{}{}
			}
		}

		tmp, rErr := RestoreScheduler(baseState, WithClock(NewManualClock(now)), WithMaxRequestHistory(s.maxRequestHistory))
		if rErr != nil {
			continue
		}
		var maxPrio int64
		var picked []string
		for i, v := range eligible {
			if i == 0 || v.Priority > maxPrio {
				maxPrio = v.Priority
			}
			picked = append(picked, v.ID)
			tmp.preemptLocked(v.ID, "pending", now)
			cand, cErr := tmp.selectCandidateLocked(nr, excluded)
			if cErr != nil {
				continue
			}
			choice := planChoice{
				machineID:     mid,
				victimIDs:     slices.Clone(picked),
				maxVictimPrio: maxPrio,
				cost:          cand.cost,
				accelWaste:    cand.accelWaste,
				residualPPM:   cand.residualPPM,
				found:         true,
			}
			if !best.found ||
				len(choice.victimIDs) < len(best.victimIDs) ||
				(len(choice.victimIDs) == len(best.victimIDs) && choice.maxVictimPrio < best.maxVictimPrio) ||
				(len(choice.victimIDs) == len(best.victimIDs) && choice.maxVictimPrio == best.maxVictimPrio &&
					candidateBetter(
						scoredCandidate{machine: m, cost: choice.cost, accelWaste: choice.accelWaste, residualPPM: choice.residualPPM},
						scoredCandidate{machine: s.machines[best.machineID], cost: best.cost, accelWaste: best.accelWaste, residualPPM: best.residualPPM},
						nr.packing,
					)) {
				best = choice
			}
			break
		}
	}

	if !best.found {
		return Reservation{}, nil, origErr
	}

	excluded := make(map[string]struct{}, len(s.machineOrder)-1)
	for _, other := range s.machineOrder {
		if other != best.machineID {
			excluded[other] = struct{}{}
		}
	}
	backup := baseState
	victims := make([]Reservation, 0, len(best.victimIDs))
	victimPtrs := make([]*Reservation, 0, len(best.victimIDs))
	for _, vid := range best.victimIDs {
		vp := s.preemptLocked(vid, "", now)
		victimPtrs = append(victimPtrs, vp)
	}
	granted, err = s.reserveLocked(nr, now, "", excluded)
	if err != nil {
		if rErr := s.restoreFromStateLocked(backup); rErr != nil {
			return Reservation{}, nil, errors.Join(err, rErr)
		}
		return Reservation{}, nil, err
	}
	for _, vp := range victimPtrs {
		vp.PreemptedBy = granted.ID
		victims = append(victims, cloneReservation(vp))
	}
	return granted, victims, nil
}

func (s *Scheduler) preemptLocked(reservationID, preemptedBy string, now time.Time) *Reservation {
	res := s.byID[reservationID]
	m := s.machines[res.MachineID]
	s.reclaimCapacityLocked(m, res)
	actualCost, refund := usedCostAndRefund(m, res, now)
	s.ownerSpent[res.Owner] -= refund
	s.totalSpent -= refund
	at := now
	res.Status = StatusPreempted
	res.PreemptedAt = &at
	res.PreemptedBy = preemptedBy
	res.FinalCost = actualCost
	res.Refunded = refund
	delete(s.active, res.ID)
	s.trimRequestHistoryLocked()
	return res
}

// ReserveGroup places all requests in reqs atomically under groupID. If any
// request fails, all earlier placements in the call are rolled back. Replaying
// the exact same groupID and normalized requests returns the original
// reservations with Replayed=true; partial overlap returns ErrRequestConflict.
func (s *Scheduler) ReserveGroup(groupID string, reqs []ReserveRequest, opts GroupOptions) ([]Reservation, error) {
	if strings.TrimSpace(groupID) == "" || groupID != strings.TrimSpace(groupID) {
		return nil, fmt.Errorf("%w: group_id must be non-empty without surrounding whitespace", ErrInvalidRequest)
	}
	if len(reqs) == 0 {
		return nil, fmt.Errorf("%w: group must contain at least one request", ErrInvalidRequest)
	}

	normalized := make([]normalizedRequest, len(reqs))
	seen := make(map[string]struct{}, len(reqs))
	for i, req := range reqs {
		nr, err := s.normalizeRequest(req)
		if err != nil {
			return nil, fmt.Errorf("group request[%d]: %w", i, err)
		}
		if _, dup := seen[nr.requestID]; dup {
			return nil, fmt.Errorf("%w: duplicate request_id %q in group %q", ErrInvalidRequest, nr.requestID, groupID)
		}
		seen[nr.requestID] = struct{}{}
		normalized[i] = nr
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.clock.Now().UTC()
	s.expireLocked(now)

	existingCount := 0
	for _, nr := range normalized {
		if _, ok := s.byRequestID[nr.requestID]; ok {
			existingCount++
		}
	}
	if existingCount > 0 {
		if existingCount != len(normalized) {
			return nil, fmt.Errorf("%w: group %q partially overlaps existing request_ids", ErrRequestConflict, groupID)
		}
		out := make([]Reservation, len(normalized))
		for i, nr := range normalized {
			rec := s.byRequestID[nr.requestID]
			orig := s.byID[rec.reservationID]
			if rec.fingerprint != nr.fingerprint || orig.GroupID != groupID {
				return nil, fmt.Errorf("%w: request_id %q conflicts with prior group/parameters", ErrRequestConflict, nr.requestID)
			}
			cp := cloneReservation(orig)
			cp.Replayed = true
			out[i] = cp
		}
		return out, nil
	}

	backup := s.exportStateLocked()
	var extraExcluded map[string]struct{}
	if opts.DistinctMachines {
		extraExcluded = make(map[string]struct{}, len(normalized))
	}
	out := make([]Reservation, 0, len(normalized))
	for _, nr := range normalized {
		res, err := s.reserveLocked(nr, now, groupID, extraExcluded)
		if err != nil {
			if rErr := s.restoreFromStateLocked(backup); rErr != nil {
				return nil, errors.Join(err, rErr)
			}
			return nil, err
		}
		if opts.DistinctMachines {
			extraExcluded[res.MachineID] = struct{}{}
		}
		out = append(out, res)
	}
	return out, nil
}

// UpsertMachine registers a new machine or updates an existing machine's
// metadata, pricing, and capacity. Shrinking any resource below active usage
// (or removing an in-use accelerator model or device index) returns ErrMachineBusy.
func (s *Scheduler) UpsertMachine(m Machine) error {
	newAccelTotal, err := validateMachine(m)
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.expireLocked(s.clock.Now().UTC())

	var clusterCPU, clusterMem, clusterAccel int64
	for _, id := range s.machineOrder {
		if id == m.ID {
			continue
		}
		other := s.machines[id]
		clusterCPU += other.cpuTotal
		clusterMem += other.memTotal
		clusterAccel += other.accelTotalUnits
	}
	if _, err := checkedAddInt64(clusterCPU, m.CPUMilli); err != nil {
		return fmt.Errorf("%w: cluster total cpu_milli overflows", err)
	}
	if _, err := checkedAddInt64(clusterMem, m.MemoryMiB); err != nil {
		return fmt.Errorf("%w: cluster total memory_mib overflows", err)
	}
	if _, err := checkedAddInt64(clusterAccel, newAccelTotal); err != nil {
		return fmt.Errorf("%w: cluster total accelerator count overflows", err)
	}

	next := &machineState{
		controls:        cloneControls(m.Controls),
		id:              m.ID,
		labels:          cloneStringMap(m.Labels),
		cordoned:        m.Cordoned,
		cpuTotal:        m.CPUMilli,
		memTotal:        m.MemoryMiB,
		accels:          make(map[string]*accelState, len(m.Accelerators)),
		accelTotalUnits: newAccelTotal,
		cost: CostModel{
			BasePerSec:         m.Cost.BasePerSec,
			CPUCorePerSec:      m.Cost.CPUCorePerSec,
			MemoryGiBPerSec:    m.Cost.MemoryGiBPerSec,
			AccelPerUnitPerSec: cloneInt64Map(m.Cost.AccelPerUnitPerSec),
		},
	}
	for _, a := range m.Accelerators {
		next.accels[a.Model] = &accelState{
			model:   a.Model,
			vramMiB: a.VRAMMiB,
			total:   a.Count,
		}
		next.accelOrder = append(next.accelOrder, a.Model)
	}
	slices.Sort(next.accelOrder)

	if cur, exists := s.machines[m.ID]; exists {
		for _, r := range s.active {
			if r.MachineID == m.ID && !controlsMatch(next.controls, r.Grants, r.CPUMilli, r.MemoryMiB) {
				return fmt.Errorf("%w: cannot remove active grant controls on %q", ErrMachineBusy, m.ID)
			}
		}
		if m.CPUMilli < cur.cpuUsed {
			return fmt.Errorf("%w: machine %q cpu_milli %d below used %d", ErrMachineBusy, m.ID, m.CPUMilli, cur.cpuUsed)
		}
		if m.MemoryMiB < cur.memUsed {
			return fmt.Errorf("%w: machine %q memory_mib %d below used %d", ErrMachineBusy, m.ID, m.MemoryMiB, cur.memUsed)
		}
		for _, model := range cur.accelOrder {
			oldA := cur.accels[model]
			if oldA.used == 0 {
				continue
			}
			newA, ok := next.accels[model]
			if !ok {
				return fmt.Errorf("%w: machine %q cannot remove in-use accelerator %q", ErrMachineBusy, m.ID, model)
			}
			if newA.total < oldA.used {
				return fmt.Errorf("%w: machine %q accelerator %q count %d below used %d", ErrMachineBusy, m.ID, model, newA.total, oldA.used)
			}
			if newA.vramMiB < oldA.vramMiB {
				return fmt.Errorf("%w: machine %q accelerator %q vram_mib %d below active %d", ErrMachineBusy, m.ID, model, newA.vramMiB, oldA.vramMiB)
			}
			for devID := range oldA.usedDevices {
				if devID >= newA.total {
					return fmt.Errorf("%w: machine %q accelerator %q device %d still allocated", ErrMachineBusy, m.ID, model, devID)
				}
			}
			newA.used = oldA.used
			if len(oldA.usedDevices) > 0 {
				newA.usedDevices = make(map[int64]struct{}, len(oldA.usedDevices))
				for devID := range oldA.usedDevices {
					newA.usedDevices[devID] = struct{}{}
				}
			}
		}
		next.cpuUsed = cur.cpuUsed
		next.memUsed = cur.memUsed
		next.accelUsedUnits = cur.accelUsedUnits
		next.activeCount = cur.activeCount
		s.machines[m.ID] = next
		return nil
	}

	s.machines[m.ID] = next
	s.machineOrder = append(s.machineOrder, m.ID)
	slices.Sort(s.machineOrder)
	return nil
}

// RemoveMachine removes an idle machine from the scheduler. It refuses to
// remove a machine with active reservations (ErrMachineBusy) or the final
// remaining machine (ErrInvalidInventory).
func (s *Scheduler) RemoveMachine(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.expireLocked(s.clock.Now().UTC())
	m, ok := s.machines[id]
	if !ok {
		return fmt.Errorf("%w: machine %q", ErrNotFound, id)
	}
	if m.activeCount > 0 {
		return fmt.Errorf("%w: machine %q has %d active reservation(s)", ErrMachineBusy, id, m.activeCount)
	}
	if len(s.machines) <= 1 {
		return fmt.Errorf("%w: cannot remove the last machine %q", ErrInvalidInventory, id)
	}
	delete(s.machines, id)
	idx, _ := slices.BinarySearch(s.machineOrder, id)
	s.machineOrder = slices.Delete(s.machineOrder, idx, idx+1)
	return nil
}

// SetCordoned updates whether machine id accepts new reservations.
func (s *Scheduler) SetCordoned(id string, cordoned bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.machines[id]
	if !ok {
		return fmt.Errorf("%w: machine %q", ErrNotFound, id)
	}
	m.cordoned = cordoned
	return nil
}

// Inventory returns a deep copy of the scheduler's current machine inventory and budgets.
func (s *Scheduler) Inventory() Inventory {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inventoryLocked()
}

func (s *Scheduler) inventoryLocked() Inventory {
	inv := Inventory{
		Machines:       make([]Machine, 0, len(s.machineOrder)),
		DefaultPacking: s.defaultPacking,
		OwnerBudgets:   cloneInt64Map(s.ownerBudgets),
		TotalBudget:    s.totalBudget,
	}
	for _, id := range s.machineOrder {
		ms := s.machines[id]
		m := Machine{
			Controls:  cloneControls(ms.controls),
			ID:        ms.id,
			Labels:    cloneStringMap(ms.labels),
			CPUMilli:  ms.cpuTotal,
			MemoryMiB: ms.memTotal,
			Cordoned:  ms.cordoned,
			Cost: CostModel{
				BasePerSec:         ms.cost.BasePerSec,
				CPUCorePerSec:      ms.cost.CPUCorePerSec,
				MemoryGiBPerSec:    ms.cost.MemoryGiBPerSec,
				AccelPerUnitPerSec: cloneInt64Map(ms.cost.AccelPerUnitPerSec),
			},
		}
		if len(ms.accelOrder) > 0 {
			m.Accelerators = make([]Accelerator, 0, len(ms.accelOrder))
			for _, model := range ms.accelOrder {
				as := ms.accels[model]
				m.Accelerators = append(m.Accelerators, Accelerator{
					Model:   as.model,
					Count:   as.total,
					VRAMMiB: as.vramMiB,
				})
			}
		}
		inv.Machines = append(inv.Machines, m)
	}
	return inv
}
