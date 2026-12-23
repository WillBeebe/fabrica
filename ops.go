package fabrica

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/WillBeebe/fabrica/internal/fariarith"
	"github.com/WillBeebe/fabrica/internal/fariops"
)

func assignDeviceIDsLocked(as *accelState, count int64) []int64 {
	if count <= 0 || count > maxExplicitDeviceIDs || int64(len(as.usedDevices)) != as.used {
		return nil
	}
	usedList := make([]int64, 0, len(as.usedDevices))
	for dev := range as.usedDevices {
		usedList = append(usedList, dev)
	}
	ids, err := fariops.TryAssignDeviceIds(as.total, as.used, usedList, count)
	if err != nil || int64(len(ids)) != count {
		return nil
	}
	if as.usedDevices == nil {
		as.usedDevices = make(map[int64]struct{}, count)
	}
	for _, dev := range ids {
		as.usedDevices[dev] = struct{}{}
	}
	return ids
}

func usedCostAndRefund(m *machineState, res *Reservation, now time.Time) (actualCost, refund int64) {
	items := make([]fariarith.AccelCostItem, len(res.Accelerators))
	for i, g := range res.Accelerators {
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
	elapsed := now.Sub(res.CreatedAt)
	sameInstant := res.CreatedAt.Add(elapsed).Equal(now)
	out, err := fariarith.TryUsedCostAndRefund(cm, res.CPUMilli, res.MemoryMiB, items, res.DurationSeconds, res.Cost, int64(elapsed), sameInstant)
	if err != nil {
		return res.Cost, 0
	}
	return out.ActualCost, out.Refund
}

func (s *Scheduler) trimRequestHistoryLocked() {
	if s.maxRequestHistory <= 0 || len(s.byRequestID)-len(s.active) <= s.maxRequestHistory {
		return
	}
	entries := make([]fariops.ReqHistoryEntry, len(s.requestOrder))
	for i, reqID := range s.requestOrder {
		rec, ok := s.byRequestID[reqID]
		isActive := false
		if ok {
			_, isActive = s.active[rec.reservationID]
		}
		entries[i] = fariops.ReqHistoryEntry{RequestId: reqID, Exists: ok, IsActive: isActive}
	}
	out, err := fariops.TryTrimRequestHistory(entries, int64(s.maxRequestHistory), int64(len(s.byRequestID)), int64(len(s.active)))
	if err != nil || !out.ShouldTrim {
		return
	}
	for _, reqID := range out.ToDelete {
		delete(s.byRequestID, reqID)
	}
	s.requestOrder = out.KeptOrder
}

func inactiveStatusError(res *Reservation) error {
	code := fariops.InactiveStatusCode(string(res.Status))
	switch code {
	case "already_released":
		return fmt.Errorf("%w: %q", ErrAlreadyReleased, res.ID)
	case "already_expired":
		return fmt.Errorf("%w: %q", ErrAlreadyExpired, res.ID)
	case "already_preempted":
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
	s.expireLocked(s.clock.Now().UTC())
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
	durChk := fariops.ValidateExtendDuration(int64(extra), int64(totalDur), res.CreatedAt.Add(totalDur).Equal(newExpiresAt))
	if !durChk.F0 {
		return Reservation{}, mapSchedErr(durChk.F1, durChk.F2, ErrOverflow)
	}
	newBillableSec := durChk.F3
	m := s.machines[res.MachineID]
	newCost, err := estimateMachineCost(m, res.CPUMilli, res.MemoryMiB, res.Accelerators, newBillableSec)
	if err != nil {
		return Reservation{}, err
	}
	ownerLimit, hasOwnerLimit := s.ownerBudgets[res.Owner]
	extOut := fariops.CheckExtendBudgetAndTotals(
		res.MaxBudget, res.Cost, newCost,
		s.ownerSpent[res.Owner], hasOwnerLimit, ownerLimit,
		s.totalSpent, s.totalBudget, newBillableSec,
	)
	if !extOut.Ok {
		return Reservation{}, mapSchedErr(extOut.ErrCode, extOut.Message, ErrBudgetExceeded)
	}

	res.ExpiresAt = newExpiresAt
	res.DurationSeconds = extOut.BillableSec
	res.Cost = newCost
	res.FinalCost = newCost
	s.ownerSpent[res.Owner] = extOut.NewOwnerSpent
	s.totalSpent = extOut.NewTotalSpent
	return cloneReservation(res), nil
}

// ReserveWithPreemption attempts Reserve first and, if blocked by
// ErrInsufficientCapacity or ErrBudgetExceeded, atomically evicts the smallest
// deterministic set of strictly lower-priority Preemptible active reservations
// on a single statically eligible machine.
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
	activeRecs := make([]fariops.PreemptibleResRec, 0, len(s.active))
	for _, res := range s.active {
		activeRecs = append(activeRecs, fariops.PreemptibleResRec{
			Id:          res.ID,
			MachineId:   res.MachineID,
			Priority:    res.Priority,
			CreatedSec:  res.CreatedAt.Unix(),
			CreatedNsec: int64(res.CreatedAt.Nanosecond()),
			Preemptible: res.Preemptible,
		})
	}

	type planChoice struct {
		rec       fariops.PreemptionChoiceRec
		victimIDs []string
	}
	var best planChoice

	for _, mid := range s.machineOrder {
		m := s.machines[mid]
		if !matchesStaticConstraints(m, nr) {
			continue
		}
		eligible, err := fariops.TrySortPreemptibleForMachine(activeRecs, mid, nr.priority)
		if err != nil || len(eligible) == 0 {
			continue
		}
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
			picked = append(picked, v.Id)
			tmp.preemptLocked(v.Id, "pending", now)
			cand, cErr := tmp.selectCandidateLocked(nr, excluded)
			if cErr != nil {
				continue
			}
			choiceRec := fariops.PreemptionChoiceRec{
				Found:         true,
				MachineId:     mid,
				VictimCount:   int64(len(picked)),
				MaxVictimPrio: maxPrio,
				Cost:          cand.cost,
				AccelWaste:    cand.accelWaste,
				ResidualPpm:   cand.residualPPM,
			}
			if fariops.PreemptionPlanBetter(choiceRec, best.rec, string(nr.packing)) {
				best = planChoice{rec: choiceRec, victimIDs: slices.Clone(picked)}
			}
			break
		}
	}

	if !best.rec.Found {
		return Reservation{}, nil, origErr
	}

	excluded := make(map[string]struct{}, len(s.machineOrder)-1)
	for _, other := range s.machineOrder {
		if other != best.rec.MachineId {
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

// ReserveGroup places all requests in reqs atomically under groupID.
func (s *Scheduler) ReserveGroup(groupID string, reqs []ReserveRequest, opts GroupOptions) ([]Reservation, error) {
	reqIDs := make([]string, len(reqs))
	normalized := make([]normalizedRequest, len(reqs))
	for i, req := range reqs {
		nr, err := s.normalizeRequest(req)
		if err != nil {
			return nil, fmt.Errorf("group request[%d]: %w", i, err)
		}
		normalized[i] = nr
		reqIDs[i] = nr.requestID
	}
	if len(reqs) > 0 {
		chk, err := fariops.TryValidateGroupInputs(groupID, reqIDs)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		if !chk.Ok {
			return nil, mapSchedErr(chk.ErrCode, chk.Message, ErrInvalidRequest)
		}
	} else {
		chk, err := fariops.TryValidateGroupInputs(groupID, nil)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
		}
		if !chk.Ok {
			return nil, mapSchedErr(chk.ErrCode, chk.Message, ErrInvalidRequest)
		}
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

	cur, exists := s.machines[m.ID]
	controlsOK := true
	var curCPUUsed, curMemUsed int64
	var oldPools []fariops.UpsertOldPool
	if exists {
		curCPUUsed, curMemUsed = cur.cpuUsed, cur.memUsed
		for _, r := range s.active {
			if r.MachineID == m.ID && !controlsMatch(m.Controls, r.Grants, r.CPUMilli, r.MemoryMiB) {
				controlsOK = false
				break
			}
		}
		oldPools = make([]fariops.UpsertOldPool, len(cur.accelOrder))
		for i, model := range cur.accelOrder {
			oldA := cur.accels[model]
			maxDev := int64(-1)
			for devID := range oldA.usedDevices {
				if devID > maxDev {
					maxDev = devID
				}
			}
			oldPools[i] = fariops.UpsertOldPool{Model: model, VramMib: oldA.vramMiB, Used: oldA.used, MaxUsedDev: maxDev}
		}
	}
	newPools := make([]fariops.UpsertNewPool, len(m.Accelerators))
	for i, a := range m.Accelerators {
		newPools[i] = fariops.UpsertNewPool{Model: a.Model, VramMib: a.VRAMMiB, Total: a.Count}
	}
	uOut, err := fariops.TryValidateUpsertMachineState(
		clusterCPU, clusterMem, clusterAccel, m.CPUMilli, m.MemoryMiB, newAccelTotal,
		exists, controlsOK, curCPUUsed, curMemUsed, oldPools, newPools,
	)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidInventory, err)
	}
	if !uOut.Ok {
		return mapSchedErr(uOut.ErrCode, uOut.Message, ErrMachineBusy)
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

	if exists {
		for _, model := range cur.accelOrder {
			oldA := cur.accels[model]
			if oldA.used == 0 {
				continue
			}
			newA := next.accels[model]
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
	var activeCnt int64
	if ok {
		activeCnt = int64(m.activeCount)
	}
	out := fariops.ValidateRemoveMachine(ok, activeCnt, int64(len(s.machines)))
	if !out.Ok {
		return mapSchedErr(out.ErrCode, out.Message, ErrNotFound)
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
