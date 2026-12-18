package fabrica

import (
	"fmt"
	"slices"
	"strings"
)

// StateSchema identifies the canonical persisted scheduler snapshot format.
const StateSchema = "fabrica/state/v1"

// RequestRecordState stores one request-ID idempotency fingerprint entry.
type RequestRecordState struct {
	RequestID     string `json:"request_id"`
	Fingerprint   string `json:"fingerprint"`
	ReservationID string `json:"reservation_id"`
}

// State is a deterministic, JSON-serializable snapshot of a Scheduler's full
// durable state. Capacity counters are recomputed and checked on restore.
type State struct {
	Schema       string               `json:"schema"`
	Inventory    Inventory            `json:"inventory"`
	NextSeq      uint64               `json:"next_seq"`
	TotalSpent   int64                `json:"total_spent"`
	OwnerSpent   map[string]int64     `json:"owner_spent,omitempty"`
	Reservations []Reservation        `json:"reservations,omitempty"`
	Requests     []RequestRecordState `json:"requests,omitempty"`
	RequestOrder []string             `json:"request_order,omitempty"`
}

// ExportState captures the scheduler's complete state in deterministic order.
func (s *Scheduler) ExportState() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.exportStateLocked()
}

func (s *Scheduler) exportStateLocked() State {
	resIDs := make([]string, 0, len(s.byID))
	for id := range s.byID {
		resIDs = append(resIDs, id)
	}
	slices.Sort(resIDs)
	reservations := make([]Reservation, 0, len(resIDs))
	for _, id := range resIDs {
		reservations = append(reservations, cloneReservation(s.byID[id]))
	}

	reqIDs := make([]string, 0, len(s.byRequestID))
	for id := range s.byRequestID {
		reqIDs = append(reqIDs, id)
	}
	slices.Sort(reqIDs)
	requests := make([]RequestRecordState, 0, len(reqIDs))
	for _, id := range reqIDs {
		rec := s.byRequestID[id]
		requests = append(requests, RequestRecordState{
			RequestID:     id,
			Fingerprint:   rec.fingerprint,
			ReservationID: rec.reservationID,
		})
	}

	ownerSpent := make(map[string]int64, len(s.ownerSpent))
	for owner, spent := range s.ownerSpent {
		if spent != 0 {
			ownerSpent[owner] = spent
		}
	}
	if len(ownerSpent) == 0 {
		ownerSpent = nil
	}

	return State{
		Schema:       StateSchema,
		Inventory:    s.inventoryLocked(),
		NextSeq:      s.nextSeq,
		TotalSpent:   s.totalSpent,
		OwnerSpent:   ownerSpent,
		Reservations: reservations,
		Requests:     requests,
		RequestOrder: slices.Clone(s.requestOrder),
	}
}

// RestoreScheduler rebuilds a Scheduler from st, rejecting unknown schemas,
// invalid inventories, capacity overcommit, duplicate device assignments,
// dangling request records, or inconsistent budget totals with ErrCorruptState.
func RestoreScheduler(st State, opts ...Option) (*Scheduler, error) {
	if st.Schema != StateSchema {
		return nil, fmt.Errorf("%w: unexpected schema %q", ErrCorruptState, st.Schema)
	}
	s, err := NewScheduler(st.Inventory, opts...)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	if err := s.restoreFromStateLocked(st); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Scheduler) restoreFromStateLocked(st State) error {
	if st.Schema != StateSchema {
		return fmt.Errorf("%w: unexpected schema %q", ErrCorruptState, st.Schema)
	}
	fresh, err := NewScheduler(st.Inventory, WithClock(s.clock), WithMaxRequestHistory(s.maxRequestHistory))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrCorruptState, err)
	}
	if st.TotalSpent < 0 {
		return fmt.Errorf("%w: negative total_spent %d", ErrCorruptState, st.TotalSpent)
	}
	for owner, spent := range st.OwnerSpent {
		if strings.TrimSpace(owner) == "" || owner != strings.TrimSpace(owner) || spent < 0 {
			return fmt.Errorf("%w: invalid owner_spent entry %q=%d", ErrCorruptState, owner, spent)
		}
	}

	fresh.nextSeq = st.NextSeq
	var computedTotal int64
	computedOwners := make(map[string]int64, len(st.OwnerSpent))

	for i := range st.Reservations {
		r := cloneReservation(&st.Reservations[i])
		if strings.TrimSpace(r.ID) == "" || r.ID != strings.TrimSpace(r.ID) {
			return fmt.Errorf("%w: reservation[%d] has empty id", ErrCorruptState, i)
		}
		if _, dup := fresh.byID[r.ID]; dup {
			return fmt.Errorf("%w: duplicate reservation id %q", ErrCorruptState, r.ID)
		}
		if r.FenceToken > st.NextSeq {
			return fmt.Errorf("%w: reservation %q fence_token %d exceeds next_seq %d", ErrCorruptState, r.ID, r.FenceToken, st.NextSeq)
		}
		if strings.TrimSpace(r.Owner) == "" || r.Owner != strings.TrimSpace(r.Owner) {
			return fmt.Errorf("%w: reservation %q has invalid owner %q", ErrCorruptState, r.ID, r.Owner)
		}
		if r.CPUMilli < 0 || r.MemoryMiB < 0 || r.Cost < 0 || r.FinalCost < 0 || r.Refunded < 0 || r.MaxBudget < 0 || r.DurationSeconds <= 0 {
			return fmt.Errorf("%w: reservation %q has invalid numeric field", ErrCorruptState, r.ID)
		}
		if r.CreatedAt.IsZero() || !r.ExpiresAt.After(r.CreatedAt) {
			return fmt.Errorf("%w: reservation %q has invalid lifetime", ErrCorruptState, r.ID)
		}
		r.CreatedAt = r.CreatedAt.UTC()
		r.ExpiresAt = r.ExpiresAt.UTC()
		if r.ReleasedAt != nil {
			t := r.ReleasedAt.UTC()
			r.ReleasedAt = &t
		}
		if r.PreemptedAt != nil {
			t := r.PreemptedAt.UTC()
			r.PreemptedAt = &t
		}
		m, ok := fresh.machines[r.MachineID]
		if !ok {
			return fmt.Errorf("%w: reservation %q references unknown machine %q", ErrCorruptState, r.ID, r.MachineID)
		}
		g, err := NormalizeGrants(r.Grants)
		if err != nil || (g != nil && r.FenceToken == 0) {
			return fmt.Errorf("%w: reservation %q has invalid grants or fence", ErrCorruptState, r.ID)
		}
		r.Grants = g
		for id, call := range r.ModelCalls {
			if err := r.charge(id, call); err != nil {
				return fmt.Errorf("%w: reservation %q model accounting: %v", ErrCorruptState, r.ID, err)
			}
		}
		switch r.Status {
		case StatusActive:
			if !controlsMatch(m.controls, g, r.CPUMilli, r.MemoryMiB) {
				return fmt.Errorf("%w: machine %q cannot enforce grants of %q", ErrCorruptState, m.id, r.ID)
			}
			newCPU, cErr := checkedAddInt64(m.cpuUsed, r.CPUMilli)
			if cErr != nil || newCPU > m.cpuTotal {
				return fmt.Errorf("%w: machine %q cpu overcommit restoring %q", ErrCorruptState, m.id, r.ID)
			}
			newMem, mErr := checkedAddInt64(m.memUsed, r.MemoryMiB)
			if mErr != nil || newMem > m.memTotal {
				return fmt.Errorf("%w: machine %q memory overcommit restoring %q", ErrCorruptState, m.id, r.ID)
			}
			m.cpuUsed = newCPU
			m.memUsed = newMem
			for _, g := range r.Accelerators {
				if g.Count <= 0 {
					return fmt.Errorf("%w: reservation %q has non-positive accelerator grant count", ErrCorruptState, r.ID)
				}
				as, exists := m.accels[g.Model]
				if !exists {
					return fmt.Errorf("%w: reservation %q references unknown accelerator %q on %q", ErrCorruptState, r.ID, g.Model, m.id)
				}
				newUsed, aErr := checkedAddInt64(as.used, g.Count)
				if aErr != nil || newUsed > as.total {
					return fmt.Errorf("%w: machine %q accelerator %q overcommit restoring %q", ErrCorruptState, m.id, g.Model, r.ID)
				}
				newTot, tErr := checkedAddInt64(m.accelUsedUnits, g.Count)
				if tErr != nil || newTot > m.accelTotalUnits {
					return fmt.Errorf("%w: machine %q total accelerator overcommit restoring %q", ErrCorruptState, m.id, r.ID)
				}
				if len(g.DeviceIDs) > 0 {
					if int64(len(g.DeviceIDs)) != g.Count {
						return fmt.Errorf("%w: reservation %q accelerator %q device_ids length mismatch", ErrCorruptState, r.ID, g.Model)
					}
					if as.usedDevices == nil {
						as.usedDevices = make(map[int64]struct{}, len(g.DeviceIDs))
					}
					for _, devID := range g.DeviceIDs {
						if devID < 0 || devID >= as.total {
							return fmt.Errorf("%w: reservation %q accelerator %q device_id %d out of range", ErrCorruptState, r.ID, g.Model, devID)
						}
						if _, dup := as.usedDevices[devID]; dup {
							return fmt.Errorf("%w: reservation %q accelerator %q duplicate device_id %d", ErrCorruptState, r.ID, g.Model, devID)
						}
						as.usedDevices[devID] = struct{}{}
					}
				}
				as.used = newUsed
				m.accelUsedUnits = newTot
			}
			m.activeCount++
			fresh.active[r.ID] = &r
		case StatusReleased:
			if r.ReleasedAt == nil {
				return fmt.Errorf("%w: released reservation %q missing released_at", ErrCorruptState, r.ID)
			}
		case StatusPreempted:
			if r.PreemptedAt == nil {
				return fmt.Errorf("%w: preempted reservation %q missing preempted_at", ErrCorruptState, r.ID)
			}
		case StatusExpired:
		default:
			return fmt.Errorf("%w: reservation %q has unsupported status %q", ErrCorruptState, r.ID, r.Status)
		}

		nextTotal, err := checkedAddInt64(computedTotal, r.FinalCost)
		if err != nil {
			return fmt.Errorf("%w: total_spent overflow", ErrCorruptState)
		}
		computedTotal = nextTotal
		nextOwner, err := checkedAddInt64(computedOwners[r.Owner], r.FinalCost)
		if err != nil {
			return fmt.Errorf("%w: owner_spent overflow for %q", ErrCorruptState, r.Owner)
		}
		computedOwners[r.Owner] = nextOwner
		fresh.byID[r.ID] = &r
	}

	if computedTotal != st.TotalSpent {
		return fmt.Errorf("%w: total_spent %d does not match reservation sum %d", ErrCorruptState, st.TotalSpent, computedTotal)
	}
	for owner, spent := range st.OwnerSpent {
		if computedOwners[owner] != spent {
			return fmt.Errorf("%w: owner_spent[%q]=%d does not match reservation sum %d", ErrCorruptState, owner, spent, computedOwners[owner])
		}
	}
	for owner, spent := range computedOwners {
		if st.OwnerSpent[owner] != spent {
			return fmt.Errorf("%w: owner_spent[%q]=%d does not match reservation sum %d", ErrCorruptState, owner, st.OwnerSpent[owner], spent)
		}
	}
	fresh.totalSpent = computedTotal
	for owner, spent := range computedOwners {
		if spent != 0 {
			fresh.ownerSpent[owner] = spent
		}
	}

	for i, rr := range st.Requests {
		if strings.TrimSpace(rr.RequestID) == "" || rr.RequestID != strings.TrimSpace(rr.RequestID) || rr.Fingerprint == "" {
			return fmt.Errorf("%w: request[%d] missing request_id or fingerprint", ErrCorruptState, i)
		}
		if _, dup := fresh.byRequestID[rr.RequestID]; dup {
			return fmt.Errorf("%w: duplicate request_id %q", ErrCorruptState, rr.RequestID)
		}
		r, ok := fresh.byID[rr.ReservationID]
		if !ok {
			return fmt.Errorf("%w: request_id %q references unknown reservation %q", ErrCorruptState, rr.RequestID, rr.ReservationID)
		}
		_, suffix, _ := strings.Cut(rr.Fingerprint, ".")
		if r.RequestID != rr.RequestID || strings.TrimPrefix(grantFingerprint(r.Grants), ".") != suffix {
			return fmt.Errorf("%w: inconsistent request or grants for reservation %q", ErrCorruptState, r.ID)
		}
		fresh.byRequestID[rr.RequestID] = requestRecord{
			fingerprint:   rr.Fingerprint,
			reservationID: rr.ReservationID,
		}
	}
	for _, r := range fresh.active {
		if r.Grants != nil && fresh.byRequestID[r.RequestID].reservationID != r.ID {
			return fmt.Errorf("%w: active grant %q missing request record", ErrCorruptState, r.ID)
		}
	}
	seenOrder := make(map[string]struct{}, len(fresh.byRequestID))
	for _, reqID := range st.RequestOrder {
		if _, exists := fresh.byRequestID[reqID]; !exists {
			continue
		}
		if _, dup := seenOrder[reqID]; dup {
			continue
		}
		seenOrder[reqID] = struct{}{}
		fresh.requestOrder = append(fresh.requestOrder, reqID)
	}
	if len(fresh.requestOrder) < len(fresh.byRequestID) {
		var missing []string
		for reqID := range fresh.byRequestID {
			if _, ok := seenOrder[reqID]; !ok {
				missing = append(missing, reqID)
			}
		}
		slices.Sort(missing)
		fresh.requestOrder = append(fresh.requestOrder, missing...)
	}

	s.defaultPacking = fresh.defaultPacking
	s.totalBudget = fresh.totalBudget
	s.totalSpent = fresh.totalSpent
	s.ownerBudgets = fresh.ownerBudgets
	s.ownerSpent = fresh.ownerSpent
	s.machineOrder = fresh.machineOrder
	s.machines = fresh.machines
	s.nextSeq = fresh.nextSeq
	s.byID = fresh.byID
	s.active = fresh.active
	s.byRequestID = fresh.byRequestID
	s.requestOrder = fresh.requestOrder
	return nil
}
