package fabrica

import (
	"fmt"
	"slices"
	"strings"

	"github.com/WillBeebe/fabrica/internal/faristate"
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
	fresh, err := NewScheduler(st.Inventory, WithClock(s.clock), WithMaxRequestHistory(s.maxRequestHistory))
	invValid := err == nil
	invErr := ""
	if err != nil {
		invErr = err.Error()
	}

	ownerEntries := make([]faristate.OwnerSpentInput, 0, len(st.OwnerSpent))
	for owner, spent := range st.OwnerSpent {
		ownerEntries = append(ownerEntries, faristate.OwnerSpentInput{Owner: owner, Spent: spent})
	}

	var machineInputs []faristate.StateMachineInput
	if fresh != nil {
		machineInputs = make([]faristate.StateMachineInput, len(fresh.machineOrder))
		for i, id := range fresh.machineOrder {
			m := fresh.machines[id]
			pools := make([]faristate.StatePoolInput, len(m.accelOrder))
			for pi, model := range m.accelOrder {
				pools[pi] = faristate.StatePoolInput{Model: model, Total: m.accels[model].total}
			}
			machineInputs[i] = faristate.StateMachineInput{
				Id:              m.id,
				CpuTotal:        m.cpuTotal,
				MemTotal:        m.memTotal,
				AccelTotalUnits: m.accelTotalUnits,
				Pools:           pools,
			}
		}
	}

	clones := make([]Reservation, len(st.Reservations))
	resInputs := make([]faristate.StateReservationInput, len(st.Reservations))
	resGrantsByID := make(map[string]*Grants, len(st.Reservations))

	for i := range st.Reservations {
		r := cloneReservation(&st.Reservations[i])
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
		g, gErr := NormalizeGrants(r.Grants)
		grantsValid := gErr == nil
		if grantsValid {
			r.Grants = g
		}
		mcValid := true
		mcErr := ""
		for cid, call := range r.ModelCalls {
			if cErr := r.charge(cid, call); cErr != nil {
				mcValid = false
				mcErr = cErr.Error()
				break
			}
		}
		ctrlMatch := false
		if fresh != nil {
			if m, ok := fresh.machines[r.MachineID]; ok {
				ctrlMatch = controlsMatch(m.controls, r.Grants, r.CPUMilli, r.MemoryMiB)
			}
		}
		accels := make([]faristate.ResAccelGrantInput, len(r.Accelerators))
		for ai, ag := range r.Accelerators {
			accels[ai] = faristate.ResAccelGrantInput{Model: ag.Model, Count: ag.Count, DeviceIds: ag.DeviceIDs}
		}
		clones[i] = r
		resGrantsByID[r.ID] = r.Grants
		resInputs[i] = faristate.StateReservationInput{
			Id:                  r.ID,
			RequestId:           r.RequestID,
			FenceToken:          r.FenceToken,
			Owner:               r.Owner,
			MachineId:           r.MachineID,
			CpuMilli:            r.CPUMilli,
			MemoryMib:           r.MemoryMiB,
			Cost:                r.Cost,
			FinalCost:           r.FinalCost,
			Refunded:            r.Refunded,
			MaxBudget:           r.MaxBudget,
			DurationSeconds:     r.DurationSeconds,
			CreatedZero:         r.CreatedAt.IsZero(),
			ExpiresAfterCreated: r.ExpiresAt.After(r.CreatedAt),
			HasGrants:           r.Grants != nil,
			GrantsValid:         grantsValid,
			ModelCallsValid:     mcValid,
			ModelCallsErr:       mcErr,
			ControlsMatch:       ctrlMatch,
			Status:              string(r.Status),
			HasReleasedAt:       r.ReleasedAt != nil,
			HasPreemptedAt:      r.PreemptedAt != nil,
			Accelerators:        accels,
		}
	}

	reqInputs := make([]faristate.StateRequestInput, len(st.Requests))
	for i, rr := range st.Requests {
		sfx := strings.TrimPrefix(grantFingerprint(resGrantsByID[rr.ReservationID]), ".")
		reqInputs[i] = faristate.StateRequestInput{
			RequestId:     rr.RequestID,
			Fingerprint:   rr.Fingerprint,
			ReservationId: rr.ReservationID,
			GrantFpSuffix: sfx,
		}
	}

	out, fErr := faristate.TryValidateAndRecomputeState(
		st.Schema, invValid, invErr, st.NextSeq, st.TotalSpent,
		ownerEntries, machineInputs, resInputs, reqInputs, st.RequestOrder,
	)
	if fErr != nil {
		return fmt.Errorf("%w: %v", ErrCorruptState, fErr)
	}
	if !out.Ok {
		return fmt.Errorf("%w: %s", ErrCorruptState, out.Message)
	}

	fresh.nextSeq = st.NextSeq
	fresh.totalSpent = out.TotalSpent
	for _, oe := range out.OwnerSpent {
		fresh.ownerSpent[oe.Owner] = oe.Spent
	}
	for i := range clones {
		r := clones[i]
		fresh.byID[r.ID] = &r
		if r.Status == StatusActive {
			m := fresh.machines[r.MachineID]
			m.cpuUsed += r.CPUMilli
			m.memUsed += r.MemoryMiB
			for _, ag := range r.Accelerators {
				as := m.accels[ag.Model]
				as.used += ag.Count
				m.accelUsedUnits += ag.Count
				if len(ag.DeviceIDs) > 0 {
					if as.usedDevices == nil {
						as.usedDevices = make(map[int64]struct{}, len(ag.DeviceIDs))
					}
					for _, devID := range ag.DeviceIDs {
						as.usedDevices[devID] = struct{}{}
					}
				}
			}
			m.activeCount++
			fresh.active[r.ID] = &r
		}
	}
	for _, rr := range st.Requests {
		fresh.byRequestID[rr.RequestID] = requestRecord{
			fingerprint:   rr.Fingerprint,
			reservationID: rr.ReservationID,
		}
	}
	fresh.requestOrder = out.RequestOrder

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
