package fabrica

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/WillBeebe/fabrica/internal/fariarith"
	"github.com/WillBeebe/fabrica/internal/faristate"
)

// TraceAction identifies a single step in a JSON request trace.
type TraceAction string

const (
	ActionReserve  TraceAction = "reserve"
	ActionExtend   TraceAction = "extend"
	ActionRelease  TraceAction = "release"
	ActionExpire   TraceAction = "expire"
	ActionSnapshot TraceAction = "snapshot"
	ActionCordon   TraceAction = "cordon"
	ActionUncordon TraceAction = "uncordon"
)

// Trace represents a time-ordered sequence of scheduler events for deterministic
// offline replay.
type Trace struct {
	Name           string        `json:"name,omitempty"`
	Description    string        `json:"description,omitempty"`
	StartTime      *time.Time    `json:"start_time,omitempty"`
	DefaultPacking PackingPolicy `json:"default_packing,omitempty"`
	Events         []TraceEvent  `json:"events"`
}

// TraceEvent is one timestamped operation in a Trace.
type TraceEvent struct {
	AtSec         int64           `json:"at_sec"`
	Action        TraceAction     `json:"action"`
	Note          string          `json:"note,omitempty"`
	Request       *ReserveRequest `json:"request,omitempty"`
	ReservationID string          `json:"reservation_id,omitempty"`
	RequestID     string          `json:"request_id,omitempty"`
	ExtendSeconds int64           `json:"extend_seconds,omitempty"`
	MachineID     string          `json:"machine_id,omitempty"`
}

// TraceEventResult records the deterministic outcome of a single TraceEvent.
type TraceEventResult struct {
	Step        int          `json:"step"`
	AtSec       int64        `json:"at_sec"`
	At          time.Time    `json:"at"`
	Action      TraceAction  `json:"action"`
	Note        string       `json:"note,omitempty"`
	Outcome     string       `json:"outcome"`
	ErrorCode   string       `json:"error_code,omitempty"`
	Error       string       `json:"error,omitempty"`
	ExpiredIDs  []string     `json:"expired_ids,omitempty"`
	Reservation *Reservation `json:"reservation,omitempty"`
	Snapshot    *Snapshot    `json:"snapshot,omitempty"`
}

// PeakUtilization tracks maximum concurrent resource consumption observed
// across every step of a trace simulation.
type PeakUtilization struct {
	CPUMilli           int64 `json:"cpu_milli"`
	MemoryMiB          int64 `json:"memory_mib"`
	Accelerators       int64 `json:"accelerators"`
	ActiveReservations int   `json:"active_reservations"`
}

// TraceMetrics summarizes counts and invariant checks over a TraceResult.
type TraceMetrics struct {
	EventsProcessed    int             `json:"events_processed"`
	Granted            int             `json:"granted"`
	Replayed           int             `json:"replayed"`
	Denied             int             `json:"denied"`
	Conflicts          int             `json:"conflicts"`
	Released           int             `json:"released"`
	Expired            int             `json:"expired"`
	TotalSpent         int64           `json:"total_spent"`
	OvercommitDetected bool            `json:"overcommit_detected"`
	Peak               PeakUtilization `json:"peak_utilization"`
}

// TraceResult is the structured output of RunTrace.
type TraceResult struct {
	Name          string             `json:"name,omitempty"`
	Description   string             `json:"description,omitempty"`
	Packing       PackingPolicy      `json:"packing"`
	StartTime     time.Time          `json:"start_time"`
	EndTime       time.Time          `json:"end_time"`
	Metrics       TraceMetrics       `json:"metrics"`
	Events        []TraceEventResult `json:"events"`
	FinalSnapshot Snapshot           `json:"final_snapshot"`
}

// LoadInventoryJSON decodes an Inventory from r with strict unknown-field
// rejection and validates it.
func LoadInventoryJSON(r io.Reader) (Inventory, error) {
	var inv Inventory
	if err := decodeStrictJSON(r, &inv); err != nil {
		return Inventory{}, fmt.Errorf("%w: %v", ErrInvalidInventory, err)
	}
	if err := ValidateInventory(inv); err != nil {
		return Inventory{}, err
	}
	return inv, nil
}

// LoadInventoryFile reads and validates an Inventory JSON file.
func LoadInventoryFile(path string) (Inventory, error) {
	f, err := os.Open(path)
	if err != nil {
		return Inventory{}, err
	}
	defer f.Close()
	return LoadInventoryJSON(f)
}

// LoadTraceJSON decodes and validates a Trace from r.
func LoadTraceJSON(r io.Reader) (Trace, error) {
	var tr Trace
	if err := decodeStrictJSON(r, &tr); err != nil {
		return Trace{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if err := ValidateTrace(tr); err != nil {
		return Trace{}, err
	}
	return tr, nil
}

// LoadTraceFile reads and validates a Trace JSON file.
func LoadTraceFile(path string) (Trace, error) {
	f, err := os.Open(path)
	if err != nil {
		return Trace{}, err
	}
	defer f.Close()
	return LoadTraceJSON(f)
}

// LoadReserveRequestJSON decodes a single ReserveRequest from r.
func LoadReserveRequestJSON(r io.Reader) (ReserveRequest, error) {
	var req ReserveRequest
	if err := decodeStrictJSON(r, &req); err != nil {
		return ReserveRequest{}, fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	return req, nil
}

// LoadReserveRequestFile reads a single ReserveRequest JSON file.
func LoadReserveRequestFile(path string) (ReserveRequest, error) {
	f, err := os.Open(path)
	if err != nil {
		return ReserveRequest{}, err
	}
	defer f.Close()
	return LoadReserveRequestJSON(f)
}

func decodeStrictJSON(r io.Reader, dst any) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return errors.New("empty JSON input")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}

// ValidateTrace validates trace structure and monotonic timestamp ordering.
func ValidateTrace(tr Trace) error {
	inputs := make([]faristate.TraceEventInput, len(tr.Events))
	var reqErrs []error
	for i, ev := range tr.Events {
		var rErr error
		reqValid := true
		reqErrMsg := ""
		if ev.Action == ActionReserve && ev.Request != nil {
			rErr = ValidateReserveRequest(*ev.Request)
			if rErr != nil {
				reqValid = false
				reqErrMsg = rErr.Error()
			}
		}
		reqErrs = append(reqErrs, rErr)
		inputs[i] = faristate.TraceEventInput{
			AtSec:         ev.AtSec,
			Action:        string(ev.Action),
			HasRequest:    ev.Request != nil,
			RequestValid:  reqValid,
			RequestErr:    reqErrMsg,
			ReservationId: ev.ReservationID,
			RequestId:     ev.RequestID,
			ExtendSeconds: ev.ExtendSeconds,
			MachineId:     ev.MachineID,
		}
	}
	out, err := faristate.TryValidateTrace(string(tr.DefaultPacking), inputs)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	if !out.Ok {
		for _, rErr := range reqErrs {
			if rErr != nil && rErr.Error() == out.Message {
				return fmt.Errorf("invalid reserve request: %w", rErr)
			}
		}
		return mapSchedErr(out.ErrCode, out.Message, ErrInvalidRequest)
	}
	return nil
}

// RunTrace executes tr deterministically against inv using an internal
// ManualClock and returns full step-by-step results and invariant metrics.
func RunTrace(inv Inventory, tr Trace) (*TraceResult, error) {
	if err := ValidateInventory(inv); err != nil {
		return nil, err
	}
	if err := ValidateTrace(tr); err != nil {
		return nil, err
	}
	if tr.DefaultPacking != "" {
		inv.DefaultPacking = tr.DefaultPacking
	}

	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if tr.StartTime != nil {
		start = tr.StartTime.UTC()
	}

	clock := NewManualClock(start)
	sched, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		return nil, err
	}

	res := &TraceResult{
		Name:        tr.Name,
		Description: tr.Description,
		Packing:     inv.DefaultPacking.normalized(),
		StartTime:   start,
		Events:      make([]TraceEventResult, 0, len(tr.Events)),
	}

	for i, ev := range tr.Events {
		var offset time.Duration
		if ev.AtSec > 0 {
			offset, err = durationFromSeconds(ev.AtSec)
			if err != nil {
				return nil, err
			}
		}
		now := start.Add(offset)
		clock.Set(now)

		expired := sched.Expire()
		var expiredIDs []string
		if len(expired) > 0 {
			expiredIDs = make([]string, 0, len(expired))
			for _, ex := range expired {
				expiredIDs = append(expiredIDs, ex.ID)
			}
			res.Metrics.Expired += len(expired)
		}

		evRes := TraceEventResult{
			Step:       i + 1,
			AtSec:      ev.AtSec,
			At:         now,
			Action:     ev.Action,
			Note:       ev.Note,
			ExpiredIDs: expiredIDs,
		}

		switch ev.Action {
		case ActionReserve:
			granted, rerr := sched.Reserve(*ev.Request)
			if rerr != nil {
				evRes.ErrorCode = ErrorCode(rerr)
				evRes.Error = rerr.Error()
				if errors.Is(rerr, ErrRequestConflict) {
					evRes.Outcome = "conflict"
					res.Metrics.Conflicts++
				} else {
					evRes.Outcome = "denied"
					res.Metrics.Denied++
				}
			} else {
				evRes.Reservation = &granted
				if granted.Replayed {
					evRes.Outcome = "replayed"
					res.Metrics.Replayed++
				} else {
					evRes.Outcome = "granted"
					res.Metrics.Granted++
				}
			}

		case ActionExtend:
			extra, dErr := durationFromSeconds(ev.ExtendSeconds)
			var extended Reservation
			if dErr == nil {
				if ev.ReservationID != "" {
					extended, dErr = sched.Extend(ev.ReservationID, extra)
				} else {
					extended, dErr = sched.ExtendByRequestID(ev.RequestID, extra)
				}
			}
			if dErr != nil {
				evRes.Outcome = "denied"
				evRes.ErrorCode = ErrorCode(dErr)
				evRes.Error = dErr.Error()
				res.Metrics.Denied++
			} else {
				evRes.Outcome = "extended"
				evRes.Reservation = &extended
			}

		case ActionCordon, ActionUncordon:
			if cErr := sched.SetCordoned(ev.MachineID, ev.Action == ActionCordon); cErr != nil {
				evRes.Outcome = "denied"
				evRes.ErrorCode = ErrorCode(cErr)
				evRes.Error = cErr.Error()
				res.Metrics.Denied++
			} else {
				evRes.Outcome = string(ev.Action)
			}

		case ActionRelease:
			var released Reservation
			var rerr error
			switch {
			case ev.ReservationID != "" && ev.RequestID != "":
				rerr = fmt.Errorf("%w: release must specify exactly one of reservation_id or request_id", ErrInvalidRequest)
			case ev.ReservationID != "":
				released, rerr = sched.Release(ev.ReservationID)
			default:
				released, rerr = sched.ReleaseByRequestID(ev.RequestID)
			}
			if rerr != nil {
				evRes.Outcome = "denied"
				evRes.ErrorCode = ErrorCode(rerr)
				evRes.Error = rerr.Error()
				res.Metrics.Denied++
			} else {
				evRes.Outcome = "released"
				evRes.Reservation = &released
				res.Metrics.Released++
			}

		case ActionExpire:
			if len(expiredIDs) > 0 {
				evRes.Outcome = "expired"
			} else {
				evRes.Outcome = "noop"
			}

		case ActionSnapshot:
			snap := sched.Snapshot()
			evRes.Outcome = "snapshot"
			evRes.Snapshot = &snap
		}

		snap := sched.Snapshot()
		updatePeakAndInvariants(&res.Metrics, snap)
		res.Events = append(res.Events, evRes)
		res.Metrics.EventsProcessed++
		res.EndTime = now
	}

	res.FinalSnapshot = sched.Snapshot()
	res.Metrics.TotalSpent = res.FinalSnapshot.TotalSpent
	return res, nil
}

func updatePeakAndInvariants(m *TraceMetrics, snap Snapshot) {
	machs := make([]faristate.SnapshotMachineMetric, len(snap.Machines))
	for i, ms := range snap.Machines {
		accels := make([]faristate.SnapshotAccelMetric, len(ms.Accelerators))
		for j, as := range ms.Accelerators {
			accels[j] = faristate.SnapshotAccelMetric{Used: as.Used, Total: as.Total}
		}
		machs[i] = faristate.SnapshotMachineMetric{
			CpuUsed:  ms.CPUMilliUsed,
			CpuTotal: ms.CPUMilliTotal,
			MemUsed:  ms.MemoryMiBUsed,
			MemTotal: ms.MemoryMiBTotal,
			Accels:   accels,
		}
	}
	in := faristate.TraceMetricsRec{
		EventsProcessed:        int64(m.EventsProcessed),
		Granted:                int64(m.Granted),
		Replayed:               int64(m.Replayed),
		Denied:                 int64(m.Denied),
		Conflicts:              int64(m.Conflicts),
		Released:               int64(m.Released),
		Expired:                int64(m.Expired),
		TotalSpent:             m.TotalSpent,
		OvercommitDetected:     m.OvercommitDetected,
		PeakCpuMilli:           m.Peak.CPUMilli,
		PeakMemoryMib:          m.Peak.MemoryMiB,
		PeakAccelerators:       m.Peak.Accelerators,
		PeakActiveReservations: int64(m.Peak.ActiveReservations),
	}
	out := faristate.UpdatePeakAndInvariants(
		in, snap.UsedCPUMilli, snap.UsedMemoryMiB, snap.UsedAccelerators, int64(snap.ActiveReservations), machs,
	)
	m.OvercommitDetected = out.OvercommitDetected
	m.Peak.CPUMilli = out.PeakCpuMilli
	m.Peak.MemoryMiB = out.PeakMemoryMib
	m.Peak.Accelerators = out.PeakAccelerators
	m.Peak.ActiveReservations = int(out.PeakActiveReservations)
}

// ErrorCode maps a fabrica sentinel error to a stable machine-readable code.
func ErrorCode(err error) string {
	var tag string
	switch {
	case err == nil:
		tag = ""
	case errors.Is(err, ErrInvalidInventory):
		tag = "invalid_inventory"
	case errors.Is(err, ErrInvalidRequest):
		tag = "invalid_request"
	case errors.Is(err, ErrRequestConflict):
		tag = "request_conflict"
	case errors.Is(err, ErrNoMatchingMachine):
		tag = "no_matching_machine"
	case errors.Is(err, ErrInsufficientCapacity):
		tag = "insufficient_capacity"
	case errors.Is(err, ErrBudgetExceeded):
		tag = "budget_exceeded"
	case errors.Is(err, ErrOverflow):
		tag = "overflow"
	case errors.Is(err, ErrNotFound):
		tag = "not_found"
	case errors.Is(err, ErrAlreadyReleased):
		tag = "already_released"
	case errors.Is(err, ErrAlreadyExpired):
		tag = "already_expired"
	case errors.Is(err, ErrAlreadyPreempted):
		tag = "already_preempted"
	case errors.Is(err, ErrFenced):
		tag = "fenced"
	case errors.Is(err, ErrCorruptState):
		tag = "corrupt_state"
	case errors.Is(err, ErrMachineBusy):
		tag = "machine_busy"
	case errors.Is(err, ErrPersistenceUnsupported):
		tag = "persistence_unsupported"
	default:
		tag = "error"
	}
	return fariarith.ErrorCodeStr(tag)
}

// DemoScenario returns a self-contained offline Inventory and Trace that
// demonstrates two competing GPU jobs, idempotent retry, conflict rejection,
// deterministic accelerator-preserving packing, early release with refund,
// and capacity reuse immediately after expiry.
func DemoScenario() (Inventory, Trace) {
	spec := faristate.DemoScenarioSpec_2()
	start := time.Date(int(spec.StartYear), time.Month(spec.StartMonth), int(spec.StartDay), int(spec.StartHour), 0, 0, 0, time.UTC)

	budgets := make(map[string]int64, len(spec.OwnerBudgets))
	for _, ob := range spec.OwnerBudgets {
		budgets[ob.Model] = ob.Rate
	}
	machines := make([]Machine, len(spec.Machines))
	for i, ms := range spec.Machines {
		labels := make(map[string]string, len(ms.Labels))
		for _, kv := range ms.Labels {
			labels[kv.K] = kv.V
		}
		var accels []Accelerator
		if len(ms.Accelerators) > 0 {
			accels = make([]Accelerator, len(ms.Accelerators))
			for j, a := range ms.Accelerators {
				accels[j] = Accelerator{Model: a.Model, Count: a.Count, VRAMMiB: a.VramMib}
			}
		}
		var rates map[string]int64
		if len(ms.AccelRates) > 0 {
			rates = make(map[string]int64, len(ms.AccelRates))
			for _, ar := range ms.AccelRates {
				rates[ar.Model] = ar.Rate
			}
		}
		machines[i] = Machine{
			ID:           ms.Id,
			Labels:       labels,
			CPUMilli:     ms.CpuMilli,
			MemoryMiB:    ms.MemoryMib,
			Accelerators: accels,
			Cost: CostModel{
				BasePerSec:         ms.BasePerSec,
				CPUCorePerSec:      ms.CpuCorePerSec,
				MemoryGiBPerSec:    ms.MemoryGibPerSec,
				AccelPerUnitPerSec: rates,
			},
		}
	}
	events := make([]TraceEvent, len(spec.Events))
	for i, es := range spec.Events {
		ev := TraceEvent{
			AtSec:     es.AtSec,
			Action:    TraceAction(es.Action),
			Note:      es.Note,
			RequestID: es.TargetRequestId,
		}
		if es.HasRequest {
			labels := make(map[string]string, len(es.RequiredLabels))
			for _, kv := range es.RequiredLabels {
				labels[kv.K] = kv.V
			}
			var areqs []AcceleratorRequirement
			if len(es.Accelerators) > 0 {
				areqs = make([]AcceleratorRequirement, len(es.Accelerators))
				for j, ar := range es.Accelerators {
					areqs[j] = AcceleratorRequirement{Model: ar.Model, Count: ar.Count, MinVRAMMiB: ar.MinVramMib}
				}
			}
			ev.Request = &ReserveRequest{
				RequestID:       es.RequestId,
				Owner:           es.Owner,
				CPUMilli:        es.CpuMilli,
				MemoryMiB:       es.MemoryMib,
				DurationSeconds: es.DurationSeconds,
				MaxBudget:       es.MaxBudget,
				RequiredLabels:  labels,
				Accelerators:    areqs,
			}
		}
		events[i] = ev
	}
	return Inventory{
			DefaultPacking: PackingPolicy(spec.DefaultPacking),
			TotalBudget:    spec.TotalBudget,
			OwnerBudgets:   budgets,
			Machines:       machines,
		}, Trace{
			Name:        spec.TraceName,
			Description: spec.TraceDescription,
			StartTime:   &start,
			Events:      events,
		}
}
