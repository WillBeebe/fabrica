package fabrica

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"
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
	// Ensure no trailing garbage or second JSON document.
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return errors.New("unexpected trailing JSON data")
	}
	return nil
}

// ValidateTrace validates trace structure and monotonic timestamp ordering.
func ValidateTrace(tr Trace) error {
	if !tr.DefaultPacking.Valid() {
		return fmt.Errorf("%w: unsupported trace default_packing %q", ErrInvalidRequest, tr.DefaultPacking)
	}
	if len(tr.Events) == 0 {
		return fmt.Errorf("%w: trace must contain at least one event", ErrInvalidRequest)
	}
	var prevSec int64
	for i, ev := range tr.Events {
		if ev.AtSec < 0 {
			return fmt.Errorf("%w: event[%d].at_sec must be non-negative", ErrInvalidRequest, i)
		}
		if i > 0 && ev.AtSec < prevSec {
			return fmt.Errorf("%w: event[%d].at_sec (%d) precedes previous event (%d)", ErrInvalidRequest, i, ev.AtSec, prevSec)
		}
		if ev.AtSec > 0 {
			if _, err := durationFromSeconds(ev.AtSec); err != nil {
				return fmt.Errorf("%w: event[%d].at_sec overflows duration", err, i)
			}
		}
		prevSec = ev.AtSec

		switch ev.Action {
		case ActionReserve:
			if ev.Request == nil {
				return fmt.Errorf("%w: event[%d] reserve requires request object", ErrInvalidRequest, i)
			}
			if err := ValidateReserveRequest(*ev.Request); err != nil {
				return fmt.Errorf("event[%d] invalid reserve request: %w", i, err)
			}
		case ActionExtend:
			hasResID := ev.ReservationID != ""
			hasReqID := ev.RequestID != ""
			if hasResID == hasReqID {
				return fmt.Errorf("%w: event[%d] extend must specify exactly one of reservation_id or request_id", ErrInvalidRequest, i)
			}
			if _, err := durationFromSeconds(ev.ExtendSeconds); err != nil {
				return fmt.Errorf("%w: event[%d] extend_seconds must be positive", err, i)
			}
		case ActionCordon, ActionUncordon:
			if strings.TrimSpace(ev.MachineID) == "" || ev.MachineID != strings.TrimSpace(ev.MachineID) {
				return fmt.Errorf("%w: event[%d] %s requires valid machine_id", ErrInvalidRequest, i, ev.Action)
			}
		case ActionRelease:
			hasResID := ev.ReservationID != ""
			hasReqID := ev.RequestID != ""
			if !hasResID && !hasReqID {
				return fmt.Errorf("%w: event[%d] release requires reservation_id or request_id", ErrInvalidRequest, i)
			}
			if hasResID && hasReqID {
				return fmt.Errorf("%w: event[%d] release must specify exactly one of reservation_id or request_id, not both", ErrInvalidRequest, i)
			}
			if hasResID && (strings.TrimSpace(ev.ReservationID) == "" || ev.ReservationID != strings.TrimSpace(ev.ReservationID)) {
				return fmt.Errorf("%w: event[%d] release reservation_id must be non-empty without surrounding whitespace", ErrInvalidRequest, i)
			}
			if hasReqID && (strings.TrimSpace(ev.RequestID) == "" || ev.RequestID != strings.TrimSpace(ev.RequestID)) {
				return fmt.Errorf("%w: event[%d] release request_id must be non-empty without surrounding whitespace", ErrInvalidRequest, i)
			}
		case ActionExpire, ActionSnapshot:
			// No extra fields required.
		default:
			return fmt.Errorf("%w: event[%d] unsupported action %q", ErrInvalidRequest, i, ev.Action)
		}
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
	if snap.UsedCPUMilli > m.Peak.CPUMilli {
		m.Peak.CPUMilli = snap.UsedCPUMilli
	}
	if snap.UsedMemoryMiB > m.Peak.MemoryMiB {
		m.Peak.MemoryMiB = snap.UsedMemoryMiB
	}
	if snap.UsedAccelerators > m.Peak.Accelerators {
		m.Peak.Accelerators = snap.UsedAccelerators
	}
	if snap.ActiveReservations > m.Peak.ActiveReservations {
		m.Peak.ActiveReservations = snap.ActiveReservations
	}
	for _, ms := range snap.Machines {
		if ms.CPUMilliUsed < 0 || ms.CPUMilliUsed > ms.CPUMilliTotal ||
			ms.MemoryMiBUsed < 0 || ms.MemoryMiBUsed > ms.MemoryMiBTotal {
			m.OvercommitDetected = true
		}
		for _, as := range ms.Accelerators {
			if as.Used < 0 || as.Used > as.Total {
				m.OvercommitDetected = true
			}
		}
	}
}

// ErrorCode maps a fabrica sentinel error to a stable machine-readable code.
func ErrorCode(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, ErrInvalidInventory):
		return "invalid_inventory"
	case errors.Is(err, ErrInvalidRequest):
		return "invalid_request"
	case errors.Is(err, ErrRequestConflict):
		return "request_conflict"
	case errors.Is(err, ErrNoMatchingMachine):
		return "no_matching_machine"
	case errors.Is(err, ErrInsufficientCapacity):
		return "insufficient_capacity"
	case errors.Is(err, ErrBudgetExceeded):
		return "budget_exceeded"
	case errors.Is(err, ErrOverflow):
		return "overflow"
	case errors.Is(err, ErrNotFound):
		return "not_found"
	case errors.Is(err, ErrAlreadyReleased):
		return "already_released"
	case errors.Is(err, ErrAlreadyExpired):
		return "already_expired"
	case errors.Is(err, ErrAlreadyPreempted):
		return "already_preempted"
	case errors.Is(err, ErrFenced):
		return "fenced"
	case errors.Is(err, ErrCorruptState):
		return "corrupt_state"
	case errors.Is(err, ErrMachineBusy):
		return "machine_busy"
	case errors.Is(err, ErrPersistenceUnsupported):
		return "persistence_unsupported"
	default:
		return "error"
	}
}

// DemoScenario returns a self-contained offline Inventory and Trace that
// demonstrates two competing GPU jobs, idempotent retry, conflict rejection,
// deterministic accelerator-preserving packing, early release with refund,
// and capacity reuse immediately after expiry.
func DemoScenario() (Inventory, Trace) {
	start := time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

	inv := Inventory{
		DefaultPacking: PackingBestFit,
		TotalBudget:    5000,
		OwnerBudgets: map[string]int64{
			"job-alpha": 1500,
			"job-beta":  1500,
			"job-gamma": 600,
		},
		Machines: []Machine{
			{
				ID: "workstation-gpu-01",
				Labels: map[string]string{
					"zone": "local-lab",
					"arch": "amd64",
					"tier": "gpu",
				},
				CPUMilli:  8000,
				MemoryMiB: 32768,
				Accelerators: []Accelerator{
					{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576},
				},
				Cost: CostModel{
					BasePerSec:         1,
					CPUCorePerSec:      1,
					MemoryGiBPerSec:    0,
					AccelPerUnitPerSec: map[string]int64{"nvidia-l4": 10},
				},
			},
			{
				ID: "studio-unified-02",
				Labels: map[string]string{
					"zone": "local-lab",
					"arch": "arm64",
					"tier": "unified",
				},
				CPUMilli:  12000,
				MemoryMiB: 65536,
				Accelerators: []Accelerator{
					{Model: "apple-m4-max", Count: 1, VRAMMiB: 49152},
				},
				Cost: CostModel{
					BasePerSec:         1,
					CPUCorePerSec:      1,
					MemoryGiBPerSec:    0,
					AccelPerUnitPerSec: map[string]int64{"apple-m4-max": 8},
				},
			},
			{
				ID: "mini-cpu-03",
				Labels: map[string]string{
					"zone": "local-lab",
					"arch": "arm64",
					"tier": "cpu",
				},
				CPUMilli:  4000,
				MemoryMiB: 16384,
				Cost: CostModel{
					BasePerSec:      1,
					CPUCorePerSec:   1,
					MemoryGiBPerSec: 0,
				},
			},
		},
	}

	trace := Trace{
		Name:        "local-competing-jobs-demo",
		Description: "Two competing jobs contend for a single nvidia-l4 GPU; capacity is safely reused after expiry.",
		StartTime:   &start,
		Events: []TraceEvent{
			{
				AtSec:  0,
				Action: ActionReserve,
				Note:   "job-alpha claims the sole nvidia-l4 GPU for 60s",
				Request: &ReserveRequest{
					RequestID:       "req-alpha-gpu-1",
					Owner:           "job-alpha",
					CPUMilli:        4000,
					MemoryMiB:       8192,
					DurationSeconds: 60,
					MaxBudget:       1000,
					RequiredLabels:  map[string]string{"zone": "local-lab"},
					Accelerators: []AcceleratorRequirement{
						{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 16384},
					},
				},
			},
			{
				AtSec:  5,
				Action: ActionReserve,
				Note:   "job-alpha safely retries identical request_id (idempotent replay)",
				Request: &ReserveRequest{
					RequestID:       "req-alpha-gpu-1",
					Owner:           "job-alpha",
					CPUMilli:        4000,
					MemoryMiB:       8192,
					DurationSeconds: 60,
					MaxBudget:       1000,
					RequiredLabels:  map[string]string{"zone": "local-lab"},
					Accelerators: []AcceleratorRequirement{
						{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 16384},
					},
				},
			},
			{
				AtSec:  10,
				Action: ActionReserve,
				Note:   "reusing req-alpha-gpu-1 with larger CPU fails with conflict",
				Request: &ReserveRequest{
					RequestID:       "req-alpha-gpu-1",
					Owner:           "job-alpha",
					CPUMilli:        6000,
					MemoryMiB:       8192,
					DurationSeconds: 60,
					MaxBudget:       1000,
					RequiredLabels:  map[string]string{"zone": "local-lab"},
					Accelerators: []AcceleratorRequirement{
						{Model: "nvidia-l4", Count: 1, MinVRAMMiB: 16384},
					},
				},
			},
			{
				AtSec:  15,
				Action: ActionReserve,
				Note:   "competing job-beta requests nvidia-l4 while held by job-alpha; overcommit prevented",
				Request: &ReserveRequest{
					RequestID:       "req-beta-gpu-1",
					Owner:           "job-beta",
					CPUMilli:        4000,
					MemoryMiB:       16384,
					DurationSeconds: 45,
					MaxBudget:       900,
					RequiredLabels:  map[string]string{"zone": "local-lab"},
					Accelerators: []AcceleratorRequirement{
						{Model: "nvidia-l4", Count: 1},
					},
				},
			},
			{
				AtSec:  20,
				Action: ActionReserve,
				Note:   "CPU-only arm64 job-gamma packs onto mini-cpu-03 without stranding idle accelerators",
				Request: &ReserveRequest{
					RequestID:       "req-gamma-cpu-1",
					Owner:           "job-gamma",
					CPUMilli:        2000,
					MemoryMiB:       4096,
					DurationSeconds: 40,
					MaxBudget:       300,
					RequiredLabels:  map[string]string{"zone": "local-lab", "arch": "arm64"},
				},
			},
			{
				AtSec:     30,
				Action:    ActionRelease,
				Note:      "job-gamma finishes early and releases capacity with pro-rata credit refund",
				RequestID: "req-gamma-cpu-1",
			},
			{
				AtSec:  60,
				Action: ActionReserve,
				Note:   "job-alpha lease expires at t=60s; competing job-beta reuses freed nvidia-l4 capacity",
				Request: &ReserveRequest{
					RequestID:       "req-beta-gpu-1",
					Owner:           "job-beta",
					CPUMilli:        4000,
					MemoryMiB:       16384,
					DurationSeconds: 45,
					MaxBudget:       900,
					RequiredLabels:  map[string]string{"zone": "local-lab"},
					Accelerators: []AcceleratorRequirement{
						{Model: "nvidia-l4", Count: 1},
					},
				},
			},
		},
	}

	return inv, trace
}
