package fabrica

import (
	"bytes"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestDemoScenario_CompetingJobsAndReuseAfterExpiry(t *testing.T) {
	inv, tr := DemoScenario()
	res, err := RunTrace(inv, tr)
	if err != nil {
		t.Fatalf("RunTrace(DemoScenario): %v", err)
	}

	if res.Metrics.OvercommitDetected {
		t.Fatalf("overcommit detected in demo scenario")
	}
	if res.Metrics.Granted != 3 || res.Metrics.Replayed != 1 || res.Metrics.Conflicts != 1 ||
		res.Metrics.Denied != 1 || res.Metrics.Released != 1 || res.Metrics.Expired != 1 {
		t.Fatalf("unexpected demo metrics: %+v", res.Metrics)
	}

	// Step 1: job-alpha granted on workstation-gpu-01.
	if res.Events[0].Outcome != "granted" || res.Events[0].Reservation.MachineID != "workstation-gpu-01" {
		t.Fatalf("step 1 unexpected: %+v", res.Events[0])
	}
	// Step 2: idempotent replay.
	if res.Events[1].Outcome != "replayed" || res.Events[1].Reservation.ID != res.Events[0].Reservation.ID {
		t.Fatalf("step 2 unexpected: %+v", res.Events[1])
	}
	// Step 3: conflicting reuse rejected.
	if res.Events[2].Outcome != "conflict" || res.Events[2].ErrorCode != "request_conflict" {
		t.Fatalf("step 3 unexpected: %+v", res.Events[2])
	}
	// Step 4: competing job-beta denied while GPU is held.
	if res.Events[3].Outcome != "denied" || res.Events[3].ErrorCode != "insufficient_capacity" {
		t.Fatalf("step 4 unexpected: %+v", res.Events[3])
	}
	// Step 5: CPU-only job-gamma packed onto mini-cpu-03 (preserving accelerators).
	if res.Events[4].Outcome != "granted" || res.Events[4].Reservation.MachineID != "mini-cpu-03" {
		t.Fatalf("step 5 unexpected: %+v", res.Events[4])
	}
	// Step 6: job-gamma early release with refund.
	if res.Events[5].Outcome != "released" || res.Events[5].Reservation.Refunded <= 0 {
		t.Fatalf("step 6 unexpected: %+v", res.Events[5])
	}
	// Step 7: job-alpha expired at t=60s and job-beta reused workstation-gpu-01.
	if res.Events[6].Outcome != "granted" || len(res.Events[6].ExpiredIDs) != 1 ||
		res.Events[6].Reservation.MachineID != "workstation-gpu-01" {
		t.Fatalf("step 7 unexpected: %+v", res.Events[6])
	}

	// Determinism check: second run must produce identical JSON bytes.
	res2, err := RunTrace(inv, tr)
	if err != nil {
		t.Fatalf("second RunTrace: %v", err)
	}
	b1, err := json.Marshal(res)
	if err != nil {
		t.Fatalf("marshal res1: %v", err)
	}
	b2, err := json.Marshal(res2)
	if err != nil {
		t.Fatalf("marshal res2: %v", err)
	}
	if !bytes.Equal(b1, b2) {
		t.Fatalf("RunTrace is not deterministic")
	}
}

func TestExampleJSONFiles(t *testing.T) {
	inv, err := LoadInventoryFile(filepath.Join("examples", "inventory.json"))
	if err != nil {
		t.Fatalf("LoadInventoryFile(examples/inventory.json): %v", err)
	}
	tr, err := LoadTraceFile(filepath.Join("examples", "trace.json"))
	if err != nil {
		t.Fatalf("LoadTraceFile(examples/trace.json): %v", err)
	}
	res, err := RunTrace(inv, tr)
	if err != nil {
		t.Fatalf("RunTrace(examples): %v", err)
	}
	if res.Metrics.OvercommitDetected || res.Metrics.Granted != 3 || res.Metrics.Expired != 1 {
		t.Fatalf("unexpected examples simulation metrics: %+v", res.Metrics)
	}

	req, err := LoadReserveRequestFile(filepath.Join("examples", "request.json"))
	if err != nil {
		t.Fatalf("LoadReserveRequestFile(examples/request.json): %v", err)
	}
	sched, err := NewScheduler(inv)
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}
	plan, err := sched.Plan(req)
	if err != nil {
		t.Fatalf("Plan(examples/request.json): %v", err)
	}
	if plan.MachineID != "studio-unified-02" {
		t.Fatalf("example request placed on %q, want studio-unified-02", plan.MachineID)
	}
}

func TestTraceAndJSONLoadValidation_Negative(t *testing.T) {
	// Unknown field in inventory rejected.
	if _, err := LoadInventoryJSON(strings.NewReader(`{"machines":[{"id":"m1","cpu_milli":1000,"bogus":true}]}`)); !errors.Is(err, ErrInvalidInventory) {
		t.Fatalf("unknown inventory field err = %v, want ErrInvalidInventory", err)
	}

	// Trailing JSON rejected.
	if _, err := LoadInventoryJSON(strings.NewReader(`{"machines":[{"id":"m1","cpu_milli":1000}]}{"extra":1}`)); !errors.Is(err, ErrInvalidInventory) {
		t.Fatalf("trailing JSON err = %v, want ErrInvalidInventory", err)
	}

	// Empty trace rejected.
	if _, err := LoadTraceJSON(strings.NewReader(`{"events":[]}`)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty trace err = %v, want ErrInvalidRequest", err)
	}

	// Non-monotonic timestamps rejected.
	nonMono := `{"events":[{"at_sec":10,"action":"snapshot"},{"at_sec":5,"action":"snapshot"}]}`
	if _, err := LoadTraceJSON(strings.NewReader(nonMono)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("non-monotonic trace err = %v, want ErrInvalidRequest", err)
	}

	// Unknown action rejected.
	badAction := `{"events":[{"at_sec":0,"action":"exec"}]}`
	if _, err := LoadTraceJSON(strings.NewReader(badAction)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("unknown action err = %v, want ErrInvalidRequest", err)
	}

	// Overflowing at_sec rejected.
	overflowAt := `{"events":[{"at_sec":9223372036854775807,"action":"snapshot"}]}`
	if _, err := LoadTraceJSON(strings.NewReader(overflowAt)); !errors.Is(err, ErrOverflow) {
		t.Fatalf("overflow at_sec err = %v, want ErrOverflow", err)
	}

	// Empty reserve request object rejected by ValidateTrace independently of runtime contention.
	emptyReserveReq := `{"events":[{"at_sec":0,"action":"reserve","request":{}}]}`
	if _, err := LoadTraceJSON(strings.NewReader(emptyReserveReq)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("empty reserve request err = %v, want ErrInvalidRequest", err)
	}

	// Contradictory release specifying both reservation_id and request_id rejected.
	bothIDsRelease := `{"events":[
		{"at_sec":0,"action":"reserve","request":{"request_id":"r1","owner":"alice","cpu_milli":1000,"duration_seconds":10}},
		{"at_sec":1,"action":"reserve","request":{"request_id":"r2","owner":"bob","cpu_milli":1000,"duration_seconds":10}},
		{"at_sec":2,"action":"release","reservation_id":"res-000001","request_id":"r2"}
	]}`
	if _, err := LoadTraceJSON(strings.NewReader(bothIDsRelease)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("contradictory release err = %v, want ErrInvalidRequest", err)
	}

	// Padded release identifier rejected.
	paddedRelease := `{"events":[{"at_sec":0,"action":"release","request_id":"r1 "}]}`
	if _, err := LoadTraceJSON(strings.NewReader(paddedRelease)); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("padded release err = %v, want ErrInvalidRequest", err)
	}
}
