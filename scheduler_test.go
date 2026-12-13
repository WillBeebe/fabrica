package fabrica

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func baseInventory() Inventory {
	return Inventory{
		DefaultPacking: PackingBestFit,
		TotalBudget:    10_000,
		OwnerBudgets: map[string]int64{
			"alice": 2_000,
			"bob":   2_000,
		},
		Machines: []Machine{
			{
				ID:        "node-a",
				Labels:    map[string]string{"zone": "lab", "arch": "amd64", "tier": "cpu"},
				CPUMilli:  4000,
				MemoryMiB: 8192,
				Cost: CostModel{
					BasePerSec:      1,
					CPUCorePerSec:   2,
					MemoryGiBPerSec: 1,
				},
			},
			{
				ID:        "node-b",
				Labels:    map[string]string{"zone": "lab", "arch": "amd64", "tier": "gpu"},
				CPUMilli:  8000,
				MemoryMiB: 32768,
				Accelerators: []Accelerator{
					{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576},
					{Model: "nvidia-a100", Count: 1, VRAMMiB: 81920},
				},
				Cost: CostModel{
					BasePerSec:      2,
					CPUCorePerSec:   2,
					MemoryGiBPerSec: 1,
					AccelPerUnitPerSec: map[string]int64{
						"nvidia-l4":   10,
						"nvidia-a100": 30,
					},
				},
			},
			{
				ID:        "node-c",
				Labels:    map[string]string{"zone": "edge", "arch": "arm64", "tier": "cpu"},
				CPUMilli:  8000,
				MemoryMiB: 16384,
				Cost: CostModel{
					BasePerSec:      0,
					CPUCorePerSec:   1,
					MemoryGiBPerSec: 0,
				},
			},
		},
	}
}

func TestValidateInventory_NegativeCases(t *testing.T) {
	tests := []struct {
		name    string
		inv     Inventory
		wantErr error
	}{
		{
			name:    "empty machines",
			inv:     Inventory{},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "duplicate machine id",
			inv: Inventory{
				Machines: []Machine{
					{ID: "m1", CPUMilli: 1000},
					{ID: "m1", CPUMilli: 2000},
				},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "negative cpu",
			inv: Inventory{
				Machines: []Machine{{ID: "m1", CPUMilli: -100, MemoryMiB: 1024}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "zero total capacity",
			inv: Inventory{
				Machines: []Machine{{ID: "m1"}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "duplicate accelerator model on same machine",
			inv: Inventory{
				Machines: []Machine{{
					ID:       "m1",
					CPUMilli: 1000,
					Accelerators: []Accelerator{
						{Model: "gpu-x", Count: 1},
						{Model: "gpu-x", Count: 2},
					},
				}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "negative owner budget",
			inv: Inventory{
				OwnerBudgets: map[string]int64{"alice": -1},
				Machines:     []Machine{{ID: "m1", CPUMilli: 1000}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "padded owner budget key",
			inv: Inventory{
				OwnerBudgets: map[string]int64{"alice ": 1},
				Machines:     []Machine{{ID: "m1", CPUMilli: 1000}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "leading-space owner budget key",
			inv: Inventory{
				OwnerBudgets: map[string]int64{" alice": 1},
				Machines:     []Machine{{ID: "m1", CPUMilli: 1000}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "padded accelerator cost key",
			inv: Inventory{
				Machines: []Machine{{
					ID:       "m1",
					CPUMilli: 1000,
					Cost: CostModel{
						AccelPerUnitPerSec: map[string]int64{"nvidia-l4 ": 10},
					},
				}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "invalid default packing",
			inv: Inventory{
				DefaultPacking: PackingPolicy("random"),
				Machines:       []Machine{{ID: "m1", CPUMilli: 1000}},
			},
			wantErr: ErrInvalidInventory,
		},
		{
			name: "cluster cpu overflow",
			inv: Inventory{
				Machines: []Machine{
					{ID: "m1", CPUMilli: math.MaxInt64},
					{ID: "m2", CPUMilli: 1},
				},
			},
			wantErr: ErrOverflow,
		},
		{
			name: "cluster memory overflow",
			inv: Inventory{
				Machines: []Machine{
					{ID: "m1", MemoryMiB: math.MaxInt64},
					{ID: "m2", MemoryMiB: 1024},
				},
			},
			wantErr: ErrOverflow,
		},
		{
			name: "cluster accelerator overflow",
			inv: Inventory{
				Machines: []Machine{
					{ID: "m1", Accelerators: []Accelerator{{Model: "g", Count: math.MaxInt64}}},
					{ID: "m2", Accelerators: []Accelerator{{Model: "g", Count: 1}}},
				},
			},
			wantErr: ErrOverflow,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateInventory(tc.inv)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("ValidateInventory() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestRequestValidationAndOverflow(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC))
	inv := Inventory{
		Machines: []Machine{
			{
				ID:        "big-cost",
				CPUMilli:  math.MaxInt64,
				MemoryMiB: math.MaxInt64,
				Cost: CostModel{
					BasePerSec:    math.MaxInt64 / 2,
					CPUCorePerSec: math.MaxInt64 / 2,
				},
			},
		},
	}
	sched, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	tests := []struct {
		name    string
		req     ReserveRequest
		wantErr error
	}{
		{
			name:    "empty request_id",
			req:     ReserveRequest{Owner: "a", CPUMilli: 1000, DurationSeconds: 10},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "empty owner",
			req:     ReserveRequest{RequestID: "r1", CPUMilli: 1000, DurationSeconds: 10},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "zero resources",
			req:     ReserveRequest{RequestID: "r2", Owner: "a", DurationSeconds: 10},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "negative cpu",
			req:     ReserveRequest{RequestID: "r3", Owner: "a", CPUMilli: -1, DurationSeconds: 10},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "zero ttl",
			req:     ReserveRequest{RequestID: "r4", Owner: "a", CPUMilli: 1000},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "conflicting ttl and duration_seconds",
			req:     ReserveRequest{RequestID: "r5", Owner: "a", CPUMilli: 1000, TTL: 10 * time.Second, DurationSeconds: 20},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "duration_seconds overflow",
			req:     ReserveRequest{RequestID: "r6", Owner: "a", CPUMilli: 1000, DurationSeconds: math.MaxInt64},
			wantErr: ErrOverflow,
		},
		{
			name: "accelerator count sum overflow",
			req: ReserveRequest{
				RequestID:       "r7",
				Owner:           "a",
				DurationSeconds: 10,
				Accelerators: []AcceleratorRequirement{
					{Model: "g1", Count: math.MaxInt64},
					{Model: "g2", Count: 1},
				},
			},
			wantErr: ErrOverflow,
		},
		{
			name:    "cost multiplication overflow",
			req:     ReserveRequest{RequestID: "r8", Owner: "a", CPUMilli: 4000, DurationSeconds: 10},
			wantErr: ErrOverflow,
		},
		{
			name:    "ttl beyond max horizon overflow",
			req:     ReserveRequest{RequestID: "r9", Owner: "a", CPUMilli: 1000, TTL: 200 * 365 * 24 * time.Hour},
			wantErr: ErrOverflow,
		},
		{
			name:    "padded allowed_machines id",
			req:     ReserveRequest{RequestID: "r10", Owner: "a", CPUMilli: 1000, DurationSeconds: 10, AllowedMachines: []string{"big-cost "}},
			wantErr: ErrInvalidRequest,
		},
		{
			name:    "padded excluded_machines id",
			req:     ReserveRequest{RequestID: "r11", Owner: "a", CPUMilli: 1000, DurationSeconds: 10, ExcludedMachines: []string{" big-cost"}},
			wantErr: ErrInvalidRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sched.Reserve(tc.req)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Reserve() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestConstraintsAndDeterministicPacking(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sched, err := NewScheduler(baseInventory(), WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	// BestFit CPU-only job should prefer node-a (tighter CPU-only host) over node-b (has idle GPUs) and node-c (larger).
	res1, err := sched.Reserve(ReserveRequest{
		RequestID:       "cpu-best-fit",
		Owner:           "alice",
		CPUMilli:        2000,
		MemoryMiB:       4096,
		DurationSeconds: 10,
		Packing:         PackingBestFit,
	})
	if err != nil {
		t.Fatalf("best_fit reserve: %v", err)
	}
	if res1.MachineID != "node-a" {
		t.Fatalf("best_fit chose %q, want node-a", res1.MachineID)
	}

	// LowestCost CPU-only job should choose node-c (BasePerSec=0, CPUCorePerSec=1).
	res2, err := sched.Reserve(ReserveRequest{
		RequestID:       "cpu-lowest-cost",
		Owner:           "alice",
		CPUMilli:        2000,
		MemoryMiB:       4096,
		DurationSeconds: 10,
		Packing:         PackingLowestCost,
	})
	if err != nil {
		t.Fatalf("lowest_cost reserve: %v", err)
	}
	if res2.MachineID != "node-c" {
		t.Fatalf("lowest_cost chose %q, want node-c", res2.MachineID)
	}
	if res2.Cost != 20 { // 2 cores * 1 credit/sec * 10s
		t.Fatalf("lowest_cost cost = %d, want 20", res2.Cost)
	}

	// Wildcard MinVRAMMiB should pick tightest sufficient accelerator (nvidia-l4 24GiB over nvidia-a100 80GiB).
	res3, err := sched.Reserve(ReserveRequest{
		RequestID:       "gpu-wildcard",
		Owner:           "bob",
		CPUMilli:        2000,
		MemoryMiB:       8192,
		DurationSeconds: 10,
		Accelerators:    []AcceleratorRequirement{{Count: 1, MinVRAMMiB: 16384}},
	})
	if err != nil {
		t.Fatalf("wildcard gpu reserve: %v", err)
	}
	if res3.MachineID != "node-b" || len(res3.Accelerators) != 1 || res3.Accelerators[0].Model != "nvidia-l4" {
		t.Fatalf("wildcard gpu got machine=%q grants=%+v, want node-b nvidia-l4", res3.MachineID, res3.Accelerators)
	}

	// Forbidden label prevents placement on matching hosts.
	_, err = sched.Reserve(ReserveRequest{
		RequestID:       "forbid-all",
		Owner:           "bob",
		CPUMilli:        1000,
		DurationSeconds: 10,
		RequiredLabels:  map[string]string{"tier": "gpu"},
		ForbiddenLabels: map[string]string{"zone": "lab"},
	})
	if !errors.Is(err, ErrNoMatchingMachine) {
		t.Fatalf("forbidden label error = %v, want ErrNoMatchingMachine", err)
	}

	// LeastAllocated spreads onto the machine with highest remaining headroom.
	res4, err := sched.Plan(ReserveRequest{
		RequestID:        "spread-check",
		Owner:            "bob",
		CPUMilli:         1000,
		MemoryMiB:        1024,
		DurationSeconds:  10,
		ExcludedMachines: []string{"node-b"},
		Packing:          PackingLeastAllocated,
	})
	if err != nil {
		t.Fatalf("least_allocated plan: %v", err)
	}
	if res4.MachineID != "node-c" {
		t.Fatalf("least_allocated chose %q, want node-c", res4.MachineID)
	}
}

func TestWildcardAcceleratorFeasibleAlternatives(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	inv := Inventory{
		Machines: []Machine{
			{
				ID:        "host-1",
				CPUMilli:  8000,
				MemoryMiB: 32768,
				Accelerators: []Accelerator{
					{Model: "A", Count: 2, VRAMMiB: 16000},
					{Model: "B", Count: 1, VRAMMiB: 32000},
				},
				Cost: CostModel{
					AccelPerUnitPerSec: map[string]int64{
						"A": 10,
						"B": 1,
					},
				},
			},
		},
	}

	sched, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	// LowestCost for 1 wildcard, 1s, max_budget=2 must choose B (cost 1) instead of A (cost 10).
	planLow, err := sched.Plan(ReserveRequest{
		RequestID:       "low-cost-wildcard",
		Owner:           "alice",
		DurationSeconds: 1,
		MaxBudget:       2,
		Packing:         PackingLowestCost,
		Accelerators:    []AcceleratorRequirement{{Count: 1}},
	})
	if err != nil {
		t.Fatalf("lowest_cost wildcard with max_budget=2 failed: %v", err)
	}
	if len(planLow.Accelerators) != 1 || planLow.Accelerators[0].Model != "B" || planLow.Cost != 1 {
		t.Fatalf("lowest_cost wildcard got grants=%+v cost=%d, want B cost=1", planLow.Accelerators, planLow.Cost)
	}

	// Even without max_budget, PackingLowestCost ranks feasible grants by cost (B beats A).
	planLowNoCap, err := sched.Plan(ReserveRequest{
		RequestID:       "low-cost-nocap",
		Owner:           "alice",
		DurationSeconds: 1,
		Packing:         PackingLowestCost,
		Accelerators:    []AcceleratorRequirement{{Count: 1}},
	})
	if err != nil {
		t.Fatalf("lowest_cost wildcard without cap failed: %v", err)
	}
	if len(planLowNoCap.Accelerators) != 1 || planLowNoCap.Accelerators[0].Model != "B" || planLowNoCap.Cost != 1 {
		t.Fatalf("lowest_cost nocap got grants=%+v cost=%d, want B cost=1", planLowNoCap.Accelerators, planLowNoCap.Cost)
	}

	// Under PackingBestFit with max_budget=2, A exceeds budget so B must still be selected instead of denying.
	planBestBudget, err := sched.Plan(ReserveRequest{
		RequestID:       "best-fit-budget-fallback",
		Owner:           "alice",
		DurationSeconds: 1,
		MaxBudget:       2,
		Packing:         PackingBestFit,
		Accelerators:    []AcceleratorRequirement{{Count: 1}},
	})
	if err != nil {
		t.Fatalf("best_fit wildcard with max_budget=2 failed: %v", err)
	}
	if len(planBestBudget.Accelerators) != 1 || planBestBudget.Accelerators[0].Model != "B" || planBestBudget.Cost != 1 {
		t.Fatalf("best_fit budget fallback got grants=%+v cost=%d, want B cost=1", planBestBudget.Accelerators, planBestBudget.Cost)
	}

	// Under PackingBestFit with sufficient budget, tightest VRAM A (16000) is still preferred over B (32000).
	planBestUnbounded, err := sched.Plan(ReserveRequest{
		RequestID:       "best-fit-tight-vram",
		Owner:           "alice",
		DurationSeconds: 1,
		Packing:         PackingBestFit,
		Accelerators:    []AcceleratorRequirement{{Count: 1}},
	})
	if err != nil {
		t.Fatalf("best_fit unbounded failed: %v", err)
	}
	if len(planBestUnbounded.Accelerators) != 1 || planBestUnbounded.Accelerators[0].Model != "A" {
		t.Fatalf("best_fit unbounded got grants=%+v, want A", planBestUnbounded.Accelerators)
	}

	// Multi-wildcard feasibility: [(1, 16000), (2, 8000)] must succeed via B (1) + A (2).
	resCombo, err := sched.Reserve(ReserveRequest{
		RequestID:       "multi-wildcard-combo",
		Owner:           "alice",
		DurationSeconds: 1,
		Accelerators: []AcceleratorRequirement{
			{Count: 1, MinVRAMMiB: 16000},
			{Count: 2, MinVRAMMiB: 8000},
		},
	})
	if err != nil {
		t.Fatalf("multi-wildcard [(1,16000),(2,8000)] failed: %v", err)
	}
	if len(resCombo.Accelerators) != 2 ||
		resCombo.Accelerators[0].Model != "A" || resCombo.Accelerators[0].Count != 2 ||
		resCombo.Accelerators[1].Model != "B" || resCombo.Accelerators[1].Count != 1 {
		t.Fatalf("multi-wildcard grants = %+v, want A:2 and B:1", resCombo.Accelerators)
	}
	if resCombo.Cost != 21 {
		t.Fatalf("multi-wildcard cost = %d, want 21", resCombo.Cost)
	}

	// Deeper backtracking across 3 pools where greedy VRAM order fails:
	// P1 (2x16G), P2 (2x32G), P3 (1x64G) with [(1,16000), (2,32000), (2,8000)] -> P3:1, P2:2, P1:2.
	inv3 := Inventory{
		Machines: []Machine{{
			ID: "host-3",
			Accelerators: []Accelerator{
				{Model: "P1", Count: 2, VRAMMiB: 16000},
				{Model: "P2", Count: 2, VRAMMiB: 32000},
				{Model: "P3", Count: 1, VRAMMiB: 64000},
			},
		}},
	}
	sched3, err := NewScheduler(inv3, WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler(inv3): %v", err)
	}
	res3, err := sched3.Reserve(ReserveRequest{
		RequestID:       "deep-backtrack",
		Owner:           "alice",
		DurationSeconds: 5,
		Accelerators: []AcceleratorRequirement{
			{Count: 1, MinVRAMMiB: 16000},
			{Count: 2, MinVRAMMiB: 32000},
			{Count: 2, MinVRAMMiB: 8000},
		},
	})
	if err != nil {
		t.Fatalf("deep backtracking failed: %v", err)
	}
	if len(res3.Accelerators) != 3 ||
		res3.Accelerators[0].Model != "P1" || res3.Accelerators[0].Count != 2 ||
		res3.Accelerators[1].Model != "P2" || res3.Accelerators[1].Count != 2 ||
		res3.Accelerators[2].Model != "P3" || res3.Accelerators[2].Count != 1 {
		t.Fatalf("deep backtracking grants = %+v, want P1:2 P2:2 P3:1", res3.Accelerators)
	}
}

func TestIdempotentRetryAndConflictOnReuse(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sched, err := NewScheduler(baseInventory(), WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	req := ReserveRequest{
		RequestID:       "idem-1",
		Owner:           "alice",
		CPUMilli:        4000,
		MemoryMiB:       8192,
		DurationSeconds: 30,
		RequiredLabels:  map[string]string{"tier": "cpu", "zone": "lab"},
	}

	first, err := sched.Reserve(req)
	if err != nil {
		t.Fatalf("first Reserve: %v", err)
	}
	if first.Replayed {
		t.Fatalf("first reservation unexpectedly marked Replayed")
	}

	// Retry with equivalent TTL field instead of DurationSeconds and explicit default packing.
	retryReq := req
	retryReq.DurationSeconds = 0
	retryReq.TTL = 30 * time.Second
	retryReq.Packing = PackingBestFit

	replay, err := sched.Reserve(retryReq)
	if err != nil {
		t.Fatalf("idempotent retry failed: %v", err)
	}
	if !replay.Replayed {
		t.Fatalf("expected Replayed=true on idempotent retry")
	}
	if replay.ID != first.ID || replay.MachineID != first.MachineID || replay.Cost != first.Cost {
		t.Fatalf("replay mismatch: got %+v, want %+v", replay, first)
	}

	// Verify capacity and budget were NOT double-counted.
	snap := sched.Snapshot()
	if snap.UsedCPUMilli != 4000 || snap.TotalSpent != first.Cost || snap.ActiveReservations != 1 {
		t.Fatalf("double allocation detected after replay: %+v", snap)
	}

	// Reusing RequestID with different CPU -> ErrRequestConflict.
	conflictReq := req
	conflictReq.CPUMilli = 2000
	if _, err := sched.Reserve(conflictReq); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("conflict error = %v, want ErrRequestConflict", err)
	}

	// Expire reservation, then verify conflict STILL triggers and identical retry returns expired record without reallocating.
	clock.Advance(30 * time.Second)
	if _, err := sched.Reserve(conflictReq); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("post-expiry conflict error = %v, want ErrRequestConflict", err)
	}
	expiredReplay, err := sched.Reserve(req)
	if err != nil {
		t.Fatalf("post-expiry idempotent retry error = %v", err)
	}
	if !expiredReplay.Replayed || expiredReplay.Status != StatusExpired {
		t.Fatalf("post-expiry replay = %+v, want Replayed=true Status=expired", expiredReplay)
	}
	snapAfter := sched.Snapshot()
	if snapAfter.UsedCPUMilli != 0 || snapAfter.ActiveReservations != 0 {
		t.Fatalf("expired retry should not reallocate capacity: %+v", snapAfter)
	}
}

func TestExpiryReleaseRefundAndCapacityReuse(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sched, err := NewScheduler(baseInventory(), WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	// Job A takes entire node-a for 60s.
	resA, err := sched.Reserve(ReserveRequest{
		RequestID:       "job-a",
		Owner:           "alice",
		CPUMilli:        4000,
		MemoryMiB:       8192,
		DurationSeconds: 60,
		AllowedMachines: []string{"node-a"},
	})
	if err != nil {
		t.Fatalf("job-a reserve: %v", err)
	}

	// Competing Job B on node-a fails at t=59.999s (1ms before expiry).
	clock.Advance(60*time.Second - time.Millisecond)
	_, err = sched.Reserve(ReserveRequest{
		RequestID:       "job-b",
		Owner:           "bob",
		CPUMilli:        4000,
		MemoryMiB:       8192,
		DurationSeconds: 20,
		AllowedMachines: []string{"node-a"},
	})
	if !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("job-b before expiry error = %v, want ErrInsufficientCapacity", err)
	}

	// Advance the final 1ms -> exact expiry boundary: Job A expires, Job B succeeds with SAME request_id!
	clock.Advance(time.Millisecond)
	resB, err := sched.Reserve(ReserveRequest{
		RequestID:       "job-b",
		Owner:           "bob",
		CPUMilli:        4000,
		MemoryMiB:       8192,
		DurationSeconds: 20,
		AllowedMachines: []string{"node-a"},
	})
	if err != nil {
		t.Fatalf("job-b after expiry reserve failed: %v", err)
	}
	if resB.MachineID != "node-a" {
		t.Fatalf("job-b machine = %q, want node-a", resB.MachineID)
	}

	// Releasing already-expired Job A must return ErrAlreadyExpired.
	if _, err := sched.Release(resA.ID); !errors.Is(err, ErrAlreadyExpired) {
		t.Fatalf("release expired error = %v, want ErrAlreadyExpired", err)
	}

	// Release Job B halfway (after 5s of 20s) -> pro-rata refund of 15s.
	clock.Advance(5 * time.Second)
	releasedB, err := sched.Release(resB.ID)
	if err != nil {
		t.Fatalf("release job-b: %v", err)
	}
	if releasedB.Status != StatusReleased {
		t.Fatalf("status = %q, want released", releasedB.Status)
	}
	if releasedB.FinalCost != resB.Cost/4 || releasedB.Refunded != resB.Cost-releasedB.FinalCost {
		t.Fatalf("refund math mismatch: cost=%d final=%d refunded=%d", resB.Cost, releasedB.FinalCost, releasedB.Refunded)
	}

	// Second release returns ErrAlreadyReleased.
	if _, err := sched.Release(resB.ID); !errors.Is(err, ErrAlreadyReleased) {
		t.Fatalf("second release error = %v, want ErrAlreadyReleased", err)
	}

	// Unknown release returns ErrNotFound.
	if _, err := sched.Release("res-999999"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown release error = %v, want ErrNotFound", err)
	}
}

func TestBudgetLimitsEnforcement(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	inv := Inventory{
		TotalBudget: 250,
		OwnerBudgets: map[string]int64{
			"tight": 150,
		},
		Machines: []Machine{
			{
				ID:        "m1",
				CPUMilli:  8000,
				MemoryMiB: 16384,
				Cost: CostModel{
					BasePerSec:    10,
					CPUCorePerSec: 0,
				},
			},
		},
	}
	sched, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	// Per-request MaxBudget rejected.
	_, err = sched.Reserve(ReserveRequest{
		RequestID:       "over-req-budget",
		Owner:           "tight",
		CPUMilli:        1000,
		DurationSeconds: 10, // cost = 100
		MaxBudget:       99,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("max_budget error = %v, want ErrBudgetExceeded", err)
	}

	// First reservation succeeds (cost 100 <= owner budget 150).
	if _, err := sched.Reserve(ReserveRequest{
		RequestID:       "ok-1",
		Owner:           "tight",
		CPUMilli:        1000,
		DurationSeconds: 10,
	}); err != nil {
		t.Fatalf("ok-1: %v", err)
	}

	// Second reservation for same owner exceeds owner budget (100 + 60 > 150).
	_, err = sched.Reserve(ReserveRequest{
		RequestID:       "over-owner-budget",
		Owner:           "tight",
		CPUMilli:        1000,
		DurationSeconds: 6,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("owner budget error = %v, want ErrBudgetExceeded", err)
	}

	// Different owner exceeds TotalBudget (100 + 200 > 250).
	_, err = sched.Reserve(ReserveRequest{
		RequestID:       "over-total-budget",
		Owner:           "other",
		CPUMilli:        1000,
		DurationSeconds: 20,
	})
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("total budget error = %v, want ErrBudgetExceeded", err)
	}
}

func TestConcurrentNoOvercommit_Race(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	inv := Inventory{
		TotalBudget: 100_000,
		Machines: []Machine{
			{
				ID:        "tight-gpu",
				CPUMilli:  4000,
				MemoryMiB: 8192,
				Accelerators: []Accelerator{
					{Model: "nvidia-l4", Count: 4, VRAMMiB: 24576},
				},
				Cost: CostModel{
					BasePerSec:         1,
					CPUCorePerSec:      1,
					AccelPerUnitPerSec: map[string]int64{"nvidia-l4": 5},
				},
			},
		},
	}
	sched, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	const workers = 64
	var (
		wg        sync.WaitGroup
		succeeded atomic.Int64
		denied    atomic.Int64
		startCh   = make(chan struct{})
	)

	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			_, rerr := sched.Reserve(ReserveRequest{
				RequestID:       fmt.Sprintf("race-req-%02d", idx),
				Owner:           fmt.Sprintf("worker-%02d", idx%8),
				CPUMilli:        1000,
				MemoryMiB:       2048,
				DurationSeconds: 30,
				Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
			})
			switch {
			case rerr == nil:
				succeeded.Add(1)
			case errors.Is(rerr, ErrInsufficientCapacity):
				denied.Add(1)
			default:
				t.Errorf("unexpected error for worker %d: %v", idx, rerr)
			}
		}(i)
	}

	close(startCh)
	wg.Wait()

	if succeeded.Load() != 4 || denied.Load() != workers-4 {
		t.Fatalf("got succeeded=%d denied=%d, want 4 and %d", succeeded.Load(), denied.Load(), workers-4)
	}

	snap := sched.Snapshot()
	if snap.UsedCPUMilli != 4000 || snap.UsedMemoryMiB != 8192 || snap.UsedAccelerators != 4 || snap.ActiveReservations != 4 {
		t.Fatalf("unexpected snapshot after concurrent contention: %+v", snap)
	}
}

func TestConcurrentIdempotencyAndConflict_Race(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sched, err := NewScheduler(baseInventory(), WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	// 1. 32 goroutines racing with IDENTICAL RequestID and payload.
	const n = 32
	results := make([]Reservation, n)
	errs := make([]error, n)
	startCh := make(chan struct{})
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startCh
			results[idx], errs[idx] = sched.Reserve(ReserveRequest{
				RequestID:       "shared-idem",
				Owner:           "alice",
				CPUMilli:        2000,
				MemoryMiB:       4096,
				DurationSeconds: 20,
				AllowedMachines: []string{"node-a"},
			})
		}(i)
	}
	close(startCh)
	wg.Wait()

	var nonReplayed int
	wantID := results[0].ID
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d failed: %v", i, errs[i])
		}
		if results[i].ID != wantID {
			t.Fatalf("goroutine %d got ID %q, want %q", i, results[i].ID, wantID)
		}
		if !results[i].Replayed {
			nonReplayed++
		}
	}
	if nonReplayed != 1 {
		t.Fatalf("nonReplayed count = %d, want 1", nonReplayed)
	}

	// 2. 16 goroutines racing with the SAME RequestID but DIFFERENT CPU values.
	var conflictWins, conflictErrs atomic.Int64
	start2 := make(chan struct{})
	for i := range 16 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start2
			_, rerr := sched.Reserve(ReserveRequest{
				RequestID:       "conflict-race",
				Owner:           "bob",
				CPUMilli:        int64(500 + idx*100),
				MemoryMiB:       1024,
				DurationSeconds: 10,
				AllowedMachines: []string{"node-c"},
			})
			switch {
			case rerr == nil:
				conflictWins.Add(1)
			case errors.Is(rerr, ErrRequestConflict):
				conflictErrs.Add(1)
			default:
				t.Errorf("unexpected error: %v", rerr)
			}
		}(i)
	}
	close(start2)
	wg.Wait()

	if conflictWins.Load() != 1 || conflictErrs.Load() != 15 {
		t.Fatalf("conflict race: wins=%d conflicts=%d, want 1 and 15", conflictWins.Load(), conflictErrs.Load())
	}
}

func TestConcurrentReserveReleaseExpire_Race(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	sched, err := NewScheduler(baseInventory(), WithClock(clock))
	if err != nil {
		t.Fatalf("NewScheduler: %v", err)
	}

	var wg sync.WaitGroup
	// Concurrent clock ticker advancing simulated time while workers reserve, release, and snapshot.
	stopTick := make(chan struct{})
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stopTick:
				return
			default:
				clock.Advance(2 * time.Second)
				sched.Expire()
				snap := sched.Snapshot()
				for _, m := range snap.Machines {
					if m.CPUMilliUsed < 0 || m.CPUMilliUsed > m.CPUMilliTotal {
						t.Errorf("CPU overcommit on %s: %d/%d", m.ID, m.CPUMilliUsed, m.CPUMilliTotal)
					}
					if m.MemoryMiBUsed < 0 || m.MemoryMiBUsed > m.MemoryMiBTotal {
						t.Errorf("Memory overcommit on %s: %d/%d", m.ID, m.MemoryMiBUsed, m.MemoryMiBTotal)
					}
					for _, a := range m.Accelerators {
						if a.Used < 0 || a.Used > a.Total {
							t.Errorf("Accel overcommit on %s/%s: %d/%d", m.ID, a.Model, a.Used, a.Total)
						}
					}
				}
				runtime.Gosched()
			}
		}
	}()

	var workerWG sync.WaitGroup
	for g := range 16 {
		workerWG.Add(1)
		go func(id int) {
			defer workerWG.Done()
			for iter := range 20 {
				res, rerr := sched.Reserve(ReserveRequest{
					RequestID:       fmt.Sprintf("churn-%d-%d", id, iter),
					Owner:           "churn-owner",
					CPUMilli:        1000,
					MemoryMiB:       2048,
					DurationSeconds: 5,
				})
				if rerr == nil && iter%2 == 0 {
					_, _ = sched.Release(res.ID)
				}
			}
		}(g)
	}

	workerWG.Wait()
	close(stopTick)
	wg.Wait()

	// Advance well past all TTLs and verify all capacity is reclaimed cleanly.
	clock.Advance(10 * time.Minute)
	final := sched.Snapshot()
	if final.UsedCPUMilli != 0 || final.UsedMemoryMiB != 0 || final.UsedAccelerators != 0 || final.ActiveReservations != 0 {
		t.Fatalf("leaked capacity after full expiry: %+v", final)
	}
}
