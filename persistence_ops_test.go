package fabrica

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func testClock() *ManualClock {
	return NewManualClock(time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC))
}

func TestExtendAndFencedLifecycle(t *testing.T) {
	clock := testClock()
	inv := Inventory{
		TotalBudget:  1000,
		OwnerBudgets: map[string]int64{"a": 500},
		Machines: []Machine{{
			ID:        "m1",
			CPUMilli:  4000,
			MemoryMiB: 8192,
			Cost:      CostModel{BasePerSec: 2, CPUCorePerSec: 1},
		}},
	}
	s, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.Reserve(ReserveRequest{
		RequestID:       "r1",
		Owner:           "a",
		CPUMilli:        2000,
		MemoryMiB:       1024,
		DurationSeconds: 10,
		MaxBudget:       100,
	})
	if err != nil {
		t.Fatal(err)
	}
	if res.FenceToken == 0 || res.Cost != 40 {
		t.Fatalf("unexpected initial reservation: %+v", res)
	}

	if _, err := s.CheckCurrent(res.ID, res.FenceToken+1); !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced, got %v", err)
	}
	if _, err := s.CheckCurrent(res.ID, res.FenceToken); err != nil {
		t.Fatalf("CheckCurrent failed: %v", err)
	}

	ext, err := s.ExtendFenced(res.ID, res.FenceToken, 10*time.Second)
	if err != nil {
		t.Fatalf("ExtendFenced failed: %v", err)
	}
	if ext.DurationSeconds != 20 || ext.Cost != 80 {
		t.Fatalf("unexpected extended reservation: %+v", ext)
	}
	if snap := s.Snapshot(); snap.TotalSpent != 80 {
		t.Fatalf("total_spent=%d want 80", snap.TotalSpent)
	}

	// Exceeding per-request max_budget fails without mutating reservation or spend.
	if _, err := s.Extend(res.ID, 10*time.Second); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected ErrBudgetExceeded, got %v", err)
	}
	if snap := s.Snapshot(); snap.TotalSpent != 80 {
		t.Fatalf("total_spent changed after rejected extend: %d", snap.TotalSpent)
	}

	// Stale fence release fails without freeing capacity.
	if _, err := s.ReleaseFenced(res.ID, res.FenceToken+99); !errors.Is(err, ErrFenced) {
		t.Fatalf("expected ErrFenced on release, got %v", err)
	}
	clock.Advance(5 * time.Second)
	rel, err := s.ReleaseFenced(res.ID, res.FenceToken)
	if err != nil {
		t.Fatalf("ReleaseFenced failed: %v", err)
	}
	if rel.FinalCost != 20 || rel.Refunded != 60 {
		t.Fatalf("unexpected release settlement: %+v", rel)
	}
	if _, err := s.ReleaseFenced(res.ID, res.FenceToken); !errors.Is(err, ErrAlreadyReleased) {
		t.Fatalf("expected ErrAlreadyReleased, got %v", err)
	}
	if _, err := s.Extend(res.ID, time.Second); !errors.Is(err, ErrAlreadyReleased) {
		t.Fatalf("expected ErrAlreadyReleased on extend, got %v", err)
	}
}

func TestReserveWithPreemption(t *testing.T) {
	clock := testClock()
	inv := Inventory{
		Machines: []Machine{{
			ID:        "m1",
			CPUMilli:  4000,
			MemoryMiB: 8192,
			Accelerators: []Accelerator{
				{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576},
			},
			Cost: CostModel{BasePerSec: 1},
		}},
	}
	s, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	low, err := s.Reserve(ReserveRequest{
		RequestID:       "low",
		Owner:           "batch",
		CPUMilli:        4000,
		DurationSeconds: 100,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
		Priority:        1,
		Preemptible:     true,
	})
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(25 * time.Second)

	// Equal priority cannot preempt.
	if _, _, err := s.ReserveWithPreemption(ReserveRequest{
		RequestID:       "same",
		Owner:           "peer",
		CPUMilli:        4000,
		DurationSeconds: 30,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
		Priority:        1,
	}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity for equal priority, got %v", err)
	}

	high, victims, err := s.ReserveWithPreemption(ReserveRequest{
		RequestID:       "high",
		Owner:           "urgent",
		CPUMilli:        4000,
		DurationSeconds: 30,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
		Priority:        10,
	})
	if err != nil {
		t.Fatalf("ReserveWithPreemption failed: %v", err)
	}
	if len(victims) != 1 || victims[0].ID != low.ID || victims[0].Status != StatusPreempted || victims[0].PreemptedBy != high.ID || victims[0].FinalCost != 25 || victims[0].Refunded != 75 {
		t.Fatalf("unexpected victims: %+v", victims)
	}
	if _, err := s.CheckCurrent(low.ID, low.FenceToken); !errors.Is(err, ErrAlreadyPreempted) {
		t.Fatalf("expected ErrAlreadyPreempted, got %v", err)
	}
	if !slices.Equal(high.Accelerators[0].DeviceIDs, []int64{0}) {
		t.Fatalf("expected device 0 reassigned, got %v", high.Accelerators[0].DeviceIDs)
	}

	// Non-preemptible high lease resists even higher priority.
	if _, _, err := s.ReserveWithPreemption(ReserveRequest{
		RequestID:       "higher",
		Owner:           "root",
		CPUMilli:        4000,
		DurationSeconds: 10,
		Priority:        100,
	}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity against non-preemptible lease, got %v", err)
	}
}

func TestReserveGroupAtomicAndReplay(t *testing.T) {
	clock := testClock()
	inv := Inventory{
		Machines: []Machine{
			{ID: "h1", CPUMilli: 4000, MemoryMiB: 4096},
			{ID: "h2", CPUMilli: 4000, MemoryMiB: 4096},
		},
	}
	s, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	// Three distinct-machine tasks cannot fit on two hosts: must roll back atomically.
	_, err = s.ReserveGroup("gang-fail", []ReserveRequest{
		{RequestID: "g1", Owner: "o", CPUMilli: 2000, DurationSeconds: 60},
		{RequestID: "g2", Owner: "o", CPUMilli: 2000, DurationSeconds: 60},
		{RequestID: "g3", Owner: "o", CPUMilli: 2000, DurationSeconds: 60},
	}, GroupOptions{DistinctMachines: true})
	if !errors.Is(err, ErrNoMatchingMachine) {
		t.Fatalf("expected ErrNoMatchingMachine, got %v", err)
	}
	if snap := s.Snapshot(); snap.ActiveReservations != 0 || snap.UsedCPUMilli != 0 {
		t.Fatalf("partial gang leaked: %+v", snap)
	}

	reqs := []ReserveRequest{
		{RequestID: "g1", Owner: "o", CPUMilli: 2000, DurationSeconds: 60},
		{RequestID: "g2", Owner: "o", CPUMilli: 2000, DurationSeconds: 60},
	}
	got, err := s.ReserveGroup("gang-ok", reqs, GroupOptions{DistinctMachines: true})
	if err != nil {
		t.Fatalf("ReserveGroup failed: %v", err)
	}
	if len(got) != 2 || got[0].MachineID == got[1].MachineID || got[0].GroupID != "gang-ok" {
		t.Fatalf("unexpected gang placement: %+v", got)
	}
	replay, err := s.ReserveGroup("gang-ok", reqs, GroupOptions{DistinctMachines: true})
	if err != nil || !replay[0].Replayed || !replay[1].Replayed {
		t.Fatalf("expected full replay, got %+v err=%v", replay, err)
	}
	if _, err := s.ReserveGroup("gang-other", reqs, GroupOptions{DistinctMachines: true}); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("expected ErrRequestConflict on mismatched group_id, got %v", err)
	}
}

func TestDynamicInventoryAndDeviceIDs(t *testing.T) {
	clock := testClock()
	inv := Inventory{
		Machines: []Machine{{
			ID:           "gpu-1",
			CPUMilli:     8000,
			MemoryMiB:    16384,
			Accelerators: []Accelerator{{Model: "l4", Count: 2, VRAMMiB: 24576}},
		}},
	}
	s, err := NewScheduler(inv, WithClock(clock), WithMaxRequestHistory(1))
	if err != nil {
		t.Fatal(err)
	}
	r1, err := s.Reserve(ReserveRequest{RequestID: "a", Owner: "o", DurationSeconds: 30, Accelerators: []AcceleratorRequirement{{Model: "l4", Count: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	r2, err := s.Reserve(ReserveRequest{RequestID: "b", Owner: "o", DurationSeconds: 30, Accelerators: []AcceleratorRequirement{{Model: "l4", Count: 1}}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(r1.Accelerators[0].DeviceIDs, []int64{0}) || !slices.Equal(r2.Accelerators[0].DeviceIDs, []int64{1}) {
		t.Fatalf("unexpected device IDs: %v %v", r1.Accelerators[0].DeviceIDs, r2.Accelerators[0].DeviceIDs)
	}

	// Cannot shrink below allocated device 1 even after releasing device 0.
	if _, err := s.Release(r1.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.UpsertMachine(Machine{
		ID:           "gpu-1",
		CPUMilli:     8000,
		MemoryMiB:    16384,
		Accelerators: []Accelerator{{Model: "l4", Count: 1, VRAMMiB: 24576}},
	}); !errors.Is(err, ErrMachineBusy) {
		t.Fatalf("expected ErrMachineBusy shrinking across allocated device 1, got %v", err)
	}

	// Adding and removing a second machine works; removing busy or last machine fails.
	if err := s.UpsertMachine(Machine{ID: "cpu-2", CPUMilli: 4000, MemoryMiB: 4096}); err != nil {
		t.Fatal(err)
	}
	if err := s.SetCordoned("cpu-2", true); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMachine("gpu-1"); !errors.Is(err, ErrMachineBusy) {
		t.Fatalf("expected ErrMachineBusy removing active machine, got %v", err)
	}
	if err := s.RemoveMachine("cpu-2"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Release(r2.ID); err != nil {
		t.Fatal(err)
	}
	if err := s.RemoveMachine("gpu-1"); !errors.Is(err, ErrInvalidInventory) {
		t.Fatalf("expected ErrInvalidInventory removing last machine, got %v", err)
	}

	// Huge accelerator counts do not allocate slice OOM for explicit device IDs.
	huge, err := NewScheduler(Inventory{Machines: []Machine{{ID: "h", Accelerators: []Accelerator{{Model: "x", Count: math.MaxInt64}}}}}, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	hr, err := huge.Reserve(ReserveRequest{RequestID: "big", Owner: "o", DurationSeconds: 10, Accelerators: []AcceleratorRequirement{{Model: "x", Count: maxExplicitDeviceIDs + 1}}})
	if err != nil || len(hr.Accelerators[0].DeviceIDs) != 0 {
		t.Fatalf("unexpected huge grant: %+v err=%v", hr, err)
	}
}

func TestStorePersistenceCrashRecoveryAndContention(t *testing.T) {
	clock := testClock()
	statePath := filepath.Join(t.TempDir(), "state.json")
	inv := Inventory{
		TotalBudget: 1000,
		Machines: []Machine{{
			ID:           "node-a",
			CPUMilli:     4000,
			MemoryMiB:    8192,
			Accelerators: []Accelerator{{Model: "nvidia-l4", Count: 1, VRAMMiB: 24576}},
			Cost:         CostModel{BasePerSec: 2},
		}},
	}
	st1, err := OpenStore(statePath, inv, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	first, err := st1.Reserve(ReserveRequest{
		RequestID:       "agr-1",
		Owner:           "peer-1",
		CPUMilli:        2000,
		DurationSeconds: 60,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st1.Reserve(ReserveRequest{
		RequestID:       "agr-2",
		Owner:           "peer-2",
		CPUMilli:        2000,
		DurationSeconds: 60,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("expected ErrInsufficientCapacity, got %v", err)
	}

	// Simulate scheduler restart with a fresh Store handle and different initial inventory (must not clobber).
	st2, err := OpenStore(statePath, Inventory{Machines: []Machine{{ID: "wrong", CPUMilli: 1}}}, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.CheckCurrent(first.ID, first.FenceToken); err != nil {
		t.Fatalf("current reservation lost across restart: %v", err)
	}
	if _, err := st2.Reserve(ReserveRequest{
		RequestID:       "agr-2",
		Owner:           "peer-2",
		CPUMilli:        2000,
		DurationSeconds: 60,
		Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	}); !errors.Is(err, ErrInsufficientCapacity) {
		t.Fatalf("expected accelerator still locked after restart, got %v", err)
	}

	// Release restores capacity once; second release is rejected without underflow.
	clock.Advance(10 * time.Second)
	if _, err := st2.ReleaseFenced(first.ID, first.FenceToken); err != nil {
		t.Fatalf("release after restart failed: %v", err)
	}
	if _, err := st2.ReleaseFenced(first.ID, first.FenceToken); !errors.Is(err, ErrAlreadyReleased) {
		t.Fatalf("expected ErrAlreadyReleased on second release, got %v", err)
	}
	snap, err := st2.Snapshot()
	if err != nil || snap.UsedAccelerators != 0 || snap.FreeAccelerators != 1 || snap.TotalSpent != 20 {
		t.Fatalf("unexpected snapshot after single release: %+v err=%v", snap, err)
	}

	// Concurrent store handles competing for one slot admit exactly one winner.
	var wins atomic.Int32
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			h, oErr := OpenExistingStore(statePath, WithClock(clock))
			if oErr != nil {
				t.Errorf("open: %v", oErr)
				return
			}
			_, rErr := h.Reserve(ReserveRequest{
				RequestID:       fmt.Sprintf("race-%d", idx),
				Owner:           fmt.Sprintf("peer-%d", idx),
				CPUMilli:        2000,
				DurationSeconds: 60,
				Accelerators:    []AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
			})
			if rErr == nil {
				wins.Add(1)
			}
		}(i)
	}
	wg.Wait()
	if wins.Load() != 1 {
		t.Fatalf("expected exactly 1 concurrent winner, got %d", wins.Load())
	}

	// Corrupt state fails closed.
	if err := os.WriteFile(statePath, []byte(`{"schema":"bad"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenExistingStore(statePath); !errors.Is(err, ErrCorruptState) {
		t.Fatalf("expected ErrCorruptState, got %v", err)
	}
}
