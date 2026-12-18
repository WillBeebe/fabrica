package fabrica

import (
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const meteredModel = "provider/model-v1"

func strictExample(t *testing.T) (Inventory, ReserveRequest) {
	t.Helper()
	inv, err := LoadInventoryFile("examples/strict-inventory.json")
	if err != nil {
		t.Fatal(err)
	}
	req, err := LoadReserveRequestFile("examples/strict-request.json")
	if err != nil {
		t.Fatal(err)
	}
	return inv, req
}

func TestStrictPlacementAndIdentity(t *testing.T) {
	inv, req := strictExample(t)
	inv.Machines = append(inv.Machines, Machine{ID: "smaller", CPUMilli: req.CPUMilli, MemoryMiB: req.MemoryMiB})
	s, err := NewScheduler(inv)
	if err != nil {
		t.Fatal(err)
	}
	// Input slices are not live policy handles.
	inv.Machines[0].Controls.Models[0].MaxTokens = 1
	plan, err := s.Plan(req)
	if err != nil || plan.MachineID != "isolated-builder" || plan.Grants.Models[0].Model != "local/model-v2" {
		t.Fatalf("plan=%+v, err=%v", plan, err)
	}
	res, err := s.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Grants.Models[0].MaxTokens = 1
	slices.Reverse(req.Grants.Models)
	slices.Reverse(req.Grants.Workspace)
	replay, err := s.Reserve(req)
	if err != nil || !replay.Replayed || replay.Grants.Models[0].MaxTokens != 30000 {
		t.Fatalf("replay=%+v, err=%v", replay, err)
	}
	req.Grants.Models[0].MaxTokens--
	if _, err = s.Reserve(req); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed cap: %v", err)
	}
	req.Grants.Models[0].MaxTokens++
	req.Grants.Workspace[0].Access = "read"
	if _, err = s.Reserve(req); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("changed scope: %v", err)
	}
	if err := s.UpsertMachine(inv.Machines[0]); !errors.Is(err, ErrMachineBusy) {
		t.Fatalf("active capability downgrade: %v", err)
	}
	req.Grants = nil
	if _, err = s.Reserve(req); !errors.Is(err, ErrRequestConflict) {
		t.Fatalf("removed contract: %v", err)
	}
	req.RequestID = "legacy"
	legacy, err := s.Reserve(req)
	if err != nil || legacy.MachineID != "smaller" {
		t.Fatalf("legacy=%+v err=%v", legacy, err)
	}
	if err := s.ReserveModelCall(legacy.ID, legacy.FenceToken, "a", meteredModel, ModelUsage{1, 1}); !errors.Is(err, ErrModelNotGranted) {
		t.Fatal(err)
	}
}

func TestGrantValidationAndControlMismatch(t *testing.T) {
	for _, bad := range []string{"/", "./a", "/work//bad", "/a/../b", "/a/./b", "/a/", "/a/*", "/a/\x00", "/a/\\b"} {
		if _, err := NormalizeGrants(&Grants{Workspace: []WorkspaceScope{{"directory", bad, "read"}}}); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("accepted %q", bad)
		}
	}
	for _, invalid := range []Grants{
		{Models: []ModelLimit{{"*", 1, 0}}},
		{Models: []ModelLimit{{"a", 0, 0}}},
		{Models: []ModelLimit{{"a", -1, 1}}},
		{Models: []ModelLimit{{"a", 1, 0}, {"a", 0, 1}}},
		{Workspace: []WorkspaceScope{{"file", "/a", "write"}}},
		{Workspace: []WorkspaceScope{{"unknown", "/a", "read"}}},
		{Workspace: []WorkspaceScope{{"directory", "/a", "read"}, {"file", "/a-b", "read"}, {"file", "/a/b", "read_write"}}},
	} {
		if _, err := NormalizeGrants(&invalid); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("accepted %+v", invalid)
		}
	}
	for name, change := range map[string]func(*Machine, *ReserveRequest){
		"missing": func(m *Machine, _ *ReserveRequest) { m.Controls = nil },
		"cpu":     func(m *Machine, _ *ReserveRequest) { m.Controls.CPU = false },
		"memory":  func(m *Machine, _ *ReserveRequest) { m.Controls.Memory = false },
		"model gate": func(m *Machine, r *ReserveRequest) {
			m.Controls.Models = nil
			m.Controls.ModelGate = false
			r.Grants.Models = nil
		},
		"isolation": func(m *Machine, r *ReserveRequest) {
			m.Controls.Workspace = nil
			m.Controls.WorkspaceIsolation = false
			r.Grants.Workspace = nil
		},
		"model":         func(_ *Machine, r *ReserveRequest) { r.Grants.Models[0].Model = "alias" },
		"token ceiling": func(_ *Machine, r *ReserveRequest) { r.Grants.Models[0].MaxTokens = 50001 },
		"spend ceiling": func(_ *Machine, r *ReserveRequest) { r.Grants.Models[0].MaxSpendMicros = 1000001 },
		"access":        func(_ *Machine, r *ReserveRequest) { r.Grants.Workspace[0].Access = "read_write" },
		"prefix":        func(_ *Machine, r *ReserveRequest) { r.Grants.Workspace[2].Path = "/workspace/results2/build" },
		"file type":     func(_ *Machine, r *ReserveRequest) { r.Grants.Workspace[1].Kind = "directory" },
	} {
		t.Run(name, func(t *testing.T) {
			inv, req := strictExample(t)
			change(&inv.Machines[0], &req)
			s, err := NewScheduler(inv)
			if err != nil {
				t.Fatal(err)
			}
			if _, _, err = s.ReserveWithPreemption(req); !errors.Is(err, ErrNoMatchingMachine) {
				t.Fatalf("got %v", err)
			}
			if _, err = s.ReserveGroup("group", []ReserveRequest{req}, GroupOptions{}); !errors.Is(err, ErrNoMatchingMachine) {
				t.Fatalf("group: %v", err)
			}
		})
	}
}

func TestModelGateConcurrentAndFenced(t *testing.T) {
	inv, req := strictExample(t)
	clock := testClock()
	s, err := NewScheduler(inv, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	res, err := s.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	gate := func(key string, usage ModelUsage) error {
		return s.ReserveModelCall(res.ID, res.FenceToken, key, meteredModel, usage)
	}
	if err = s.ReserveModelCall(res.ID, res.FenceToken+1, "call", meteredModel, ModelUsage{1, 1}); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err = s.ReserveModelCall(res.ID, res.FenceToken, "call", "model-v1", ModelUsage{1, 1}); !errors.Is(err, ErrModelNotGranted) {
		t.Fatal(err)
	}
	for _, usage := range []ModelUsage{{1, 0}, {0, 1}, {1, -1}} {
		if err = gate("missing", usage); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("gate(%v)=%v", usage, err)
		}
	}
	var wg sync.WaitGroup
	var admitted atomic.Int64
	for i := range 100 {
		wg.Go(func() {
			err := gate(fmt.Sprintf("call-%d", i%50), ModelUsage{1000, 10000})
			if err == nil {
				admitted.Add(1)
			} else if !errors.Is(err, ErrRequestConflict) && !errors.Is(err, ErrBudgetExceeded) {
				t.Errorf("gate: %v", err)
			}
		})
	}
	wg.Wait()
	if got := admitted.Load(); got != 20 {
		t.Fatalf("admitted %d calls, want 20", got)
	}
	snap, _ := s.Get(res.ID)
	for key := range snap.ModelCalls {
		if err = gate(key, ModelUsage{1000, 10000}); !errors.Is(err, ErrRequestConflict) {
			t.Fatal(err)
		}
		if err = s.SettleModelCall(res.ID, res.FenceToken, key, ModelUsage{1001, 10000}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatal(err)
		}
		if err = gate("blocked", ModelUsage{1, 1}); !errors.Is(err, ErrBudgetExceeded) {
			t.Fatal(err)
		}
		for range 2 {
			if err = s.SettleModelCall(res.ID, res.FenceToken, key, ModelUsage{500, 10000}); err != nil {
				t.Fatal(err)
			}
		}
		if err = s.SettleModelCall(res.ID, res.FenceToken, key, ModelUsage{0, 0}); !errors.Is(err, ErrRequestConflict) {
			t.Fatal(err)
		}
		break
	}
	if err = gate("cost", ModelUsage{1, 50001}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatal(err)
	}
	if err = gate("bound", ModelUsage{500, 50000}); err != nil {
		t.Fatal(err)
	}
	if err = s.ReserveModelCall(res.ID, res.FenceToken, "local", "local/model-v2", ModelUsage{30000, 0}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(5 * time.Minute)
	if err = gate("expired", ModelUsage{1, 1}); !errors.Is(err, ErrAlreadyExpired) {
		t.Fatal(err)
	}
	if err = s.SettleModelCall(res.ID, res.FenceToken, "bound", ModelUsage{1, 1}); err != nil {
		t.Fatal(err)
	}
}

func TestModelGatePersistenceAndRestore(t *testing.T) {
	inv, req := strictExample(t)
	path := filepath.Join(t.TempDir(), "state.json")
	st, err := OpenStore(path, inv)
	if errors.Is(err, ErrPersistenceUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	res, err := st.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	if err = st.ReserveModelCall(res.ID, res.FenceToken, "held", meteredModel, ModelUsage{20000, 250000}); err != nil {
		t.Fatal(err)
	}
	second, err := OpenExistingStore(path)
	if err != nil {
		t.Fatal(err)
	}
	if err = second.ReserveModelCall(res.ID, res.FenceToken, "too-many", meteredModel, ModelUsage{1, 1}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatal(err)
	}
	if err = second.SettleModelCall(res.ID, res.FenceToken, "held", ModelUsage{1, 250000}); err != nil {
		t.Fatal(err)
	}
	if err = st.ReserveModelCall(res.ID, res.FenceToken, "too-much", meteredModel, ModelUsage{1, 1}); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatal(err)
	}
	if err = st.Read(func(s *Scheduler) error {
		for _, corrupt := range []func(*State){
			func(st *State) { st.Inventory.Machines[0].Controls = nil },
			func(st *State) { st.Reservations[0].Grants.Models[0].MaxTokens++ },
			func(st *State) {
				st.Reservations[0].ModelCalls["held"] = ModelCall{Model: meteredModel, Upper: ModelUsage{1, 1}, Actual: ModelUsage{2, 1}, Settled: true}
			},
			func(st *State) {
				st.Reservations[0].ModelCalls["overflow"] = ModelCall{Model: meteredModel, Upper: ModelUsage{1, 1}}
			},
		} {
			snapshot := s.ExportState()
			corrupt(&snapshot)
			if _, err := RestoreScheduler(snapshot); !errors.Is(err, ErrCorruptState) {
				t.Errorf("restore accepted corrupt state: %v", err)
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestSpendOnlyOverflow(t *testing.T) {
	inv, req := strictExample(t)
	req.Grants.Models = []ModelLimit{{Model: meteredModel, MaxSpendMicros: math.MaxInt64}}
	inv.Machines[0].Controls.Models = slices.Clone(req.Grants.Models)
	s, err := NewScheduler(inv)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ReserveModelCall(r.ID, r.FenceToken, "a", meteredModel, ModelUsage{0, math.MaxInt64}); err != nil {
		t.Fatal(err)
	}
	if err = s.ReserveModelCall(r.ID, r.FenceToken, "b", meteredModel, ModelUsage{0, 1}); !errors.Is(err, ErrOverflow) {
		t.Fatal(err)
	}
}

func TestStrictJSONGrantPresence(t *testing.T) {
	for _, raw := range []string{
		`{"grants":null}`,
		`{"grants":{}, "Grants":{}}`,
		`{"grants":{"models":[{"model":"v1","max_tokens":2,"max_tokens":500}]}}`,
		`{"grants":{"models":[{"model":"v1","max_tokens":null,"max_spend_micros":1}]}}`,
		`{"grants":{"models":[{"model":"v1","max_tokens":3,"max_spends":1}]}}`,
	} {
		if _, err := LoadReserveRequestJSON(strings.NewReader(raw)); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("accepted malformed grants %s", raw)
		}
	}
	empty, err := LoadReserveRequestJSON(strings.NewReader(`{"grants":{}}`))
	if err != nil || empty.Grants == nil {
		t.Fatal("empty strict contract must remain present")
	}
}

func TestGrantWireAndRelease(t *testing.T) {
	inv, req := strictExample(t)
	raw, err := req.GrantsJSON()
	if err != nil {
		t.Fatal(err)
	}
	req.Grants = nil
	if absent, err := req.GrantsJSON(); err != nil || absent != nil {
		t.Fatalf("absent grants: %q, %v", absent, err)
	}
	if err = req.SetGrantsJSON(raw); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"", "null", "[]", "{} {}", `{"models": null}`, `{"models":[],"MODELS":[]}`, `{"models":[{"model":"ignored"}]}`, `{"max_tokens": 10}`} {
		if err = req.SetGrantsJSON([]byte(bad)); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("accepted %q: %v", bad, err)
		}
	}
	s, err := NewScheduler(inv)
	if err != nil {
		t.Fatal(err)
	}
	r, err := s.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	got, err := r.GrantsJSON()
	if err != nil || string(got) != string(raw) {
		t.Fatalf("grant changed: %s, %v", got, err)
	}
	bound := func(id string) error {
		return s.ReserveModelCall(r.ID, r.FenceToken, id, meteredModel, ModelUsage{20000, 250000})
	}
	if err = bound("unused"); err != nil {
		t.Fatal(err)
	}
	if err = s.SettleModelCall(r.ID, r.FenceToken+1, "unused", ModelUsage{}); !errors.Is(err, ErrFenced) {
		t.Fatal(err)
	}
	if err = bound("next"); !errors.Is(err, ErrBudgetExceeded) {
		t.Fatal(err)
	}
	if err = s.SettleModelCall(r.ID, r.FenceToken, "unused", ModelUsage{}); err != nil {
		t.Fatal(err)
	}
	if err = bound("next"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.ReleaseFenced(r.ID, r.FenceToken); err != nil {
		t.Fatal(err)
	}
	if err = s.SettleModelCall(r.ID, r.FenceToken, "next", ModelUsage{}); err != nil {
		t.Fatal(err)
	}
	if err = bound("released"); !errors.Is(err, ErrAlreadyReleased) {
		t.Fatal(err)
	}
	if err = req.SetGrantsJSON([]byte("{}")); err != nil {
		t.Fatal(err)
	}
	req.RequestID = "empty"
	empty, err := s.Reserve(req)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.ReserveModelCall(empty.ID, empty.FenceToken, "denied", meteredModel, ModelUsage{1, 1}); !errors.Is(err, ErrModelNotGranted) {
		t.Fatal(err)
	}
}

func TestExplicitEmptyWorkspaceRemainsPresent(t *testing.T) {
	inv, req := strictExample(t)
	s, err := NewScheduler(inv)
	if err != nil {
		t.Fatal(err)
	}
	for _, raw := range []string{`{}`, `{"workspace":[]}`} {
		if err = req.SetGrantsJSON([]byte(raw)); err != nil {
			t.Fatal(err)
		}
		if got, err := req.GrantsJSON(); err != nil || string(got) != raw {
			t.Fatalf("request = %q, %v", got, err)
		}
		req.RequestID = raw
		r, err := s.Reserve(req)
		if err != nil {
			t.Fatal(err)
		}
		if got, err := r.GrantsJSON(); err != nil || string(got) != raw {
			t.Fatalf("reservation = %q, %v", got, err)
		}
	}
}

func TestGrantClones(t *testing.T) {
	inv, req := strictExample(t)
	m := inv.Machines[0]
	m.Labels = map[string]string{"tier": "isolated"}
	cp := m.Clone()
	cp.Controls.Workspace[0].Access = "read_write"
	cp.Controls.Models[0].Model = "changed"
	cp.Labels["tier"] = "other"
	if m.Controls.Workspace[0].Access != "read" || m.Controls.Models[0].Model != meteredModel || m.Labels["tier"] != "isolated" {
		t.Fatal("machine clone retained a mutable alias")
	}
	req.AllowedMachines = []string{"original"}
	other := req.Clone()
	other.Grants.Workspace[0].Access = "read_write"
	other.Grants.Models[0].Model = "changed"
	other.AllowedMachines[0] = "different"
	if req.Grants.Workspace[0].Access != "read" || req.Grants.Models[0].Model != meteredModel || req.AllowedMachines[0] != "original" {
		t.Fatal("request clone retained a mutable alias")
	}
}
