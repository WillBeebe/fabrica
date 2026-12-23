package fabrica

import (
	"errors"
	"sync"
	"time"

	"github.com/WillBeebe/fabrica/internal/fariarith"
)

// Sentinel errors returned by Scheduler and validation operations.
var (
	ErrInvalidInventory       = errors.New("fabrica: invalid inventory")
	ErrInvalidRequest         = errors.New("fabrica: invalid reservation request")
	ErrRequestConflict        = errors.New("fabrica: request ID reused with conflicting parameters")
	ErrNoMatchingMachine      = errors.New("fabrica: no machine matches constraints")
	ErrInsufficientCapacity   = errors.New("fabrica: insufficient compute capacity")
	ErrBudgetExceeded         = errors.New("fabrica: budget exceeded")
	ErrOverflow               = errors.New("fabrica: integer or timestamp overflow")
	ErrNotFound               = errors.New("fabrica: reservation not found")
	ErrAlreadyReleased        = errors.New("fabrica: reservation already released")
	ErrAlreadyExpired         = errors.New("fabrica: reservation already expired")
	ErrAlreadyPreempted       = errors.New("fabrica: reservation already preempted")
	ErrFenced                 = errors.New("fabrica: stale reservation fence token")
	ErrCorruptState           = errors.New("fabrica: corrupt or incompatible persisted state")
	ErrMachineBusy            = errors.New("fabrica: machine has active reservations")
	ErrPersistenceUnsupported = errors.New("fabrica: file locking unsupported on this platform")
)

// PackingPolicy determines how eligible machines are ranked deterministically.
type PackingPolicy string

const (
	// PackingBestFit packs workloads onto the tightest-fitting machine first,
	// avoiding stranding idle accelerators for CPU-only workloads.
	PackingBestFit PackingPolicy = "best_fit"
	// PackingLeastAllocated spreads workloads onto the machine with the most
	// remaining proportional headroom.
	PackingLeastAllocated PackingPolicy = "least_allocated"
	// PackingLowestCost picks the eligible machine with the lowest estimated
	// reservation cost, breaking ties with best-fit.
	PackingLowestCost PackingPolicy = "lowest_cost"
)

// Valid reports whether p is a supported packing policy.
func (p PackingPolicy) Valid() bool {
	ok, err := fariarith.TryPackingValid(string(p))
	return err == nil && ok
}

// normalized returns p with empty string defaulted to PackingBestFit.
func (p PackingPolicy) normalized() PackingPolicy {
	out, err := fariarith.TryNormalizePacking(string(p))
	if err != nil {
		return PackingBestFit
	}
	return PackingPolicy(out)
}

// ReservationStatus describes the lifecycle state of a reservation.
type ReservationStatus string

const (
	StatusActive    ReservationStatus = "active"
	StatusReleased  ReservationStatus = "released"
	StatusExpired   ReservationStatus = "expired"
	StatusPreempted ReservationStatus = "preempted"
)

// Accelerator describes a homogeneous pool of discrete accelerators on a machine.
type Accelerator struct {
	Model   string `json:"model"`
	Count   int64  `json:"count"`
	VRAMMiB int64  `json:"vram_mib,omitempty"`
}

// CostModel defines exact integer credit pricing per second on a machine.
type CostModel struct {
	// BasePerSec is a flat per-second credit fee for holding a lease on this machine.
	BasePerSec int64 `json:"base_per_sec,omitempty"`
	// CPUCorePerSec is credits per 1000 millicores (1 core) per second (rounded up).
	CPUCorePerSec int64 `json:"cpu_core_per_sec,omitempty"`
	// MemoryGiBPerSec is credits per 1024 MiB (1 GiB) per second (rounded up).
	MemoryGiBPerSec int64 `json:"memory_gib_per_sec,omitempty"`
	// AccelPerUnitPerSec maps accelerator model (or "*" fallback) to credits per unit per second.
	AccelPerUnitPerSec map[string]int64 `json:"accel_per_unit_per_sec,omitempty"`
}

// Machine models a single local compute host's static inventory and cost rates.
type Machine struct {
	Controls     *Controls         `json:"controls,omitempty"`
	ID           string            `json:"id"`
	Labels       map[string]string `json:"labels,omitempty"`
	CPUMilli     int64             `json:"cpu_milli"`
	MemoryMiB    int64             `json:"memory_mib"`
	Accelerators []Accelerator     `json:"accelerators,omitempty"`
	Cost         CostModel         `json:"cost,omitempty"`
	Cordoned     bool              `json:"cordoned,omitempty"`
}

// Inventory describes the full local compute pool and optional credit budgets.
type Inventory struct {
	Machines       []Machine        `json:"machines"`
	DefaultPacking PackingPolicy    `json:"default_packing,omitempty"`
	OwnerBudgets   map[string]int64 `json:"owner_budgets,omitempty"`
	TotalBudget    int64            `json:"total_budget,omitempty"`
}

// AcceleratorRequirement requests discrete accelerator units on the chosen machine.
type AcceleratorRequirement struct {
	// Model matches an exact accelerator model when non-empty.
	// When empty, any accelerator pool on the machine meeting MinVRAMMiB qualifies.
	Model      string `json:"model,omitempty"`
	Count      int64  `json:"count"`
	MinVRAMMiB int64  `json:"min_vram_mib,omitempty"`
}

// AcceleratorGrant records concrete accelerator units assigned to a reservation.
type AcceleratorGrant struct {
	Model     string  `json:"model"`
	Count     int64   `json:"count"`
	VRAMMiB   int64   `json:"vram_mib,omitempty"`
	DeviceIDs []int64 `json:"device_ids,omitempty"`
}

// ReserveRequest specifies a time-bounded compute reservation request.
type ReserveRequest struct {
	Grants           *Grants                  `json:"grants,omitempty"`
	RequestID        string                   `json:"request_id"`
	Owner            string                   `json:"owner"`
	CPUMilli         int64                    `json:"cpu_milli,omitempty"`
	MemoryMiB        int64                    `json:"memory_mib,omitempty"`
	Accelerators     []AcceleratorRequirement `json:"accelerators,omitempty"`
	TTL              time.Duration            `json:"-"`
	DurationSeconds  int64                    `json:"duration_seconds,omitempty"`
	MaxBudget        int64                    `json:"max_budget,omitempty"`
	Packing          PackingPolicy            `json:"packing,omitempty"`
	RequiredLabels   map[string]string        `json:"required_labels,omitempty"`
	ForbiddenLabels  map[string]string        `json:"forbidden_labels,omitempty"`
	AllowedMachines  []string                 `json:"allowed_machines,omitempty"`
	ExcludedMachines []string                 `json:"excluded_machines,omitempty"`
	Priority         int64                    `json:"priority,omitempty"`
	Preemptible      bool                     `json:"preemptible,omitempty"`
}

// GroupOptions configures all-or-nothing gang reservations in ReserveGroup.
type GroupOptions struct {
	// DistinctMachines requires each member of the gang to land on a different machine.
	DistinctMachines bool `json:"distinct_machines,omitempty"`
}

// Reservation represents a granted (or previously granted) time-bounded lease.
type Reservation struct {
	ModelCalls      map[string]ModelCall `json:"model_calls,omitempty"`
	charged         map[string]ModelUsage
	Grants          *Grants            `json:"grants,omitempty"`
	ID              string             `json:"id"`
	RequestID       string             `json:"request_id"`
	FenceToken      uint64             `json:"fence_token,omitempty"`
	GroupID         string             `json:"group_id,omitempty"`
	Owner           string             `json:"owner"`
	MachineID       string             `json:"machine_id"`
	CPUMilli        int64              `json:"cpu_milli"`
	MemoryMiB       int64              `json:"memory_mib"`
	Accelerators    []AcceleratorGrant `json:"accelerators,omitempty"`
	CreatedAt       time.Time          `json:"created_at"`
	ExpiresAt       time.Time          `json:"expires_at"`
	ReleasedAt      *time.Time         `json:"released_at,omitempty"`
	PreemptedAt     *time.Time         `json:"preempted_at,omitempty"`
	PreemptedBy     string             `json:"preempted_by,omitempty"`
	DurationSeconds int64              `json:"duration_seconds"`
	MaxBudget       int64              `json:"max_budget,omitempty"`
	Priority        int64              `json:"priority,omitempty"`
	Preemptible     bool               `json:"preemptible,omitempty"`
	Cost            int64              `json:"cost"`
	FinalCost       int64              `json:"final_cost"`
	Refunded        int64              `json:"refunded,omitempty"`
	Packing         PackingPolicy      `json:"packing"`
	Status          ReservationStatus  `json:"status"`
	Replayed        bool               `json:"replayed,omitempty"`
}

// AcceleratorStatus reports total, used, and free counts for one accelerator model.
type AcceleratorStatus struct {
	Model   string `json:"model"`
	VRAMMiB int64  `json:"vram_mib,omitempty"`
	Total   int64  `json:"total"`
	Used    int64  `json:"used"`
	Free    int64  `json:"free"`
}

// MachineStatus reports live capacity and utilization for one machine.
type MachineStatus struct {
	Controls           *Controls           `json:"controls,omitempty"`
	ID                 string              `json:"id"`
	Labels             map[string]string   `json:"labels,omitempty"`
	Cordoned           bool                `json:"cordoned,omitempty"`
	CPUMilliTotal      int64               `json:"cpu_milli_total"`
	CPUMilliUsed       int64               `json:"cpu_milli_used"`
	CPUMilliFree       int64               `json:"cpu_milli_free"`
	MemoryMiBTotal     int64               `json:"memory_mib_total"`
	MemoryMiBUsed      int64               `json:"memory_mib_used"`
	MemoryMiBFree      int64               `json:"memory_mib_free"`
	Accelerators       []AcceleratorStatus `json:"accelerators,omitempty"`
	ActiveReservations int                 `json:"active_reservations"`
}

// OwnerBudgetStatus reports credit usage for a single owner.
type OwnerBudgetStatus struct {
	Owner     string `json:"owner"`
	Limit     int64  `json:"limit,omitempty"`
	Spent     int64  `json:"spent"`
	Remaining int64  `json:"remaining,omitempty"`
	Unlimited bool   `json:"unlimited,omitempty"`
}

// Snapshot captures a point-in-time, deterministically ordered cluster view.
type Snapshot struct {
	At                 time.Time           `json:"at"`
	TotalCPUMilli      int64               `json:"total_cpu_milli"`
	UsedCPUMilli       int64               `json:"used_cpu_milli"`
	FreeCPUMilli       int64               `json:"free_cpu_milli"`
	TotalMemoryMiB     int64               `json:"total_memory_mib"`
	UsedMemoryMiB      int64               `json:"used_memory_mib"`
	FreeMemoryMiB      int64               `json:"free_memory_mib"`
	TotalAccelerators  int64               `json:"total_accelerators"`
	UsedAccelerators   int64               `json:"used_accelerators"`
	FreeAccelerators   int64               `json:"free_accelerators"`
	TotalBudget        int64               `json:"total_budget,omitempty"`
	TotalSpent         int64               `json:"total_spent"`
	ActiveReservations int                 `json:"active_reservations"`
	Machines           []MachineStatus     `json:"machines"`
	Owners             []OwnerBudgetStatus `json:"owners,omitempty"`
}

// Clock provides the current time to a Scheduler.
type Clock interface {
	Now() time.Time
}

// RealClock returns wall-clock UTC time.
type RealClock struct{}

// Now returns time.Now().UTC().
func (RealClock) Now() time.Time { return time.Now().UTC() }

// ManualClock is a deterministic, concurrency-safe controllable clock for
// simulations and tests.
type ManualClock struct {
	mu  sync.RWMutex
	now time.Time
}

// NewManualClock returns a ManualClock initialized to start (UTC).
func NewManualClock(start time.Time) *ManualClock {
	return &ManualClock{now: start.UTC()}
}

// Now returns the current simulated time.
func (c *ManualClock) Now() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.now
}

// Advance moves the simulated clock forward by d (must be non-negative).
func (c *ManualClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d > 0 {
		c.now = c.now.Add(d)
	}
	return c.now
}

// Set sets the simulated clock to t (UTC).
func (c *ManualClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = t.UTC()
}
