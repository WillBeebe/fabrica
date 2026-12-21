<p align="center">
  <img src="assets/logo.svg" width="72" height="72" alt="Fabrica" />
</p>

<h1 align="center">Fabrica</h1>

<p align="center">
  <em>fa·bri·ca</em> · workshop · <strong>The tool crib</strong><br />
  <strong>“I can spare a GPU until four.”</strong> — Return the slot when work ends.<br />
  Reserve CPU, memory and accelerators for a bounded time, check the budget and return the capacity when work ends.
</p>

<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="assets/stack-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="assets/stack-light.svg" />
    <img src="assets/stack-light.svg" width="840" height="176" alt="Fabrica light header plate: The tool crib — axonometric drafting blocks with amber reservation cube on vellum" />
  </picture>
</p>

<p align="center">
  <a href="https://fabrica.fyi">Website</a> ·
  <a href="site/agents.md">Agent Brief</a> ·
  <a href="#working-commands">Commands</a> ·
  <a href="examples/exchange">Exchange Example</a> ·
  <a href="#current-limitations">Limits</a> ·
  <a href="https://catena.fyi/#collection">Tier 0 · Catena collection</a>
</p>

<p align="center">
  <a href="https://catena.fyi/">Catena 1.0</a> ·
  <a href="https://comlink.fyi/">Comlink</a> ·
  <a href="https://nexum.fyi/">Nexum</a> ·
  <a href="https://fari.fyi/">Fari</a> ·
  <a href="https://nectere.fyi/">Nectere</a> ·
  <a href="https://catena.fyi/engineering.html">Engineering</a>
</p>

> **“I can spare a GPU until four.”** Which job fits? How much memory goes with it? Is there room in the budget? And if the same request arrives twice, how many slots did we promise? **One.** Finish early so someone else can use the slot — the return matters as much as the allocation.

> **Status:** Experimental standalone first milestone (Go 1.26, standard library only).

`fabrica` is a deterministic, concurrency-safe cooperative scheduler for local compute resources (CPU millicores, memory MiB, and discrete accelerators) with explicit time-bounded reservations, exact integer budget accounting, idempotent request retries, and overflow-checked arithmetic.

`fabrica` models and simulates scheduling decisions purely in-process. It **never** launches OS processes, **never** makes network calls, and **never** mutates host OS resource controls.

## Features

- **Structured Machine Inventory:** Models per-machine CPU (`cpu_milli`), memory (`memory_mib`), discrete accelerator pools (`model`, `count`, `vram_mib`), key/value labels, cordoned state, and integer credit pricing (`base_per_sec`, `cpu_core_per_sec`, `memory_gib_per_sec`, `accel_per_unit_per_sec`).
- **Constraint Matching:** Supports `required_labels`, `forbidden_labels`, `allowed_machines`, `excluded_machines`, exact accelerator model matching, and wildcard `min_vram_mib` matching (tightest sufficient VRAM first).
- **Deterministic Packing Policies:**
  - `best_fit` (default): packs onto the tightest-fitting eligible host while preferring hosts without idle accelerators for CPU-only workloads.
  - `least_allocated`: spreads workloads onto the host with the highest proportional remaining headroom.
  - `lowest_cost`: selects the lowest estimated credit cost first, breaking ties with `best_fit`.
  - All ties break deterministically by cost and lexicographical `machine.id` using exact integer 128-bit parts-per-million scoring (no floating-point drift or Go map iteration nondeterminism).
- **Zero-Overcommit Concurrency:** All state mutations run under a single mutex with automatic pre-operation lease expiration sweeps and strict non-overcommit invariants verified under `go test -race`.
- **Time-Bounded Leases, Early Release & Expiry:** Reservations expire deterministically at `now >= expires_at`, freeing compute capacity immediately for reuse. Early `Release` reclaims capacity and issues a deterministic pro-rata credit refund for unused whole seconds.
- **Idempotency & Conflict Safety:** Retrying an accepted `request_id` with identical normalized parameters returns the original reservation (`replayed: true`) without double-allocating capacity or budget. Reusing a `request_id` with any differing parameter returns `ErrRequestConflict` even after release or expiry.
- **Strict Overflow Checks:** Checked 64-bit/128-bit arithmetic guards cluster capacity sums, reservation resource accounting, credit cost calculations, budget totals, and lease expiration timestamps against silent wraparound.
- **Legatus-Ready Reporting:** All CLI commands emit a single `agent-report/v1` JSON object on stdout with statuses `ok`, `attention`, or `error`.

## Bound model calls and workspace access

[Strict grants](strict-grants.md) let an operator cap tokens and USD spend per model and grant read-only or writable access to individual files, directories and repositories. The scheduler places strict requests only on hosts that advertise the necessary controls. Providers must enforce mounts and resource limits, and reserve each model call’s maximum cost before dispatch.

## Working Commands

Run all commands from the `fabrica/` module directory:

```bash
# Offline zero-flag demo (emits exactly one agent-report/v1 JSON object on stdout)
go run ./cmd/fabrica demo

# Replay a real JSON inventory and request trace (competing jobs + expiry reuse)
go run ./cmd/fabrica simulate \
  --inventory ./examples/inventory.json \
  --trace ./examples/trace.json

# Fail with exit code 1 if any trace event is denied or conflicts
go run ./cmd/fabrica simulate \
  --inventory ./examples/inventory.json \
  --trace ./examples/trace.json \
  --strict

# Override packing policy on a trace replay
go run ./cmd/fabrica simulate \
  --inventory ./examples/inventory.json \
  --trace ./examples/trace.json \
  --packing lowest_cost

# Validate inventory and trace JSON files
go run ./cmd/fabrica validate \
  --inventory ./examples/inventory.json \
  --trace ./examples/trace.json

# Plan placement for a single JSON reservation request
go run ./cmd/fabrica pack \
  --inventory ./examples/inventory.json \
  --request ./examples/request.json

# Run tests (including race detector) and static analysis
go test -race ./...
go vet ./...
```

### CLI Exit Codes

| Code | Meaning |
| --- | --- |
| `0` | Success (`ok`, or `attention` in non-strict `simulate`) |
| `1` | Validation failure, unschedulable `pack`, `--strict` denial/conflict, or I/O error |
| `2` | CLI usage error or invalid flag |

## Exchange a build slot

The [two-host example](examples/exchange/README.md) uses Pactum to sign a
bounded request in each direction. Each provider reserves a cooperative slot,
builds the same pinned Go source and releases capacity. Speculum verifies both
release receipts and compares the actual files. This separate module runs
over an existing SSH connection between trusted machines.

## Library Usage

```go
package main

import (
	"fmt"
	"time"

	"github.com/WillBeebe/fabrica"
)

func main() {
	clock := fabrica.NewManualClock(time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC))
	inv, _ := fabrica.DemoScenario()

	sched, err := fabrica.NewScheduler(inv, fabrica.WithClock(clock))
	if err != nil {
		panic(err)
	}

	res, err := sched.Reserve(fabrica.ReserveRequest{
		RequestID:       "req-1",
		Owner:           "job-alpha",
		CPUMilli:        4000,
		MemoryMiB:       8192,
		DurationSeconds: 60,
		Accelerators:    []fabrica.AcceleratorRequirement{{Model: "nvidia-l4", Count: 1}},
	})
	if err != nil {
		panic(err)
	}
	fmt.Printf("reserved %s on %s (cost=%d)\n", res.ID, res.MachineID, res.Cost)
}
```

## Current Limitations

The core `github.com/WillBeebe/fabrica` module stays dependency-free and adds `Store` (advisory `flock` + atomic write-rename `fabrica/state/v1` persistence with strict restore validation), monotonic `FenceToken` checks (`CheckCurrent`, `ExtendFenced`, `ReleaseFenced`), deterministic accelerator `DeviceIDs` assignment, `Extend`, `ReserveWithPreemption`, atomic `ReserveGroup` gang scheduling, dynamic `UpsertMachine`/`RemoveMachine`/`SetCordoned`, and optional `WithMaxRequestHistory`. Remaining core boundaries:

- **Unix-only file locking in `Store`:** Cross-process `Store` locking uses `flock` on Unix platforms and returns `ErrPersistenceUnsupported` elsewhere.
- **No process execution or OS enforcement:** Core `fabrica` does not launch jobs or configure cgroups/rlimits/device nodes; Nectere applies cgroup v2, `LimitNOFILE`, and `CUDA_VISIBLE_DEVICES` mapping from granted reservations.
- **Same-host preemption and whole-second billing:** `ReserveWithPreemption` evicts strictly lower-priority `Preemptible` leases on the candidate host only; reservation costs and refunds round up to whole seconds.
- **Unpinned bulk device IDs:** Explicit `DeviceIDs` are assigned only for grants up to 1,024 units when all active allocations on the pool are indexed.

## Integration Roadmap (Nexum / Comlink / Nectere)

The standalone scheduler and the two-host example leave these integration steps open.

1. **Nexum (`github.com/WillBeebe/nexum/v3`):**
   - Bind `fabrica` reservations to signed Nexum `TaskLease` lifecycles so compute leases automatically track task lease generations, renewals, and revocation.
   - Export canonical reservation transcripts and utilization proofs into Nexum `EvidenceManifest` artifacts for independent witness verification.
   - Align owner credit ledgers with Nexum budget transfer envelopes (`nex_budget_transfer`).
2. **Comlink (Cross-Host Federation):**
   - Federate local `fabrica` machine inventories across peer hosts over Comlink with cryptographically signed capacity advertisements and remote reservation handoffs.
   - Coordinate cross-host lease expiry and fencing tokens so network partitions cannot cause double-booked accelerators.
3. **Nectere (Multi-Agent Swarm Runtime & Legatus):**
   - Expose `fabrica` as a resource admission gate before `nex_worker_spawn` allocates heavy local inference or test workloads.
   - Feed `fabrica` `agent-report/v1` JSON reports directly into `legatus` dashboards alongside sibling ecosystem tools (`speculum`, `vestigium`, `concordia`).

## Ecosystem

Run `go run ./cmd/fabrica demo` to print an example report for [Legatus](https://github.com/WillBeebe/legatus).

The [Catena roadmap](https://github.com/WillBeebe/catena/blob/main/ROADMAP.md) covers signed agreements, encrypted calls with [Comlink](https://github.com/WillBeebe/comlink), and coordinated work with [Nectere](https://github.com/WillBeebe/nectere).

The [Cogitamus research project](https://cogitamus.fyi/) tests whether a frozen listener can use four examples from two teachers to solve new problems. [Cogito](https://cogitamus.fyi/#cogito) is the individual model that chooses one question before selecting a patch.

## Website

The static site for [fabrica.fyi](https://fabrica.fyi) lives in [site/](site/) and has no dependencies. Check it with `go run ./cmd/fabrica-site --check`, or run `go run ./cmd/fabrica-site` and serve `site/dist`. To deploy, set the Vercel root directory to `site`.
