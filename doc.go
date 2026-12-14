// Package fabrica implements a deterministic, concurrency-safe cooperative
// scheduler for local compute resources (CPU millicores, memory MiB, and
// discrete accelerators) with explicit time-bounded reservations, budget
// accounting, idempotent request retries, and overflow-checked arithmetic.
//
// fabrica is a pure scheduling library, trace simulator, and optional
// file-backed durable store (Store): it never spawns OS processes, never
// performs network I/O, and never mutates host OS resource controls.
package fabrica
