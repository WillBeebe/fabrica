// Package fabrica implements a deterministic, concurrency-safe cooperative
// scheduler for local compute resources (CPU millicores, memory MiB, and
// discrete accelerators) with explicit time-bounded reservations, budget
// accounting, idempotent request retries, and overflow-checked arithmetic.
//
// fabrica is a pure in-process scheduling library and trace simulator: it
// never spawns OS processes, never performs network I/O, and never mutates
// host system state.
package fabrica
