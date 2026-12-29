# AGENTS.md — `fabrica`

Fabrica (`github.com/WillBeebe/fabrica`) manages bounded-time CPU, memory, and accelerator reservations with strict grants and budget accounting in pure Go (`fabrica.fyi`). See `strict-grants.md`.

## Language & Tooling Policy (Go + Fari Only — No New Python)

- **Zero new Python:** Never create new `.py` files or inline `python3` blocks in scripts, site builders, CI workflows, Makefiles, validation helpers, or tests.
- **Default to stdlib-only Go + Fari:**
  - Keep the core scheduler, grant enforcement, persistence store, and CLIs (`cmd/fabrica`, `cmd/fabrica-site`) in stdlib-only Go 1.26+.
  - Express new policy/decision rules in `.fari` where supported.
- The website lives in `WillBeebe/catena-docs` under `sites/fabrica/`; `cmd/fabrica-site` here only validates agent reports.

## Build & Verification

```sh
go vet -mod=readonly ./...
go test -mod=readonly -race -count=1 ./...
go run -mod=readonly ./cmd/fabrica demo
```
