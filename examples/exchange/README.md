# Exchange a build slot in both directions

Two trusted machines each request a build of the same [Fabrica revision](https://github.com/WillBeebe/fabrica/tree/634aada07f805293cba35065c16746b4182f5b26).
The second machine answers first. It then creates its own request for the
first machine. Both sides verify both releases and compare the two actual
Linux/amd64 binaries. This example has its own module so the scheduler
library stays offline and dependency-free.

## Run it

Use two machines you administer, with synchronized clocks and the same exact
Go version (1.26 or later) in both command paths. The first can run macOS
or Linux. The second needs Linux/amd64, POSIX `sh` with `sha256sum`, a writable
executable temporary directory and a known SSH host key. Both need free space
for a fresh Go build cache. Check the host key outside this exchange.
The example requires an existing noninteractive SSH login (or run `exchange local`
on one machine without SSH).

From this directory, replace `builder` with your SSH host alias. Keep the
output outside the repository. Use a fresh directory for each run.

```sh
export GOWORK=off GOTOOLCHAIN=local
go mod download
go test -race ./...
go vet ./...
work=$(mktemp -d)
# Two-process local rehearsal (no SSH or second user required):
go run . local --local workstation --remote builder "$work/local-evidence"
# Or over SSH to a pinned Linux/amd64 host:
go run . run --local workstation --remote builder builder "$work/evidence"
```

`go test -race ./...` exercises both peer processes and the real bootstrap
locally with temporary files. `go run . run` uses SSH. The controller compiles
the helper, sends the Linux helper (verified by SHA-256) and eight pinned source
files, and launches the helper under the remote user **before** negotiation. Anyone with that SSH login already
has permission to run commands. Review the code on both ends. Use the
example only within one trust domain. It opens no listening ports, changes
no service configuration and uses no model or payment provider.

## What the parties sign

1. The endpoints generate fresh, separate Pactum and Speculum keys in
   memory. They exchange public keys over the authenticated stream and
   print the same SHA-256 digest of the ordered pins. Retain that digest
   separately from the output.
2. Each requester sends a random ID and time. Both peers derive a fixed job.
   Pactum intersects the 180-second requester ceiling with the provider's
   120-second ceiling and a zero-dollar budget. A required capability
   contains the digest of the exact job, including role assignment, pins,
   source, recipe, 1,000 millicores and 1,024 MiB. Both approve the proposal.
3. The provider verifies both approvals, source files and remaining time
   before reserving its one local slot. During the lease it checks that a
   competing placement would fail. Go builds offline with one build task at
   a time, one Go execution thread per process and a soft Go memory target.
   The scheduler releases on return, including build errors. A failed or
   expired job stops the exchange without certifying success.
4. Speculum signs the build against the common recipe and separately signs
   the release against the exact agreement file. The receipt binds the
   agreement, artifact digest, lease and before/during/after capacity.
   The requester checks the bytes and replays the accounting at the
   recorded times. Both peers compare the two builds against pinned keys.

## Verify later

Build the verifier from a trusted checkout. Supply the digest retained from
the live exchange. A replacement directory can contain its own key set.
The verifier reads the original compact JSON files and both binaries.
It recomputes the comparison independently of the saved summary.

```sh
go build -o "$work/exchange" .
(cd "$work/evidence" && "$work/exchange" verify "$PIN_SHA256")
```

Each round has a separate request ID. Reservation numbers are local to a
scheduler. Keep the provider, request ID and agreement digest together.
The first provider is in `round-1`, the second in `round-2`. The controller
keeps the evidence. The remote temporary directory is removed on normal
exit. The delivered binaries are data and are never executed.

## Boundaries

This is one cooperative slot per process. Other runs and local processes
can use the same physical resources. The time and memory settings provide
no OS isolation. A crash can leave work or temporary files behind. Check
the provider before retrying a disconnected exchange. The signatures show
what the session keys approved and what each provider reported. They cannot
prove separate operators, physical device identity or actual CPU usage.

For persistent scheduling, share one durable Fabrica inventory per machine
across all harnesses. Bind a signed grant to a Nexum task generation and
a preconfigured worker profile. Require the grant before dispatch. Reconcile
surviving processes and outstanding grants on restart before offering the
slot again. See the [ecosystem roadmap](https://github.com/WillBeebe/catena/blob/main/ROADMAP.md).
