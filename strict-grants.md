# Strict execution grants

Use a grant when the operator needs to bound model calls and workspace access for one reservation. The [sample request](examples/strict-request.json) asks for two CPU cores and 4 GiB of memory for five minutes. It permits up to 20,000 total tokens and 250,000 USD micros ($0.25) for `provider/model-v1`, plus 30,000 tokens for a local model. Only the results directory is writable. The [sample inventory](examples/strict-inventory.json) shows the host controls needed for placement.

```sh
go run ./cmd/fabrica pack --inventory examples/strict-inventory.json --request examples/strict-request.json
```

This command only plans a placement. A provider must run the workload in an isolated environment, enforce CPU and memory limits, mount the granted paths and route all model access through a trusted gate. Keep provider credentials and the scheduler state file outside the workload. Do not advertise controls that the host cannot enforce. Reject a launch if the controls are unavailable or change before execution.

## Contract

- Omitting `grants` preserves capacity-only scheduling. An explicit `"grants": {}` denies every model and workspace path. A present `"workspace": []` remains distinguishable from an omitted workspace through `SetGrantsJSON` and `GrantsJSON`. Both forms deny workspace access inside a strict grant. Both `model_gate` and `workspace_isolation` must be true for every strict request. A positive CPU or memory request also requires its matching control.
- Each model ID is exact and case-sensitive. A positive `max_tokens` or `max_spend_micros` is required. Zero omits that dimension. A host must explicitly advertise each requested dimension at or above the requested ceiling. These limits apply independently per reservation and per model. Fabrica's `max_budget` remains a separate ceiling on compute credits.
- Workspace kinds are `file`, `directory` and `repo`. A grant accepts `read` or `read_write`. Enter clean absolute POSIX paths with no overlapping mounts. A directory or repository can also authorize a narrower child file or directory. The host must declare a requested repository root explicitly. A read-only control cannot grant writes.
- Planning checks paths lexically. The launcher must resolve the actual type and ownership, reject links or mount changes that alter the target, verify repository roots, and expose only the allowed views. Never substitute a broader mount when a requested mount fails.
- Grants participate in request identity. Reordering models or mounts replays the same lease. A changed limit or scope requires a new request ID. Updating a host to remove controls required by an active grant returns `ErrMachineBusy`.

## Provider call sequence

1. Use `Store.Reserve` or `Scheduler.Reserve` and check the active fence before launching. Use a shared `Store` for calls across processes or restarts.
2. Identify the exact model and compute a conservative upper bound for the entire call, including prompt, reasoning, output and other billable components. Round USD costs up to integer micros. Set provider-side limits to keep actual usage within that bound. If a safe bound cannot be guaranteed, refuse the call.
3. Reserve that bound before dispatching. Use a distinct call ID for each invocation. A duplicate call ID returns `ErrRequestConflict` even for identical arguments, so a retry cannot authorize a second invocation.
4. Settle from trusted provider usage. A settlement may reduce the hold. Identical settlement retries are safe. On ambiguous delivery or missing usage, keep the full hold. A zero settlement is appropriate only after confirming zero consumption. Late settlement cannot reactivate an expired lease.

```go
upper := fabrica.ModelUsage{Tokens: 3000, SpendMicros: 40000}
if err := store.ReserveModelCall(lease.ID, lease.FenceToken, callID, "provider/model-v1", upper); err != nil {
    return err
}
// The provider adapter must enforce the same bound on the actual request.
actual, err := callWithEnforcedBound(upper)
if err != nil {
    return err // unknown usage keeps the hold
}
return store.SettleModelCall(lease.ID, lease.FenceToken, callID, actual)
```

Both operations use the scheduler lock. The file-backed store also serializes access across processes and persists outstanding holds before reporting success. The store validates all recorded calls and recomputes per-model usage on restore. The existing 64 MiB state limit applies to reservation history and call records combined. An oversized update fails before replacing the last readable file.
