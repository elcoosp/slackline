# Crash semantics

This document describes what survives a process kill or power loss, and why a
retry can charge a provider twice without delivering a second result to the
client.

## Provider charges are at least once

Provider calls are **at least once**. The gateway appends and syncs an intent
record (`AppendSync`) *before* invoking a provider. After the provider returns,
the gateway appends a result record with the charge. A crash can land in any of
these windows:

- **Before the intent sync completes:** the intent is not durable, the provider
  is never called, and nothing is charged. Recovery does not see the key.
- **After the intent sync but before the provider call:** recovery finds a
  pending intent with no result. The call is safe to retry and will be made
  again.
- **After the provider charged but before the result is durable:** the provider
  has charged, the result record is missing (or torn), and recovery still sees
  a pending intent. Retrying the key calls the provider again, so the key can
  be charged more than once.

The same applies to a result that was appended without `AppendSync` but had not
yet been flushed by the group-commit loop when the process died: the tail is
lost, the key is pending, and a retry can duplicate the charge.

## Idempotency keys collapse deliveries

Every call carries a client-supplied idempotency key. Recovery replays the
journal and uses the key as the delivery identity:

- The **first intact result** for a key wins; later results for the same key
  are counted in `DuplicateResults` and dropped from the delivered set.
- Recovery therefore delivers **at most one result per key** (invariant I1).
- Every result charge, including duplicates produced by a rescue or retry, is
  summed into `Report.Charges`, `Report.TotalCharge` and `Report.ClientCharges`
  (invariant I3). A duplicate delivery collapse never hides a provider charge.
- An intent with no result is listed in `Report.Pending`; callers that need
  the routing context can call `Recovery.PendingIntents()` to get the latest
  task, client, tenant, mode, reason and attempt timestamps for each pending
  key. Pending keys are the candidates for safe re-execution.
- Records with no idempotency key fall back to the client ID; records with
  neither are ignored for delivery and charging.

The net effect is at-least-once provider execution with at-most-once client
delivery: duplicate charges are visible and accounted for, but a client never
observes a second result for the same key.

## WAL format and durability guarantees

The journal is an append-only file of frames:

```
uint32 big-endian payload length | uint32 big-endian CRC32C | JSON payload
```

- **Checksums:** each payload is protected by CRC32C (Castagnoli). A length
  larger than `MaxRecordSize` (16 MiB) is never allocated.
- **Torn tail:** an incomplete final header or payload, or a final frame whose
  CRC or JSON does not validate, is discarded and counted in
  `ReadAll`'s `truncated` result and `Report.Truncated`. This is the expected
  state after a crash mid-write.
- **Corruption in the middle:** a CRC or JSON failure followed by more bytes in
  the file is reported as `ErrCorrupt` rather than silently skipped.
- **Sync primitive:** on darwin the journal issues `fcntl(F_FULLFSYNC)` because
  `fsync(2)` does not guarantee the drive write cache is flushed on macOS; if
  the filesystem rejects `F_FULLFSYNC` the code falls back to `os.File.Sync`.
  Other platforms use `os.File.Sync` (`fsync`).
- **Intent durability:** `AppendSync` writes and syncs immediately, so a synced
  intent is on disk before the provider call starts.
- **Group commit window:** non-sync appends (`Append`) are buffered in the file
  and synced by a background loop every `GroupInterval` (default 2 ms). Their
  durability is bounded by that window: a crash inside it can lose the frame,
  which is treated as a torn tail and leaves the key pending. `Close` flushes
  any remaining dirty records and is idempotent.
- **Reopen:** `Open` scans existing intact frames and continues sequence
  numbers from the highest recorded sequence; it never truncates the file.
- **Not covered:** the directory entry for a newly created journal file is not
  separately fsynced.

## How these guarantees are tested

- `internal/journal`: torn-tail recovery at every byte of the last frame,
  mid-file corruption detection, intent-synced-before-provider ordering, close
  idempotency, and monotonic sequence numbers across reopen.
- `internal/recovery`: kill -9 at every frame boundary and mid-frame cuts across
  seeded journals, duplicate charge accounting, and pending-intent details.
- `internal/chaos`: seeded brownout/clock-jump and disk-full campaigns, plus a
  seeded crash-at-boundary scenario that truncates a real journal file at a
  randomly chosen frame boundary and checks that recovery reproduces the exact
  intact prefix with I1 and I3 intact.
