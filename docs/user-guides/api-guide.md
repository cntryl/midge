# API guide

The stable package-facing surface is the set of types re-exported at the crate
root. The [Rust API documentation](https://docs.rs/cntryl-midge) and executable
[quick-start example](../../crates/midge/examples/documented_quick_start.rs) are the most
precise references.

## Mockable transactions

`Engine` and `Transaction` are the concrete production types. Code that accepts
an `&impl TransactionApi` can use either a real `Transaction` or a test double.
An alternative transaction can build scan results with
`ScanIterator::from_iter`; it supplies rows in the requested direction and
order.

```rust
use cntryl_midge::{Bytes, MidgeResult, TransactionApi};

fn read_name(tx: &impl TransactionApi) -> MidgeResult<Option<Bytes>> {
    tx.get(b"name")
}
```

## Open and close

```rust
let mut engine = Engine::open(OpenOptions::local("./db").build()?)?;
let cf = engine.get_column_family("default").unwrap();
// ... use transactions ...
engine.shutdown(Duration::from_secs(30))?;
```

`OpenOptions` also provides `in_memory`, `cloud`, and `cloud_simulated`. Build
options before opening. Public builder controls include `goal`,
`memory_budget`, `with_memtable_size_limit`,
`operation_timeout`, `open_timeout`, `lease_ttl`, `on_lease_loss`, and
`ttl_clock`. Most applications need only a location and a memory budget.

Writable open uses strict recovery. Use
[`midge salvage`](verification.md#read-only-format-12-salvage) to export evidence
from a damaged database.

## Entry size admission

`Transaction::put`, `insert`, and point `delete` reject entries whose full key,
value, and SST V12 framing exceed 64 MiB, returning `MidgeError::ResourceLimit`
before adding the operation to the transaction or spilling it to disk. A rejected
operation leaves previously staged operations intact. The check uses the full key
because any entry can start a block after flush or compaction.

The framing takes 26 bytes plus the key length and the value length as variable
length integers, which take one to four bytes each: one byte up to 127, two up
to 16,383, three up to 2,097,151, and four above. Those 26 bytes always include
the eight bytes of an expiration time, so a TTL does not change the limit. For a
three-byte key, the maximum value size is therefore 67,108,830 bytes.
Memory/admission budgets can impose smaller limits.
A commit that needs a check (`insert`, `ConflictPolicy::AbortOnWriteConflict` or
`assert_value`) has no smaller limit than one that does not.

A transaction has no size limit of its own. One that outgrows a single 64 MiB WAL
record, or the transaction memory pool, moves to spill files on the local disk and
is logged as several records. Cloud mode also refuses a transaction that recovery
could not replay.

To stay within that limit, compare `Transaction::staged_bytes()` with
`Engine::max_transaction_bytes()`, which is `None` for local and in-memory
databases. A transaction whose staged size is at most the limit is never refused
for its size, whether it stays in memory or spills. The limit is at most 1/16 of
the memory budget and half of the local storage budget, and an explicit
`cloud_wal_recovery_memory_budget` can lower it further.

- The staged size is a bound on what recovery needs, so it is larger than the
  key and value bytes. Every operation counts, including one that overwrites an
  earlier one. A single large row counts about twice its value.
- It can fall when the transaction spills, and a transaction above the limit may
  still commit. Only a staged size within the limit carries a guarantee.
- `assert_value` adds nothing, because assertions are not written to the WAL.
  They are charged to the transaction memory pool when they are made.

A commit within the limit can still fail for other reasons: an entry that does
not fit one WAL record (below), and memtable, workspace or disk space that other
work holds.

Except in an in-memory database, an entry also has to fit into a WAL record. When
key and value exceed 67,108,797 bytes together, that can depend on whether the
value compresses. If it does not fit, the commit returns
`MidgeError::ResourceLimit` and logs nothing.
The admission ceiling applies regardless of the selected compression policy.
`delete_range` applies point-key limits to both endpoints and limits their
combined encoded range block to 64 MiB, including its 20-byte header. Rejection
also leaves previously staged operations intact.

Readable legacy uncompressed entries larger than this admission ceiling remain
readable and compactable when the compaction memory budget can hold their working
buffers. Compaction writes oversized blocks uncompressed, even when compression
is configured. This keeps such files usable without relaxing compressed decoder
limits or repairing previously written oversized compressed blocks.

Reaching the hard L0 admission ceiling schedules pressure-recovery compaction
during live maintenance and after flush publication, as well as at startup.
Writes can temporarily return `WriteStall` until publication frees capacity.

## Operation timeout

Every Engine operation that submits a `RuntimeMsg` and waits for its response is
bounded. Transactions, column-family changes, flushes, compaction, metrics,
storage-layout capture use `operation_timeout`. The default is 60 seconds. One
storage request, such as a sync or an upload, gets half of it, so the operation
can still answer after a request that timed out. This document calls that half
the storage deadline.

APIs that already accept a timeout, including `shutdown`, `verify_storage`,
`wait_for_write_stall_clear`, `settle_commits`, `wait_cloud_durable`, and
`get_runtime_metrics_with_timeout`, honor the caller's operation-specific
budget. A commit made with `WriteOptions::with_admission_timeout` may wait that
long for room, and its response is due `operation_timeout` later.
Fire-and-forget messages do not wait for a
response. Engine drop hands teardown to a reaper which may continue waiting for
durability workers so writer fencing is not released early.

Engine open and recovery happen before the event loop accepts runtime messages,
so `operation_timeout` does not bound startup. Set
`OpenOptionsBuilder::open_timeout(Duration)` to give one open attempt an aggregate
monotonic budget, including epoch discovery, lease acquisition, recovery and
runtime preparation. Each provider request uses the smaller of its ordinary
storage deadline and the remaining startup budget. The default is `None`.

An exhausted startup budget returns `MidgeError::Timeout` without admitting the
runtime. If a lease mutation has an unresolved outcome, the result is
`MidgeError::LeaseIndeterminate`. A startup worker retains fencing and accepted
work until cleanup finishes; a caller timeout does not prove that a remote
mutation was cancelled or that a local syscall has stopped. A later open may
temporarily encounter the retained lease. Successful startup restores ordinary
runtime I/O budgets.

A configured runtime-response `MidgeError::Timeout` identifies the request kind
and request ID. The timeout removes the caller's response route but does not
cancel work already accepted by the runtime; a mutating operation can still
complete later.

`engine.metrics().get_runtime_metrics()` reports that ambiguity as a pair of counters:

- `abandoned_runtime_requests_total` — callers that stopped waiting for a
  response.
- `late_runtime_responses_total` — responses that arrived with no caller left to
  receive them.

These process-wide counters are aggregate diagnostics only. They include every
request kind and concurrent caller, and a late response may be either success or
error, so counter deltas cannot identify the outcome of one timed-out mutation.
Do not use them to decide whether that mutation should be retried. Use an
application-level idempotency key or read the affected state through the normal
API before retrying; otherwise the original and retry can both apply.

### Metrics and verification API migration

The `Engine::get_read_amp_metrics`, `Engine::get_recovery_metrics`,
`Engine::get_runtime_metrics`, `Engine::get_runtime_metrics_with_timeout`,
`Engine::verify_storage`, and `Engine::verify_path` convenience methods were
removed. Use `engine.metrics().get_*` for metrics,
`engine.storage_verifier().verify_storage(timeout)` for online integrity checks,
and `StorageVerifier::verify_path(path)` for an offline check. Storage layout is
now available at `engine.metrics().get_storage_layout()`. This is a source API
break; metric snapshots and verification reports retain their existing shapes.

Deadline-aware foreground paths—including strict WAL sealing and acknowledgement
validation, remote DDL compare-exchange, and direct manifest mirroring—share the
caller's remaining budget rather than restarting a full storage deadline per
round trip. Accepted flush, WAL-prune, and reclamation work can continue through
callerless workers or maintenance retries after the response waiter leaves. A
sealed WAL is already a durability obligation and must still close its inflight
frontier gap; this keeps later strict waits from stalling, but also means a
caller timeout remains outcome-ambiguous.

A cloud flush has one storage deadline to build and upload its SSTs, then a
second one to check WAL coverage, publish the tables and open them. A running
flush can therefore hold teardown for about twice the storage deadline, although
`shutdown` still returns at the caller's own budget, and a `flush_cf` caller can
time out before a slow flush finishes. Recovery checkpoints during open keep a
single budget.

Explicit `compact_all()` work shares one caller deadline across queueing,
filename reservation, compute, output uploads, and all publication phases and
column families. A column-family drop that waits for a running compaction goes
first; the call then continues, and it returns success only when no work is
left. Expiry returns `MidgeError::Timeout` and refuses new publication
work for that caller. Compute observes expiry at its safe stop points.
Accepted workers retain their inputs, payloads, reservations, and
lease until safe settlement; an uncertain remote publication keeps both data
generations and its reconciliation intent. A timeout does not cancel a local
syscall or prove that a submitted remote mutation did not commit. Recovery and
shutdown reconciliation remain separately owned obligations. A caller joining
accepted background compaction has its own bounded wait and leaves that job's
original ownership and operation caps intact.

If a remote DDL compare-exchange times out or disconnects after submission,
Midge retains its durable prepare and returns `MidgeError::Fenced` unless the
operation ID can be positively confirmed. New writes, flushes, and compactions
remain fenced until the result is known. A negative read immediately after the
timeout is not proof that the provider will not commit later, so Midge submits
the same operation again, on the condition that the registry has not changed.
At most one of the two attempts can apply. It tries after one second, then up
to every 30 seconds, and on the next DDL request. When an attempt succeeds, the
create or drop takes effect and writes resume without a reopen. Writes accepted
before the change keep uploading meanwhile. Reopening first, instead of waiting,
drops a change that the registry does not show.

## Column-family lifecycle

`create_column_family` accepts non-empty UTF-8 names up to 255 bytes. Names
containing NUL and the reserved name `default` are rejected.

`drop_column_family` is the safe default: it waits for in-flight flush and
compaction publication, but returns `MidgeError::UnflushedDataPresent` while
committed data remains in the active memtable. Flush that column family and
retry to avoid an implicit active-memtable discard; the drop still makes all
data in the column family inaccessible and eligible for reclamation. If
discarding committed, unflushed writes is deliberate, call the explicitly
destructive `drop_column_family_discarding_unflushed` method. Writes ordered
after either drop request are not pulled across its WAL barrier and fail
against the dropped column family.

`UnflushedDataPresent` is the only error that licenses that destructive call,
and `MidgeError::licenses_unflushed_discard` is the supported way to test for
it. In particular `MidgeError::Busy` from this API does **not** mean there is
unflushed data: it also reports in-flight flush publication, a remote DDL
registry CAS conflict, an active storage-verification barrier, and a shutdown
that is still running. Retry the safe drop rather than escalating. The other
conditions clear on their own; a shutdown ends in `MidgeError::Closed`, which
means the engine has stopped and no retry can succeed.

If a submitted create or drop outlives the caller's runtime response deadline,
or the runtime exits before responding, it returns `MidgeError::OutcomeUnknown`:
the operation may already be committed or may still settle. Do not retry
blindly. Reconcile the live family catalog after the operation settles, or
reopen and inspect recovered authority. Cloud DDL authority stays fenced until
its prepared edit is settled, which Midge keeps trying to do by itself.
If a local DDL journal write fails after it starts, its outcome is also
unknown. The engine fences further writes and metadata changes until it is
reopened; inspect the recovered family catalog before retrying.

Reclamation is callerless once the drop is locally committed. If authoritative
manifest publication times out, Midge retains the SSTs and retries publication
with bounded maintenance attempts; physical deletion starts only after that
publication succeeds.

## Transactions

```rust
let mut tx = engine.begin_tx(cf.id(), TransactionMode::ReadWrite)?;
let expected = tx.get(b"key")?.map(|value| value.to_vec());
tx.assert_value(b"key".to_vec(), expected)?;
tx.put(b"key".to_vec(), b"value".to_vec(), None)?;
tx.delete(b"old".to_vec())?;
tx.delete_range(b"prefix/".to_vec(), b"prefix0".to_vec())?;
tx.commit(WriteOptions::strict())?;

let read = engine.begin_tx(cf.id(), TransactionMode::ReadOnly)?;
let value = read.get(b"key")?;
let query = Query::new().start_key(Bytes::from_static(b"a"))
    .end_key(Bytes::from_static(b"z"));
let mut rows = read.scan(&query)?;
while let Some((key, value)) = rows.next().transpose()? {
    println!("{key:?} = {value:?}");
}
```

A commit that write pressure refuses fails with `WriteStall`. To wait for room
instead of building the transaction again, give the commit a deadline:

```rust
let opts = WriteOptions::strict().with_admission_timeout(Duration::from_secs(30));
tx.commit(opts)?;
```

See [transactions and MVCC](../transactions-and-mvcc.md) for what a waiting
commit holds and what ends its wait.

To commit without waiting, submit and ask for the result later:

```rust
let mut handles = Vec::new();
for tx in transactions {
    handles.push(tx.submit(WriteOptions::strict())?);
}
for handle in &mut handles {
    let sequence = handle.wait(Duration::from_secs(60)).transpose()?;
    // `None` means the commit is still open; ask again later.
}
```

A thread that also has other work can be told when to ask, instead of polling
or blocking:

```rust
let handle = tx.submit(WriteOptions::strict())?;
let inbox = inbox.clone();
handle.on_answer(move || {
    let _ = inbox.try_send(Event::CommitAnswered(id));
});
```

The callback runs once, also for a commit that failed, and usually on the
engine's own thread. It must return quickly and must not call the engine.

A submitted commit has no time limit of its own once it is admitted. During a
cloud outage a `strict()` one stays open until the upload succeeds or the writer
stops. `operation_timeout` ends only calls that wait, such as `commit`.

`Engine::shutdown` returns `Busy` while submitted commits are open, even if their
handles were dropped. Wait for the handles first, then shut down. To stop during
an outage, drop the engine: in the background it waits up to 30 seconds, then
fences the writer, and commits that are still open fail.

A scan bounded by a small `limit` fills the block cache like a point read; an
unbounded or large scan reads through it without inserting, so it cannot evict
the point-read working set. `Query::cache_fill(CacheFill::Normal)` or
`CacheFill::Bypass` overrides that choice.

### Reducing a scan

Use `count_scan` to count visible rows, or `try_fold_scan` to compute a result
without collecting rows or restarting at page boundaries. Both methods are
available on `Transaction` and generic `TransactionApi` implementations.
They follow the same bounds, direction, snapshot, pending writes and visible
row limit as `scan`.

```rust
use std::ops::ControlFlow;
use cntryl_midge::{Bytes, MidgeResult, Query};

let query = Query::new().prefix(Bytes::from_static(b"events/"));
let rows = read.count_scan(&query)?;
let total_bytes = read.try_fold_scan(&query, 0_u64, |total, _, value| -> MidgeResult<_> {
    Ok(ControlFlow::Continue(total + value.len() as u64))
})?;
```

Each call borrows the key and value for that call only. Return
`ControlFlow::Break(result)` to finish without reading another row. A callback
can also return an application error that implements `From<MidgeError>`.
An empty scan returns the initial accumulator. A storage error or lost read
authority can prevent a result even after earlier calls succeeded. Keep
intermediate work in the accumulator if side effects must wait for success.

### Iterator errors

A scan iterator reports `IteratorState::Active`, `Exhausted`, or `Failed`.
Normal end-of-stream moves it to `Exhausted`. A storage or decode error moves
it to `Failed`, and later `next()` calls replay that same terminal error; they
do not turn corruption into an apparently clean end-of-stream. Propagate the
error or break the loop after observing it. On filesystems that support stable
persistent handles, holding a scan also holds the SST handles needed by that
snapshot, so unlinking or replacing a path after the scan begins cannot switch
the iterator to different bytes. Backends without that capability retain
path-based reads and surface a sticky read error if the path disappears.

`delete_range` uses an inclusive start and exclusive end and is only a
transaction operation. A read-only transaction cannot write. A transaction is
bound to one column family. `rollback()` explicitly abandons buffered writes;
dropping an uncommitted transaction has the same write-discard effect.

`assert_value(key, expected)` is an opt-in compare-and-set guard. It compares
against the transaction's frozen start snapshot and rejects any later point or
covering range mutation before commit serialization, regardless of
`ConflictPolicy`; pass `None` to require absence. Pending writes in the same
transaction do not change the asserted snapshot value. Assertions share the
bounded transaction memory pool, so callers must handle a possible
`MidgeError::ResourceLimit` and must not proceed as though a failed assertion
registration installed a guard. See the
[transaction durability contract](transaction-durability-contract.md)
for the exact isolation and durability boundaries.

### Calling from async code

Every Midge call is synchronous. These can block the calling thread, and an
async runtime then cannot run other tasks on it:

- `get`, `batch_get`, `scan` and its iterator, `count_scan` and `try_fold_scan`
  read from disk, and on cloud storage wait for the provider on a cache miss.
- `commit` waits until the write is as safe as its `WriteOptions` ask, and
  `wait_cloud_durable` for an upload.
- `put` and `delete` can write a large transaction to disk.
- `Engine::open`, `shutdown`, `flush_cf` and `compact_all` can take long.

Run a whole read transaction, including its scan, on a blocking thread, and hand
the rows back through a bounded channel. A slow receiver then slows the scan:

```rust
let (rows, mut receiver) = tokio::sync::mpsc::channel(16);
let scan = tokio::task::spawn_blocking(move || {
    let read = engine.begin_tx(family, TransactionMode::ReadOnly)?;
    read.try_fold_scan(&query, 0_u64, |sent, key, value| -> MidgeResult<_> {
        let row = (Bytes::copy_from_slice(key), Bytes::copy_from_slice(value));
        Ok(match rows.blocking_send(row) {
            Ok(()) => ControlFlow::Continue(sent + 1),
            Err(_) => ControlFlow::Break(sent),
        })
    })
});
```

Dropping or aborting the async task does not stop a blocking scan. Here the scan
ends with `ControlFlow::Break` at the next row once the receiver is gone. Check
the scan's own result too: an error also closes the channel, and the rows before
it are not the whole answer.

A commit needs no thread while it waits: `submit` it, and let `on_answer` wake
the task. The complete program is
[`async_callers.rs`](../../crates/midge/examples/async_callers.rs).

## Durability and cloud

Every commit chooses when its write becomes safe, with the same three options
on every storage. `WriteOptions::strict` returns when the write is safe: synced
on local storage, uploaded on cloud storage. `buffered` logs the write, which
becomes safe soon after. `best_effort` does not log it, so it becomes safe when
it is flushed. To pay the cloud wait only where it matters, commit with
`buffered` and pass the sequence that `commit` returns to
`Engine::wait_cloud_durable(sequence, timeout)` where the caller needs the
write to survive loss of the local cache; `Engine::cloud_durable_sequence`
reports the frontier directly. The frontier counts WAL records, so it says
nothing about a `best_effort` commit; a wait for such a commit ends after the
flush that covers it is published. Cloud provider
configuration is exposed through `CloudProviderConfig` and feature-specific
credential source types; see [cloud setup](../operations/cloud-setup.md).
Provider payloads are private-field typed configurations, so invalid
cross-provider credential combinations cannot be assembled through the public
API. `validate()` is side-effect-free; `preflight(CloudPreflightOptions)` is an
explicit read-only deployment check returning a serializable redacted report.

Cloud WAL recovery uses the catalog-authoritative, epoch-scoped layout described
in the [migration guide](../operations/migration-guide.md).
An older segment-only prefix is not opened or migrated automatically. Preserve
the old prefix, export it with a compatible binary, and import into a new prefix.

`on_lease_loss` registers a process-local notification for the transition to a
fenced writer. Begin orderly shutdown from the callback without blocking it;
cloud transactions become invalid: new transactions, point reads and scans
return `MidgeError::Fenced`, including the next advance of an iterator opened
before lease loss. Reads also check monotonic lease expiry before notification
and after blocking I/O. A successor may reclaim the predecessor's remote SSTs;
process-local snapshot pins do not retain them across takeover. Diagnostics and
shutdown remain available. Local and in-memory snapshot reads keep their existing
behavior. Shutdown timeouts bound the
caller's wait without releasing fencing ahead of still-running durability work.

## Errors and diagnostics

Operations return `MidgeResult<T>`. The public error variants include `Io`,
`NotFound`, `InvalidArgument`, `Corruption`, `NotSupported`, `RecoveryFailed`,
`WriteConflict`, `Timeout`, and resource/backpressure errors. Runtime,
recovery, read-amplification, storage-layout, and verification snapshots are
available through the methods documented on `Engine`. `Engine::metrics()`
returns a cloneable `EngineMetrics` facade, including
`get_runtime_metrics_with_timeout`; `Engine::storage_verifier()` returns a
`StorageVerifier` for online and offline integrity checks. The existing direct
`Engine` methods remain available.

For crash boundaries and recovery handling, use the [durability contract](transaction-durability-contract.md)
and [operator runbook](../operations/operator-runbook.md).

## Persisted compression

Current SST blocks use raw, LZ4, Zstd level 3, or Zstd level 9 encoding. Every
block has a mandatory checksummed trailer, and unknown or removed codec codes
are rejected without a raw-byte fallback. Compression is intentionally skipped
for inputs smaller than 256 bytes because framing and codec overhead dominate
at that size; this is a size policy, not a heuristic acceptance fast path.
