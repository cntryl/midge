# Performance tuning

Midge has no universal latency or throughput promise. Results depend on data,
hardware, workload, storage mode, cache warmth, compaction, and durability
policy. Measure the workload that matters and keep the command, features,
dataset, and variance with every result.

Start with `Goal::{Latency, Throughput, Economy}`, `MemoryBudget`, and
`WorkloadProfile`. Public overrides include memtable limits, transaction pool
size, block-cache policy, cloud write policy, storage I/O timeout, and
background compaction. Record the resolved options.

`sync`, `buffered`, and `best_effort` measure different durability contracts;
do not compare them as equivalent writes. A write stall or resource limit is a
signal to apply caller backpressure and inspect flush/compaction progress.

Use the registered `cntryl-stress` benches for comparisons, then confirm
important claims with end-to-end tests and restart/recovery checks. The
benchmark [contract](../development/benchmarks.md) describes the repository's
evidence requirements. Avoid turning one machine's timing into a product
guarantee.

## Memory budgets

`MemoryBudget::Auto` uses roughly half of the effective system limit. On Linux,
Midge reads the process's cgroup and its visible ancestors, then uses the lower
of the cgroup limit and host RAM. `MemoryBudget::Bytes` sets the engine's
admission ceiling directly.

Create a `SharedMemoryBudget::new(bytes)` and pass a clone to
`OpenOptionsBuilder::shared_memory_budget` for each engine in an embedding
process. The shared ceiling applies in addition to each engine's ceiling. Use
the application's allocation after allowing for its own memory and for storage
provider, allocator, and process overhead.

Cloud-backed engines can set a separate startup allowance with
`OpenOptionsBuilder::cloud_wal_recovery_memory_budget(bytes)`. Inspect the
resolved allowance with `OpenOptions::cloud_wal_recovery_memory_budget_bytes()`.
Omitting the override derives recovery sizing from the runtime options. With
the override, Midge sizes the WAL read window, decoder, pending transactions,
replay memtables and checkpoint workspace from the recovery allowance. Free
local space also limits checkpoint staging and transaction spool files.

The explicit allowance requires at least 4 MiB and must fit any configured
shared host ceiling. Midge publishes the replayed tail under the startup
writer's fence before admitting runtime operations. An insufficient allowance
returns a typed resource error while the existing recovery authority remains
available for a correctly sized retry. Startup and runtime reserve against
separate ledgers that share the same host ceiling when configured.

`Engine::metrics().cloud_wal_recovery_memory()` reports the effective recovery
limits and peak accounted bytes during startup. The peak includes conservative
reservations for read and decode workspace. On Linux, use the process cgroup's
`memory.peak` and `memory.events` to observe total memory and OOM events.

`Engine::metrics().get_runtime_metrics()` reports current and peak reservations
under `memory_budget`, including pending writes, memtables, WAL and flush
workspace, and compaction. Retired memtable bytes remain visible while snapshots
hold old generations. SST values can retain a decoded block after cache eviction.
Dropping a completed scan or an unused snapshot releases the work it still owns.
Consume large scans incrementally to release each row's backing buffer as you go.
Collecting or retaining rows can reach the read allowance and return a resource
limit.

On persistent engines, transactions can batch spill writes while the resident
transaction pool is occupied. Midge charges staging, run ownership, and reader
buffers to the engine memory ledger. `local_storage_budget` bounds temporary
spill files on local disks and includes them in the working-storage budget on
cloud engines.

For a finite ordered query on either persistent storage mode, open an
`Engine::open_ordered_scratch` writer with `OrderedScratchLimits`. Push the
encoded key and value for each record, then call `finish` and consume records
with `next_record`. The engine sorts keys bytewise and emits identical keys in
input order. Include any application tie-breaker in the encoded key.

```rust,ignore
let mut scratch = engine.open_ordered_scratch(cntryl_midge::OrderedScratchLimits {
    memory_bytes: 16 * 1024 * 1024,
    disk_bytes: 256 * 1024 * 1024,
})?;
for (key, value) in rows {
    scratch.push(&key, &value)?;
}
let mut ordered = scratch.finish()?;
while let Some(row) = ordered.next_record()? {
    consume(row.key(), row.value())?;
}
```

The memory limit covers records, sorting, and up to four run readers. The
disk limit includes the input and output runs that coexist during a merge.
Set `disk_bytes` to zero for a memory-only sort on a persistent engine. A
quota refusal ends that scratch owner. Keep `OrderedScratchRecord` values only
as long as needed because each retains its memory reservation. A cloned
cancellation handle from `cancellation_handle` can cancel the writer or reader
and waits for current scratch I/O to return. Scratch runs share the engine's
local spill allowance and are removed at exhaustion, on drop, or on cancellation.

### Metadata size in cloud storage

A cloud-backed engine uploads its metadata with every flush and compaction, and
reserves memory for the raw capture first: four times the encoded bytes plus a
small fixed allowance. A borrowed shape preflight then measures the real typed
manifest and intent workspace before decoding, and a cloud-chain publication
charges the exact changed payload separately. FORMAT 9 and FORMAT 10 use
their native shapes, so the limit is not a fixed wire-byte multiple.

Flush metadata uses the independently reserved flush allowance so retained
memtable bytes cannot deadlock the metadata mirror that releases them. Other
maintenance, including compaction at startup, uses the compaction pool, which is
20 percent of the memory budget and at most 256 MiB. The selected closure is
still limited to 64 MiB, but the exact typed workspace can be the tighter bound.

One SST takes about 300 bytes with 24-byte keys and 4.3 KiB with 1 KiB keys,
because its first and last key are part of the metadata. Long-key SST counts,
intent history and FORMAT 10 segment shapes can therefore have different limits
at the same encoded byte count.

The engine logs a warning when a publication needs more than half of the pool.
Act on it: above the limit every flush and compaction fails with
`ResourceLimit`, so nothing makes the metadata smaller. Set a larger target SST
size and compact, or reopen the database with a larger memory budget. A budget
above 1.25 GiB does not raise the compaction pool further.

## Build profile

The crate's `release` and `bench` profiles enable thin link-time optimization
and a single codegen unit. Downstream applications inherit their own profile,
so set the same in the application's `Cargo.toml` when measuring or deploying:

```toml
[profile.release]
lto = "thin"
codegen-units = 1
```

Keep `panic = "unwind"`. Midge isolates worker panics with `catch_unwind` on
the WAL fsync path, flush workers, compaction workers, and runtime shutdown so
a panic fences the writer instead of aborting the process; `panic = "abort"`
removes that isolation.

A process has exactly one global allocator, and the binary owns it, so the
library installs none. The optional `alloc-mimalloc` feature installs
`mimalloc` in the `midge` command-line binary only. An application that embeds
Midge chooses its own allocator in its binary crate:

```rust
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;
```

Measure against the system allocator on the workload that matters before
adopting it; on the Tier 1 and YCSB A rows the result is mixed, not a uniform
win.

## Read memory

SST reads work in a read pool: what the memory budget leaves after two
memtables, the transaction pool and the compaction pool. A quarter of the pool
is the share for file metadata, the rest is the share for data blocks, and
cached blocks may fill half of that second share. Every byte is charged before
it is allocated.

A read that finds its share full first drops idle memory: cached blocks for a
data block, unused open readers for file metadata. If that is not enough, it
uses the rest of the read pool, and then idle foreground memory of the engine.
This last step is bounded by the memory budget and stops while less than an
eighth of the foreground memory is free, which leaves room for writers. It lets
a value of several MiB be read although its stored and its decoded form
together exceed the read pool. A block read in borrowed memory is not cached,
so frequent reads of such values need a larger memory budget.

The filter and the lookup indexes of a file only save time. When they do not fit
the share for file metadata, the file is read without them, which costs extra
block reads for each lookup. The block index and the range deletes of a file are
always loaded; a file whose range deletes need more than the read pool is opened
again for each read. To avoid both, compaction starts a new file, and a memtable
with many range deletes is flushed early, when the metadata of one file reaches
about a quarter of that share. A database that was written with much more memory
can still hold larger files until compaction rewrites them.

A read never waits for memory. It fails with `ResourceLimit` when the bytes do
not fit even without idle memory, for example while writers and compaction use
the whole budget, or when a database is reopened with a budget that is too
small for its largest value. The first case passes, and the read can be
repeated. The second needs a larger budget; no data is lost.

## File handles

Each cached SST reader holds one open file descriptor for its lifetime. The
reader cache is bounded in bytes, not in readers: it keeps reader metadata
within a quarter of the SST read allowance and evicts idle readers only when that
budget is exhausted, so the number of cached readers, and therefore of open
descriptors, is that budget divided by a reader's metadata reservation (about
1 KiB for a small SST, more for large indexes). Readers evicted while a read or
scan still references them keep their descriptor until it finishes, and
compaction opens its own readers outside the cache. Add the WAL, manifest, and
lease handles, and keep the process `ulimit -n` above that total for the live
SST inventory; a descriptor shortage surfaces as an I/O error on reader open.
