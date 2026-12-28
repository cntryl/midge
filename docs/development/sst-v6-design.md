# Midge SST V6 design proposal

## Decision

Use the last format break to bound the cost of opening large SSTs and reading small values. Keep one immutable object per SST, one sequential writer and independently checksummed data pages. Put a compact root at the end of the file. Partition the point index and Bloom filters together. Give range deletions their own ordered index. Preserve V5 entry semantics inside the pages.

Use 32 KiB decoded pages as the general-purpose starting point. Keep 8, 16 and 64 KiB options and combine adjacent pages for roughly 64 KiB initial sequential reads. Freeze the page encoding independently of those tuning choices. The [point comparison](#measured-point-layout) supports the routing design and narrows the page-size choice. A production format decision still needs full writer, range, cloud and recovery evidence.

The primary inputs are Midge's short point reads, historical snapshots, short ordered scans, compaction, cold cloud reads and bounded recovery. The goal is fewer bytes fetched, decoded and retained per useful result at a given request count.

## What V5 already does well

- The [writer](../../crates/table/src/sst/fs/factory_io/pipeline.rs) emits sorted points, range tombstones, optional trie, block Bloom filters, metadata, sparse index and an [84-byte footer](../../crates/table/src/sst/types.rs). Both streaming and buffered writes use this pipeline.
- [Entries](../../crates/table/src/sst/encoding.rs) use canonical varint lengths, prefix compression, a fixed 64-bit sequence, flags and an optional 64-bit expiration. The [restart directory](../../crates/table/src/sst/data_block.rs) starts a new interval every 16 entries and marks continued key runs.
- [Point reads](../../crates/table/src/sst/fs/reader_io/state.rs) seek a restart and stop after the first visible version once lower sequences cannot change it. Reverse scans decode individual intervals. Keep these properties.
- [Reader open](../../crates/table/src/sst/fs/reader_io/io.rs) loads the range tombstones and validates the entire sparse index. [Budgeted readers](../../crates/table/src/sst/fs/reader_io/mod.rs) can then load the index for retention and optional accelerators. A prior [optimization](../../crates/table/src/sst/fs/reader_io/block_index.rs) already removed per-key heap allocations from the decoded sparse index.
- [Remote reads](../../crates/storage/src/remote_sst.rs) with a configured block cache prefetch the last 64 KiB. That can cover every metadata block on a small table. The provider identity remains pinned. Pages have to work with this existing optimization and with the cache disabled.
- The [engine](../../crates/midge/src/config.rs) currently targets 64 KiB data blocks. [Compaction](../../crates/midge/src/compaction/config.rs) has a nominal 256 MiB SST target and 64 MiB memory limit. Actual output partitions may be smaller. Size the metadata path for both tiny flushes and large tables.

The expensive case is a cold lookup into a large table. A point can require a full sparse index, table-wide Bloom storage and all range tombstones to find one data block. The index also uses first keys and can include a predecessor block when the key crosses a block boundary. A large table should need only the metadata relevant to the requested key.

## Physical order

```text
low offset                                                     end of file
┌─────────────┬──────────────┬─────────────────┬──────────────────┬────────┐
│ Point pages │ Range pages  │ Index partitions│ Roots and props  │ Footer │
│ sorted rows │ exact deletes│ point + range   │ contiguous tail  │ 96 B   │
└─────────────┴──────────────┴─────────────────┴──────────────────┴────────┘
```

Write the point and range pages in key order. Then write the index partitions, then the roots and properties, then the footer. Offsets are absolute file offsets. Keep ordinary frames byte-packed. A sequential read can combine adjacent page handles without padding every page to a physical sector.

**Small file.** The root can hold the same leaf representation inline when the complete metadata suffix fits in 64 KiB. Skip a separate metadata fetch. A point-only file has no range tree. A range-only file has no point tree. Empty tables are invalid.

**Large file.** Keep the point and range roots and the properties together at the end. Put leaf frames immediately before them. A root entry selects one leaf. A decoded leaf targets 32 KiB and splits earlier for long keys or dense filters. For exceptional roots, permit an extra directory level with the same checked framing. Enforce a maximum depth and a maximum total metadata extent. Reject output that cannot fit before publication. Never truncate a user key to satisfy a target.

**Construction.** Stream each frame to the existing writer sink. Accumulate the current leaf only. When it fills, spool its encoded bytes and relative location into accounted scratch. At finish, append the spooled partitions and adjust the root handles once. Account for the scratch, output, compression workspace, root construction and any verification copy together. A failed write leaves the old manifest selected. No backpatching or second durable object is required.

## Wire contract

All fixed-width integers use little endian. Handle sizes include framing. Offsets and lengths are unsigned 64-bit values. A decoder must check addition, conversion, extent and allocation limits before reading or allocating.

### Frame

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | 4 | Stored payload length |
| 4 | 4 | Exact decoded length |
| 8 | 1 | Block kind |
| 9 | 1 | Codec |
| 10 | 2 | Flags, initially zero |
| 12 | 4 | File-local frame ordinal |
| 16 | Variable | Payload |
| After payload | 4 | CRC32C over header and stored payload |

Total overhead is 20 bytes. V5 uses a 4-byte length and 5-byte trailer. The extra 11 bytes buy explicit allocation bounds, block type and ordinal. At 32 KiB this adds about 0.034% of the page size. Use the existing raw, LZ4, Zstd-3 and Zstd-9 algorithms with one codec identifier per frame. Define exact raw and compressed payloads in the V6 specification. Require the checked codec to produce exactly the declared length. Keep the existing 64 MiB maximum decoded extent and preflight single-entry limits.

### Footer

| Offset | Bytes | Field |
|---:|---:|---|
| 0 | 4 | Required feature flags |
| 4 | 4 | Reserved, must be zero |
| 8 | 8 | Exact file length |
| 16 | 16 | Point root handle or zero |
| 32 | 16 | Range root handle or zero |
| 48 | 16 | Properties handle |
| 64 | 16 | Immutable table ID |
| 80 | 8 | V6-specific magic |
| 88 | 2 | Layout version |
| 90 | 2 | Footer size, 96 |
| 92 | 4 | CRC32C over bytes 0 through 91 |

The last 16 bytes locate a V6 or later footer. Select the decoder using the manifest's recorded table format and cross-check the matching footer. For V5 use its original 84-byte footer. Validate magic, size, version and checksum before consuming handles. Unknown required features fail with a compatibility error. Broken checksums, duplicate required blocks, overlaps and invalid offsets fail as corruption.

Properties carry the family ID, complete binary bounds, point and range counts, minimum and maximum sequence, earliest expiration, codec and page statistics. Bind the table ID, exact length and content identity to the published manifest entry. Preserve the provider version pin and the existing verification path. A table ID alone does not prove content identity.

### Directory and leaf payloads

Use the same directory encoding for point and range trees. Each directory frame begins with a 16-byte header containing four little-endian `u32` fields in order. They are tree depth, record count, record bytes and filter bytes. The record area follows, then the filter area, then one `u32` offset per record relative to the record area. The offset array ends at the exact decoded length. Depth zero means a leaf. An internal node has zero filter bytes. Counts, offsets and record sizes must agree before a binary search can use the directory.

| Record | Fields in order |
|---|---|
| Point directory | Upper internal fence, child handle, child ordinal |
| Point leaf | Upper internal fence, data handle, data ordinal, filter offset and length, boundary flags |
| Range directory | First start, maximum end, minimum and maximum sequence, child handle, child ordinal |
| Range leaf | First start, maximum end, minimum and maximum sequence, range-page handle, range-page ordinal |

Use canonical varint lengths for binary keys, a fixed `u64` sequence for internal fences, `u64` offset and length for handles, `u32` ordinals and filter extents relative to the filter area, and one byte for boundary flags. Prefix-code the point fence key inside a leaf, with independent restart keys every 16 records. A binary search can resolve a probed key from at most one restart interval. A root uses independent full fences for direct lookup. For a small file the root itself has depth zero.

The filter area stores one serialized per-page Bloom filter per nonempty point page. A zero length explicitly disables a filter. Validate the slice and association with its page before use. Preserve the current hash algorithm and seed pair in the initial candidate. The file format must assign stable IDs to every codec and block kind before any version is published.

## Point lookup and ordering

Keep the existing row encoding until a controlled comparison proves a better one. A row remains a binary user key, sequence, kind, optional expiration and value. Keep point deletions and expired entries in the same ordering as live values. An expired winning version hides older values.

Use inclusive upper fences in internal order, with user keys ascending and sequences descending. A point search seeks the first fence at or after the requested pair `(key, snapshot_sequence)`. A page with a final version newer than the snapshot can be skipped without scanning every version of that key. Fences must cover all entries, including a run split across pages or leaves. Equal sequence duplicates at a boundary require checking adjacent pages for agreement before returning. The first page whose fence brackets the query can still end in a different user key. Verify the actual key before returning.

A leaf entry contains the full upper fence, the page handle, filter slice offset and size, and flags for boundary continuation. A gap can be rejected by a negative Bloom result. Never use a truncated separator unless a writer and verifier can prove both sides of the cut. An exceptionally large key can use a dedicated bounded leaf and an exact fence reference. The directory uses a conservative prefix until the full fence is read. Include the full reference in the same integrity and allocation checks as ordinary handles.

The ordinary lookup is:

1. Apply manifest range and sequence pruning.
2. Load the footer and root from one contiguous tail range. Reuse a previously validated root by immutable identity.
3. Resolve the relevant point leaf. Test the Bloom filter against the complete user key. A definite negative suppresses the point page only.
4. Read and decode the page if needed. Find the first visible version and resolve any equal-sequence continuation.
5. Independently find the newest covering range deletion visible at that snapshot. Apply Midge's existing winner and TTL rules.

Use one Bloom filter per page, packed into the same partition as its routing entries. Include deleted keys and all retained versions. Deduplicate repeated user keys within a page before sizing. Keep the current 0.1% target as a comparison point. A missing optional filter permits a normal read. Corrupt filter bytes fail verification. Never use a negative answer from an unvalidated filter. Keep the trie out of the initial candidate. It currently supplements the sparse index, so removing it saves duplicate routing metadata and a second decoder. Reintroduce a prefix accelerator only if it earns a measured gain on skewed keys.

Do not store large values in another durable file. A value that exceeds the target page size can occupy a dedicated page within the existing admission ceiling. For key-heavy scans, compare an independently addressable value region inside the same extent as a separate experiment. That variant earns adoption only if it improves the overall mix after charging the second read and cache entry for a point hit.

## Range deletes and scans

Keep range tombstones separate from point pages. Sort by start key and preserve each exact exclusive end and sequence. Each range leaf and directory child carries its minimum start, maximum end and sequence bounds. A query can skip a child if its first start is greater than the key, its maximum end is at or below the key, or all its deletions are newer than the snapshot. An interval can overlap several point partitions. A point Bloom miss never removes the need to check it.

Use bounded traversal of the overlapping range pages. A heavily nested workload may require several pages. Do not materialize every pair of overlapping fragments during open. Preserve a streaming raw range cursor for compaction, verification and forward or reverse scan reduction. Make all index summaries conservative and verify them against the decoded ranges before publication. Validate exact coverage during an offline verification pass.

Read adjacent point frames together when a scan needs them. Start with a 64 KiB read window, adjust to observed sequential consumption and charge retained bytes to the scan budget. Reverse iteration uses the restart directory and the same bounded windows. A limited scan should avoid reading an entire table or constructing a full-table key arena. Keep the existing cache bypass for compaction and long scans. Cap the number of simultaneously leased partitions per cursor.

## Size model and request budget

The sizing model assumes 16 MiB of decoded point data, 128 bytes per encoded row, 16-byte fence keys, one version per key and no range deletions. That gives 131,072 rows. The model excludes compression and page boundary slack.

| Quantity | V5 at 64 KiB | Candidate at 32 KiB |
|---|---:|---:|
| Data pages | 256 | 512 |
| Approximate rows per page | 512 | 256 |
| Data framing bytes | 2,304 | 10,240 |
| Bloom vector bytes at 14.4 bits per key | 235,930 | 235,930 |
| Data bytes decoded for a single ordinary cold hit | Up to 64 KiB | Up to 32 KiB |

The V5 sparse index uses 20 fixed bytes plus each key, or about 9 KiB in this example. The Bloom vector alone exceeds the 64 KiB prefetch window. A V6 leaf holding 48 pages covers roughly 1.5 MiB of decoded data and 12,288 keys. Its Bloom vector is about 21.6 KiB. A 32 KiB decoded leaf target leaves room for its route entries and restart directory. The actual page count per leaf must follow measured encoded sizes.

The candidate adds 7,936 bytes of data framing in this example, about 0.047% of 16 MiB. It also increases the number of filter headers, fences and restart directories. Measure those costs separately. Halving the uncompressed page target sets a bound on ordinary data-page work. Latency and provider traffic also depend on metadata fetches, compression and cache state.

| Point-only case | Target data range reads after acquiring object identity |
|---|---|
| Cold small table, negative filter | One tail range |
| Cold small table, hit | Tail plus one page |
| Cold large table, negative filter | Tail plus at most one ordinary leaf |
| Cold large table, hit | Tail, one ordinary leaf and one page |
| Warm route and filter, negative | Zero |
| Warm route and filter, hit | At most one page on a data-cache miss |

These are per-SST targets. Track HEAD operations separately. Exceptional long keys, duplicate sequence boundaries, optional extra directory depth and range deletes have separate budgets. If the tail read already includes a needed leaf or the data page, reuse that byte range. Do not fetch an extra slab on every random miss. An object store with no local cache can still use a short-lived reader-owned tail buffer.

## Compatibility and failure policy

Use a new database format gate for any V6 writer. The existing FORMAT 9 and 10 contracts require SST V5. An older binary must refuse the database before it can modify recovery state, including during provider-backed startup. A newer reader can support both table layouts in the new database format so that normal compaction replaces V5 tables over time. Persist each table's format and exact identity with the manifest edit. Never infer format from a filename or retry a rejected V6 block as V5.

1. Ship the reader and verification support first. Keep new writes on V5 until an explicit migration chooses the new database format.
2. Capture a verified rollback point. Test the new reader on the published historical fixtures. Acquire writer authority and install the format gate before any V6 object is eligible for publication. Use a durable selector and a resumable cloud transition with a writer fence.
3. Publish V6 outputs through the existing flush and compaction intent protocol. A failed migration keeps the last proven state. A metadata-only move preserves the original table format and bytes.
4. After the gate changes, rollback uses the verified pre-upgrade backup or logical export and import. Reconcile later writes at the application boundary. Do not attempt an old-binary open on the upgraded store.

Verification must walk every referenced frame exactly once, validate extents and ordinal ordering, compare fences and summaries against the underlying records, and check filter membership for all stored keys. Detect unreferenced frames, aliasing, overlapping handles, truncated tails, decompression bombs, invalid restart chains and cross-file references. A published SST with incomplete proof stays unavailable. A bad compaction output can never authorize retiring its source.

## Decision before freezing the format

Run the same generated logical rows and API histories under V5 and V6. Hold compression policy, key distribution, SST output targets, cache budget, provider configuration, storage medium and concurrency constant. Include a V5 control with a smaller page size so the experiment can distinguish the value of partitioning from the value of smaller pages.

| Workload | Measure |
|---|---|
| Uniform and skewed point hits, misses and hot sets | Useful bytes, decoded bytes, page reads, tail and leaf requests, CPU per lookup, median and p99 |
| Snapshot reads through long single-key histories | Versions and pages touched per lookup, boundary duplicates, historical value correctness |
| Short forward and reverse scans, full scans, TTL and overlapping range deletes | Time to first result, throughput, excess bytes and maximum live memory |
| Flush and compaction with short and long keys, small and large values | Output bytes, peak scratch and resident memory, CPU, write throughput and stall time |
| Fresh local open, cold provider restart, cached remote reopen | Provider HEADs and range requests, transferred bytes, readiness time and peak memory |
| Mixed-format upgrade, crash, restore and rollback | Exact logical state, selected generation, durable frontiers and refusal by older binaries |

Suggested gates for the first evaluation:

- Zero differences against the ordered MVCC reference across point reads, ordered scans, compaction and reopen. Exercise empty keys, binary prefixes, all-ones keys, exact range endpoints, repeated sequence numbers, expiry equal to the read clock, range-only tables and maximum-size entries.
- Demonstrate that a normal large-table point lookup needs bounded metadata independent of total table size. With optional accelerators disabled and a tight shared metadata budget, either return the same result or report typed pressure without publishing partial state.
- Preserve one tail read on ordinary small tables. Target no more than one additional leaf on ordinary large-table point reads. Compare cold cloud p99 and request cost even when byte totals improve.
- Target at least 50% less decoded data on uniform small-value misses that reach a data page and on cold point hits. Require a repeatable improvement in the target workload and no material regression in scan throughput, flush throughput or p99 latency. Use a proposed 5% regression budget, with repeated paired runs and noisy cases marked inconclusive.
- Exercise every frame with truncation, bit flips, wrong type, duplicate ordinals, offset overflow, too-large decoded length, invalid fences and unsupported flags. Run the existing decoder fuzz targets with real writer-generated fixtures. Verify failed publication and crash recovery on both local and simulated cloud storage.
- Approve the breaking change only when V6 beats the best tuned V5 control and the migration rehearsal succeeds. A smaller V5 block already captures part of the opportunity without changing persisted bytes.

## Suggested implementation order

1. Characterize existing read amplification with the current public engine and table fixtures. Record where the reader opens an SST, where it spends bytes and how often it borrows metadata.
2. Implement the V6 envelope and strict dual readers against golden bytes. Keep version selection explicit.
3. Add bounded point partitions, then the ordered range index. Prove lookup, reverse scans, verification and compaction against the same reference model.
4. Add streaming write accounting and test the maximum-key and maximum-value cases. Exercise publication failure without deleting authoritative inputs.
5. Compare candidate geometries and complete the migration and rollback gates before committing to a write format.

The highest-value decision is the partitioned routing contract. Changing the default data-page size, compression level or Bloom budget can remain a tuning decision after the layout is stable.

## Measured point layout

Three local arm64 processes per tier used the same fixture, seven samples and two warmups. The trial copies the point data frames intact. It has its own 32-byte locator, no range deletions and no production properties. The proposed 96-byte footer, 20-byte frame and range index have separate costs. The trial keeps the leaves it touches in memory until reader close.

| Page target | V5 bytes | Trial bytes | V5 metadata bytes | Trial first hit | Trial after 32 probes | Pages for oldest version, V5 to trial |
|---:|---:|---:|---:|---:|---:|---:|
| 8 KiB | 8,029,128 | 8,026,724 | 134,852 | 25,560 | 132,448 | 114 to 1 |
| 16 KiB | 7,984,697 | 7,983,448 | 126,938 | 28,833 | 125,689 | 58 to 1 |
| 32 KiB | 7,945,319 | 7,944,909 | 123,527 | 31,126 | 122,672 | 29 to 1 |
| 64 KiB | 7,832,249 | 7,835,106 | 121,691 | 33,979 | 124,351 | 15 to 1 |

Each trial opened with 265 bytes of root and footer. The table counts unique on-disk bytes, including the root and footer. The 32 KiB case used 75% less metadata to reach the first key. By the 32nd dispersed probe it had loaded every partition. This is a reason to charge and evict leaves independently. The total file grew by 1.44% from 64 KiB V5 to the 32 KiB trial. The trial excludes properties, so the final layout needs a new file-size measurement.

The three Tier 2 comparisons below are paired within each process. Each lookup for the first hit and oldest snapshot includes reader open. Each mixed batch opens once for 32 lookups, half hits. Engine data caching is off and the local OS cache can be warm.

| 32 KiB comparison | Process 1 | Process 2 | Process 3 |
|---|---:|---:|---:|
| First hit, V5 to trial, thousands/s | 10.14 to 26.42 | 16.64 to 42.25 | 16.73 to 42.49 |
| Mixed, V5 to trial, thousands/s | 131.53 to 156.22 | 221.12 to 266.51 | 220.42 to 261.66 |
| Oldest snapshot, V5 to trial, thousands/s | 1.60 to 32.79 | 2.69 to 54.64 | 2.68 to 53.78 |
| Full V5 scan, 64 to 32 KiB, millions of rows/s | 6.19 to 6.21 | 9.85 to 9.76 | 9.66 to 9.70 |
| Short V5 scan, 64 to 32 KiB, millions of rows/s | 0.532 to 1.07 | 0.848 to 1.68 | 0.831 to 1.65 |

The first process ran more slowly. Use the within-process ratios. All 32 KiB rows passed the Tier 2 variance check in all three processes. The 32 KiB trial delivered 2.54–2.61× the first-hit rate and 18.7–20.5% more mixed lookups than V5 at 32 KiB. The oldest snapshot gained 20.1–20.5× on the deliberately deep version history. The 64 KiB mixed result ranged from a 4.2% loss to a 0.5% gain. The ordinary mixed workload benefits from geometry as well as routing.

The 8 KiB control was fastest on short scans and gave up about 10–13% on full scans against 64 KiB. The 16 KiB control gave up about 2–8% on full scans. The 32 KiB control stayed within 1% in each process and roughly doubled short scan throughput. This favors 32 KiB as the general-purpose starting point. Keep 8 and 16 KiB available for short scans and point-heavy files. The 16 KiB trial had a noisy first-hit result in the first process, so its first-hit speed remains inconclusive.

The [fixture](../../crates/table/benches/sst_layout/mod.rs) uses 65,536 distinct 16-byte keys, one additional key with 8,192 versions and seeded 100-byte values. The [trial](../../crates/table/src/sst/fs/reader_io/point_layout.rs) uses production V5 page framing, cache, restart decoding and version resolution. Its 32 KiB leaf target is approximate. The [benchmark guide](benchmarks.md#sst-point-layout) has the commands. The benchmark writes the Tier 2 reports to `crates/table/target/stress/tier2-subsystem-sst-layout/`.

## Warm point lookups

The Tier 1 runs measured cached data pages. Reports are written to `crates/table/target/stress/tier1-hotpath-sst-layout/`. The harness asserted zero additional cache misses during timing. Every geometry had at least one noisy process. The following paired results are diagnostic. An asterisk marks a pair with at least one noisy row.

| 32 KiB comparison | Process 1 | Process 2 | Process 3 |
|---|---:|---:|---:|
| Mixed, V5 to trial, ns/lookup | 520 to 442* | 352 to 284 | 531 to 427 |
| Oldest, V5 to trial, µs/lookup | 268.79 to 4.78* | 181.53 to 3.28 | 256.19 to 4.68 |

The two cleaner processes agree on direction. The three-process warm timing decision remains inconclusive. The page-count reduction is deterministic. It comes from sequence-aware upper fences, which skip whole pages of newer versions even when the data is resident. A reader still has to search within the selected page. The oldest-version workload is a stress case for this property.

A production prototype should include the properties, range routing, bounded leaf eviction and full verification before repeating these comparisons. Separately measure the cost of internal fences on a single flat index. That control can distinguish the gains of better version selection from those of loading fewer metadata bytes.
