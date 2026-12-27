# Beam of Light

An independent Rust workspace for testing read-driven placement. The library
uses immutable local files behind a simulated object store. Only the tests and
benchmark depend on Midge, pinned to `eaf30c8d5aba7ab8c067d200bd2f07e97b14cebd`.

Run from `research/hsse`.

```sh
cargo test --locked
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings -D clippy::pedantic
STRESS_PROFILE=smoke STRESS_FILTER=beam_of_light STRESS_TIMEOUT_SECS=900 STRESS_NO_PROGRESS_TIMEOUT_SECS=240 STRESS_OUTPUT_DIR=target/beam cargo bench --locked --bench beam
STRESS_PROFILE=smoke STRESS_SAMPLES=5 STRESS_FILTER=placement_overlap STRESS_TIMEOUT_SECS=900 STRESS_NO_PROGRESS_TIMEOUT_SECS=240 STRESS_OUTPUT_DIR=target/overlap cargo bench --locked --bench beam
```

The first command for `beam` runs one complete campaign. The second runs
the placement experiment five times. Each stress sample rebuilds every
history. The artifacts include measurements for each workload and arm.

## Storage and placement

A batch publishes one directory after all its immutable objects have been
written. Each strip has a CRC32C, key bounds, version bounds and an object
identity, offset and length. The ordered directory maps keys to versioned
strip slots. A snapshot pins its directory and files and fixes the time used
for TTL resolution. A failed publication leaves the prior directory visible.
The simulator accounts for bytes written before the failure.

A group is one record key. A successful application query adds one observation
per distinct key touched. The 1,024-lane Gold code uses the ERF degree-ten
sequence pair, with 1,023 signed chips and one zero lane. The seed and page
ordinal determine the shifts. The 96-page window fits in signed byte lanes.
Retirement subtracts the original chips. The exact control uses a bit per
active page and intersects the two groups' bitsets. Fixed placement uses
key order. All three retain the same observation window.

Compaction packs a partition around its highest-frequency remaining key,
then takes positive matches in descending affinity order with key-order
ties. Unobserved keys use key order. The 64 KiB limit includes each strip's
checksum. A larger record gets its own strip. A strip with the same ordered
members and source generations can be reused by reference.

Single placement rearranges authoritative records. Dual placement keeps
authoritative keys in order within each partition and adds at most one copy
per observed key. A copy carries the originating record sequence. A point
write or covering range delete invalidates affected copies in the new view.
The optical router checks the count, sum and sum of squares of covering strip
IDs. Zero count certifies an empty range. For a positive count, the identity
`count * sum_of_squares == sum * sum` proves a common ID. Overflow, stale
copies, overlapping versions and range tombstones use the authoritative
merge. Fetched records must match the expected key and generation.

## Histories

- **Fitz** uses 32 streams of 64 events. Even streams have inline 256-byte
  payloads and odd streams use separate 17 KiB blobs. Resource, area, realm
  and global indexes lead to the event and, when needed, the blob. Training
  uses only resource reads on streams 0–23. The 512 held-out pages include
  one- and three-event reads at offset 31 in all four scopes, plus sequential
  eight-event pages across all streams.
- **Cassie** uses 100,000 rows, 16 titles and 5,000-row projection batches.
  Each batch atomically updates rows, title indexes and the checkpoint.
  Training favors titles 0–2. The 282 held-out queries include points,
  bounded ordered scans, indexed equality with row fetches, a full count
  and a checkpoint. The mix favors titles 8–11 and covers all 16. Updates
  move 1,000 distinct rows, then 4,000 more, for cumulative 1% and 5% stages.
  Each refresh uses the original field. Placement stays frozen while serving
  held-out queries.

## Measurement

The campaign compares complete application results, including row order and
payloads, with Midge. Any mismatch fails the benchmark. The Midge provider is
the eager object simulator with cloud-strict transactions. Its request totals
are checked against the provider meter. Each stage starts
with a fresh Midge cache path. HSSE clears its shared cache before each router
and uses the same block-cache byte allowance. A warm pass repeats the cold
pass immediately. The common heap ceiling is 512 MiB. The field gets up to
half of that budget. Peak heap measures the benchmark process, including the
simulator, reference answers and transient allocations.

Requests include HEADs, whole-object GETs and range GETs. Retries count as
additional attempts. The simulated latency is serial request service at 1 ms
per attempt plus 10 ns per returned byte. The reported p95 is the nearest
rank across application queries. A cache hit with no remote work has zero
simulated latency. The stress framework also records elapsed host time.

Total writes include construction, metadata, compaction, duplicate copies,
refreshes and failed writes. Midge counts local file writes and remote PUT
payloads. Each stage charges the cumulative writes through that pass to its
own number of correct held-out answers. Only those answers count toward the
denominator. The two routers use the same published files.

A passing arm must halve request count, reduce p95 by at least 30% and avoid
increasing writes per useful read on both workloads, including every update
stage. Cold and warm are evaluated separately. A zero baseline cannot show
a positive reduction. The dual crossover estimates how many reads of the
measured mix would save enough fetched bytes to offset extra writes compared
with the corresponding single placement. When dual already writes fewer bytes
but fetches more, `last_break_even_read` reports the last read at which dual
still uses fewer or equal total bytes. A value of -1 means no finite boundary.
Live provider timing and crash recovery are separate experiments.

## Simulation results

The complete campaign checked 32,592 held-out HSSE answers against Midge
across 104 measurements. All matched. Peak heap reached 356,314,902 bytes
under the 512 MiB ceiling. The clean campaign recorded zero retries and
zero failed writes. The fault tests exercise both counters separately.

Every arm cleared the warm thresholds. No arm cleared the cold thresholds
on both workloads. The figures below use the final smoke sample, with a
241,591,911-byte block-cache allowance. The stress framework flags one
sample as insufficient for stable host throughput estimates. The p95 values
here are calculated from simulated requests and bytes.

### Cold passes

Fixed single-copy placement had the lowest request count and write cost
on both workloads. It cut Fitz requests by 59.0% and p95 by 24.3%.
Cassie request reductions were 14.4%, 39.6% and 49.9% at the three stages.

| Workload | Engine | HEAD | GET | p95 (ms) | Fetched (MB) | Peak heap (MiB) | Written (bytes/read) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fitz | Midge | 515 | 382 | 5.575 | 18.362 | 90.6 | 229,587 |
| Fitz | Fixed single | 0 | 368 | 4.220 | 18.295 | 52.5 | 42,516 |
| Cassie 0% | Midge | 154 | 304 | 2.381 | 18.582 | 127.5 | 475,167 |
| Cassie 0% | Fixed single | 0 | 392 | 0 | 19.670 | 229.1 | 233,138 |
| Cassie 1% | Midge | 310 | 339 | 4.298 | 18.852 | 136.5 | 545,705 |
| Cassie 1% | Fixed single | 0 | 392 | 0 | 19.687 | 263.9 | 333,118 |
| Cassie 5% | Midge | 462 | 321 | 5.414 | 19.645 | 172.7 | 631,091 |
| Cassie 5% | Fixed single | 0 | 392 | 0 | 19.757 | 265.8 | 437,183 |

The Cassie pass starts cold. Earlier queries fill the cache, so at least
95% of fixed single-copy queries require zero remote calls. The remaining
queries account for the 392 GETs.

### Warm passes

Every HSSE arm served the entire second pass from cache, with zero requests,
zero fetched bytes and zero simulated p95. Fixed single-copy writes and
peak heap matched its cold rows. Midge continued to issue HEADs, which
accounted for most of the warm request difference.

| Workload | Midge HEAD | Midge GET | p95 (ms) | Fetched (bytes) | Peak heap (MiB) | Written (bytes/read) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Fitz | 514 | 27 | 1 | 11,984 | 90.6 | 229,588 |
| Cassie 0% | 155 | 26 | 1 | 11,793 | 127.5 | 475,168 |
| Cassie 1% | 306 | 0 | 2 | 0 | 136.6 | 545,705 |
| Cassie 5% | 461 | 34 | 3 | 22,542 | 172.7 | 631,092 |

### Placement and routing

Cold request counts for each Cassie arm were identical across all three
update stages. Gold used fewer requests than exact co-access on both
single-copy workloads. Both learners increased requests over fixed single
placement. The optical router changed request counts only on dual layouts,
where the read copies added GETs.

| Layout | Learner | Fitz directory | Fitz optical | Cassie directory | Cassie optical |
| --- | --- | ---: | ---: | ---: | ---: |
| Single | Fixed | 368 | 368 | 392 | 392 |
| Single | Exact | 404 | 404 | 609 | 609 |
| Single | Gold | 399 | 399 | 407 | 407 |
| Dual | Fixed | 368 | 404 | 392 | 588 |
| Dual | Exact | 368 | 452 | 392 | 1,000 |
| Dual | Gold | 368 | 447 | 392 | 796 |

Fixed dual placement wrote more and saved no fetched bytes, so it had no
break-even volume. Adaptive dual placement preserved enough authoritative
strips to write fewer bytes than adaptive single placement. In the cold
optical passes it fetched more bytes, so the crossover ran in the opposite
direction. The table gives the last useful read where dual still offsets
the extra fetched bytes at the measured average per query.

| Learner | Fitz | Cassie 0% | Cassie 1% | Cassie 5% |
| --- | ---: | ---: | ---: | ---: |
| Exact | 321 | 1,044 | 849 | 529 |
| Gold | 262 | 1,046 | 855 | 533 |

The full per-arm measurements are in `target/beam/beam/latest.json`.

## Training overlap

The follow-up experiment uses the original datasets at 0% churn, a single
authoritative copy and the plain directory. Each learner builds its layout
once. The layout stays frozen across all five mixes. Each application query
starts with an empty shared cache and can reuse fetched strips within that
query. The same 512 MiB memory ceiling and 241,591,911-byte cache allowance
apply to every arm. A pinned local Midge transaction supplies the expected
ordered results for training and evaluation.

Overlap is the share of held-out queries whose keys were all observed
during training. The remaining queries touch disjoint keys. The paired
queries have equal result sizes and different bounds from training.

- **Fitz** trains on four eight-event pages per stream across 24 streams.
  The 96 held-out pages each read three events inside a trained page or
  at the corresponding position in the unseen second half of the stream.
- **Cassie** trains on full equality queries for titles 0–3. Each of the
  16 held-out queries reads a bounded interval of 1,536 indexed rows,
  using either a trained title or its counterpart among titles 8–11.
  Each interval spans 48 partitions.

The fraction of matched pages rotates across offsets and titles so each
mix keeps the same distribution of payload sizes and row intervals. The
five samples matched on requests, bytes, simulated p95 and break-even
volume. All 8,400 held-out answers matched Midge. Peak process heap was
225,735,406 bytes. The full per-arm measurements are in
`target/overlap/beam/latest.json`.

### Requests per application query

| Observed share | Fitz fixed | Fitz exact | Fitz Gold | Cassie fixed | Cassie exact | Cassie Gold |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 0% | 1.750 | 2.000 | 1.938 | 96 | 96 | 96 |
| 25% | 1.750 | 1.875 | 1.833 | 96 | 84 | 84 |
| 50% | 1.750 | 1.750 | 1.729 | 96 | 72 | 72 |
| 75% | 1.750 | 1.625 | 1.635 | 96 | 60 | 60 |
| 100% | 1.750 | 1.500 | 1.521 | 96 | 48 | 48 |

At full overlap, Cassie's learned layouts fetched one strip per partition
for a title's index and rows together. Fixed placement fetched two. Both
learners cut requests by 50%, fetched bytes by 75% and simulated p95 from
144.66 to 79.46 ms. With even a quarter of the queries on unseen titles,
the p95 remained 138.58 ms. Gold and exact counts tied throughout.

On Fitz, Gold first saved requests at 50% overlap, with two fewer calls
over 96 pages. Exact tied key order there and first beat it at 75%. At
full overlap, exact cut requests by 14.3% and p95 from 4.63 to 3.10 ms.
The 17 KiB blobs limit a strip to three such payloads, so even a three-event
page can straddle strips.

### Added writes and break-even volume

Learning increased construction and compaction writes by 18.22 MB on
Cassie and by 6.31–6.62 MB on Fitz. The table uses the measured byte
savings per cold query to estimate how many queries would offset those
writes. It assumes a fixed read mix and no additional refresh. The
original write-per-read criterion still charges every byte written.

| Observed share | Fitz exact | Fitz Gold | Cassie exact and Gold |
| ---: | ---: | ---: | ---: |
| 0% | Never | Never | 31 |
| 25% | Never | 7,100 | 14 |
| 50% | 912 | 825 | 9 |
| 75% | 429 | 444 | 7 |
| 100% | 280 | 292 | 6 |

At zero overlap, Cassie still fetched fewer bytes because its unseen
queries touched smaller strips. On Fitz, the extra writes paid back only
at higher read volumes than the 96 pages in a pass.
