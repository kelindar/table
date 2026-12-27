# Table workload baseline

Run `./bench/baseline.sh` from the repository root. Add `--full` for the million-row workloads, 10,000 handles and 10,000 pins. The script prints a temporary directory containing Go benchmark output for each workload. Compare matching files with `benchstat`. Keep the fixture size, iteration count, machine and Go version fixed. Repeat large runs before treating a timing change as a regression.

For a single experiment, for example a point update on a large checkpoint, run

```sh
TABLE_BENCH_ROWS=1000000 TABLE_BENCH_CHANGES=1 GOMAXPROCS=4 \
  go test -run '^$' -bench '^BenchmarkCatalog$' -benchtime=1x -benchmem .
```

## Measurements

Production code at `bf74df4`, Go 1.27.5, Linux amd64, AMD EPYC 7763, four Go processors, 16 GiB memory limit. The mock S3 server runs in the benchmark process. Timings on this shared machine are directional. Some runs overlapped with verification. The second 1M fixture took 20.5 s to open versus 9.29 s for the first, with similar heap and object sizes. Object counts and payload sizes are more portable. They exclude HTTP framing, LIST response bodies, SDK probes and retries.

Small workloads report medians of three runs. Million-row catalog cases, tenant sweeps and pin histories ran once per size. SQL scale and vector search report the mean of three timed queries per case. MB and GB are decimal. Go's B/op counts cumulative allocations, including other goroutines.

### Catalog lifecycle

Each row has an ID, a short name and a numeric score. Ingestion includes flushing every 1,024 rows. Closing the writer builds the first checkpoint. Cold open uses a fresh store. Heap is the change in live Go heap across open after forced collections. Caches and mock storage can affect this estimate, especially at 1,000 rows.

| Rows | Ingest rows/s | First checkpoint | Cold open | Stored B/row | Heap B/row |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 65,734 | 21 ms | 5.1 ms | 41.9 | 554 |
| 100,000 | 46,480 | 3.91 s | 924 ms | 44.3 | 795 |
| 1,000,000 | 23,974 | 60.3 s | 9.29 s | 45.7 | 1,014 |

At one million rows, opening 45.7 MB took about 1.01 GB of additional live heap. The process peaked at 3.28 GiB across the whole lifecycle, including the server, checkpoint and verification.

### Sparse updates

After reopening, change scores at regular intervals in insertion order, flush, force one checkpoint, reopen again and check every edit. Rewrite bytes count checkpoint uploads alone. The last column divides all uploaded bytes by eight bytes per edited score. It is sensitive to the choice of logical value size.

| Rows | Edits | Flush bytes | Rewrite bytes | Checkpoint time | Write amplification |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 1 | 126 | 41,943 | 14.4 ms | 5,259× |
| 100,000 | 100 | 7,551 | 4,435,495 | 1.80 s | 5,554× |
| 1,000,000 | 1 | 126 | 1,433,396 | 785 ms | 179,190× |
| 1,000,000 | 1,000 | 75,052 | 45,733,264 | 31.8 s | 5,726× |

A single edit rewrote about 3% of the stored size. A thousand scattered edits rewrote roughly 100%. Forced compaction makes this a measure of checkpoint granularity. Automatic batching can spread that cost over many flushes.

### SQL and vectors

| Prepared SQL query | 100k rows | 1M rows | Allocated per query at 1M |
| --- | ---: | ---: | ---: |
| Sum scores | 140 ms | 694 ms | 68.5 KB |
| Count ten highest scores by threshold | 54.8 ms | 1.20 s | 2.3 KB |
| Order by name, limit one | 53.0 ms | 967 ms | 1.9 KB |
| Order by name, drain all names | 1.19 s | 11.86 s | 1.26 GB |

Full sort includes scanning and validating the ordered output through database/sql. Compare it with an unordered full drain to isolate sorting cost before changing the sorter. The existing warm 1,000-row lookup measured 677 ns native, 6.45 µs prepared and 8.16 µs unprepared.

Retrieving ten results from 1M packed VECTOR8(768) rows averaged 1.31 s and 56.1 MB allocated per query. The deterministic vectors repeat every 997 rows. Setup and packing are excluded. This measures exhaustive search with many ties. It says little about ranking quality on real embeddings.

### Writers and durability

The WAL benchmark uses concurrent callers on one store, 2,048 inserts per round and a flush at the end. Percentiles measure Insert alone. Throughput includes the flush and depends on local filesystem sync performance.

| Callers | Writes/s | p50 | p95 | p99 |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 146 | 2.45 ms | 22.8 ms | 67.2 ms |
| 8 | 1,704 | 2.61 ms | 14.3 ms | 32.8 ms |
| 32 | 9,131 | 2.82 ms | 6.98 ms | 21.6 ms |
| 128 | 15,395 | 6.98 ms | 15.1 ms | 18.9 ms |

With the default flush interval, waiting for durability took 101 ms for one write and 103 ms for 32 together. With uploads failing and the queue full, inserts returned backpressure. Heap above the initial level measured 10.0 MiB at saturation and 8.9 MiB at the end of rejection sampling. This case does not time recovery.

The replication benchmark splits 1,024 inserts across independent stores, publishes concurrently and then refreshes each writer in sequence. These totals cover just the refresh phase.

| Stores | Logical calls | Bytes read |
| ---: | ---: | ---: |
| 2 | 6 | 72,810 |
| 8 | 72 | 511,896 |
| 32 | 1,056 | 2,305,408 |

With one segment per writer, each store checks the checkpoint, lists segments and reads the other W−1 segments. That yields W(W+1) calls for a complete catch-up. This scaling depends on segment count and how often peers refresh.

### Quiet tables and version history

The maintenance benchmark creates 10,000 empty tables, hibernates 9,000 and keeps 1,000 resident at maximum poll backoff. It staggers polls and drives 60 passes manually. One serial pass averaged 81 ms, 16.67 GETs and 16.67 LISTs. The heap delta averaged 2.66 KB per handle, including mock schemas. This excludes the cost of resident rows and initial table discovery.

At five seconds per pass that implies 8.64 million GETs and as many LISTs per 30 days. With illustrative S3 Standard rates of $0.0004 and $0.005 per thousand respectively, the observed operations alone would cost **$46.66/month**. Missing-object checks can trigger extra LISTs inside the client. One extra LIST per poll adds $43.20. At a flat request price of zero, as on a request-inclusive Hetzner plan, the marginal request cost is zero. Both models exclude storage, transfer, subscriptions, writes, compaction and changes that reset backoff.

| Pins | Net retained B/pin | Uploaded B/pin | Read B/pin | Mean time |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 3.02 | 203 | 200 | 7.25 ms |
| 10,000 | 3.30 | 985 | 982 | 4.71 ms |

Each pin retained the same unchanged row. Both histories averaged about two GETs, two PUTs, one LIST and one DELETE per pin. The oldest and newest versions were reopened. Repeating identical state isolates index overhead. For edits between pins, retained shards and segments will also contribute.

### Latency under concurrent work

| Operation | p50 | p95 | p99 | p99.9 |
| --- | ---: | ---: | ---: | ---: |
| Read, 10k rows | 190 ns | 230 ns | 331 ns | 3.57 µs |
| Read during flush and checkpoint | 191 ns | 240 ns | 361 ns | 27.8 µs |
| Apply mutation, 100k rows | 912 ns | 1.14 µs | 2.15 µs | 648 µs |
| Apply during scan | 932 ns | 1.19 µs | 2.94 µs | 1.19 ms |

Reads use a reservoir of 32,768 samples. The background worker changes another row and completed two to three checkpoint cycles per run, including the final in-flight cycle. The writer benchmark times in-memory mutation under the table lock, excluding WAL and storage, and keeps the last 32,768 samples. The idle writer's p99.9 alone varied from 149 µs to 2.20 ms. Repeat on an isolated host before attributing the extreme tail to locking.

## What to try first

1. **Reduce CRDT metadata overhead.** A separate 100k cold-open profile with one Go processor attributed 48.5 of 87.9 MiB of sampled heap growth to inserting field stamps into per-row maps in `checkpointCodec.DecodeTo`. Compare a compact representation for narrow rows with the same merge, deletion and restore tests. Track heap, cold open and ingestion together.
2. **Reduce checkpoint work for scattered changes.** Compare clustered and scattered edits at fixed change counts. Measure bytes read, rewritten, requests and cold replay cost together before changing shard size or checkpoint frequency.
3. **Bound query memory.** Benchmark a bounded top-ten vector collector against exhaustive iteration, including ties. For SQL, measure the allocation cost of returning all rows separately from sorting.
4. **Measure replication fan-out under realistic batching.** Vary segments per writer and refresh cadence. Track requests and time to visibility together.

The largest catalog here is a 45.7 MB cold read. The run stopped at 1M rows because 10M full sorts and multi-GB checkpoints risk exceeding the 16 GiB limit. Live object-store latency, wire-level billing, recovery time after an outage and CPU profiles of maintenance remain unmeasured.

## Compact field stamps

The first experiment keeps up to eight field stamps in a slice, then promotes to a map. Rows that start wider than eight allocate the map directly. The extra slice header costs wide rows 24 bytes on amd64. The checkpoint format stays the same.

| Measurement | Phase 1 | Original rerun | Compact |
| --- | ---: | ---: | ---: |
| 1M rows, live heap per row | 1,014 B | 1,003 B | 739 B |
| Lifecycle allocations | 58.24 M | 58.24 M | 53.24 M |
| Ingest rows/s | 23,974 | 27,067 | 23,008 |
| Cold open | 9.29 s | 6.72 s | 7.64 s |
| First checkpoint | 60.3 s | 90.7 s | 49.5 s |
| Scattered update checkpoint | 31.8 s | 28.2 s | 15.0 s |

Each 1M run used four Go processors and one lifecycle. Six alternating trials per binary at 10k rows with one Go processor also showed lower median heap usage, from 930 to 609 B/row. Ingestion there was 25,469 versus 28,915 rows/s. The clearest gain is memory. Recheck timing differences on a dedicated host, particularly ingestion and sparse checkpoints.

For a quick comparison, run `go test -run '^$' -bench '^BenchmarkCheckpointCodec$' -benchmem ./internal/codec`. Decoding 1,000 two-field rows fell from 733 KB to 414 KB and from 4,013 to 3,013 allocations per operation.

## Shared field layouts

Rows with identical field names can reuse one immutable layout. A field whose stamp matches the visibility clock needs no separate stamp. Updates to existing fields keep private overrides. Changing visibility or adding a field materializes independent stamps before modifying the row. The cache checks exact names on every hash match. Eviction only affects reuse.

| Million-row catalog | Original | Compact stamps | Shared layouts |
| --- | ---: | ---: | ---: |
| Live heap per row | 1,014 B | 739 B | 549 B |
| Storage per row | 45.66 B | 45.48 B | 45.26 B |
| Lifecycle allocations | 58.24 M | 53.24 M | 48.25 M |
| Cold open | 9.29 s | 7.64 s | 3.08 s |
| Ingest rows/s | 23,974 | 23,008 | 51,777 |
| First checkpoint | 60.3 s | 49.5 s | 38.5 s |
| Scattered update checkpoint | 31.8 s | 15.0 s | 22.9 s |

These are single runs on a shared host. The checkpoint format did not change. Small storage differences reflect fixture and compression variability. Six alternating 10k runs at one Go processor gave median heap usage of 609 versus 474 B/row and median lifecycle time of 1.24 versus 1.25 s. Timing differences varied across workloads. Recheck sparse checkpoint time and cold opens on a dedicated host.

Run `go test -run '^$' -bench '^Benchmark(FieldClocks|CheckpointCodec)$' -benchmem ./internal/codec` to isolate reuse. Repeated layouts from one through 64 fields reported zero allocations per row after warm-up. Decoding 1,000 two-field rows used 270 KB and 2,017 allocations. A differential 100k-row cold-open profile attributed 24.3 of 33.9 MiB to row map allocation and growth.

## Packed row directory

A million catalog rows occupied 45.60 MB in mock S3 and added 162.1 MB of live Go heap on cold open, about 3.6 times the stored size. The original run used 1.01 GB. These figures measure retained heap after opening the table. Peak memory during checkpointing and total bytes allocated over the lifecycle are separate measurements.

Three changes reduced retained heap.

* Each decoded block gets its own header. References to that block no longer keep the temporary shard map alive after merge. The block data stays shared.
* A packed ID maps to its existing slot reference. The block's live index stores clocks in slot order and tracks existence in its visibility bitmap. Only pending edits and rows awaiting repacking need full records in the delta.
* Each block stores the common writer, logical counter and immutable field layout once. Matching rows use eight bytes for physical time. Exceptions keep their complete clocks. When more than one in eight slots needs an exception, the block switches to full metadata.

The catalog benchmark now forces two collections at each heap reading to let unused pooled buffers expire. For comparison, we ran the same measurement on each implementation. The 100k results use one Go processor and alternating binaries. The 1M results use four Go processors and one lifecycle each.

| Live bytes per row | 100k median | 1M |
| --- | ---: | ---: |
| Shared layouts, shard maps retained | 336.8 | — |
| Separate block headers | 234.6 | 316.1 |
| Packed directory | 173.4 | 194.6 |
| Packed directory and block clocks | — | 162.1 |

At 100k rows, six trials per binary gave 173.0–173.5 B/row for the packed directory. Timing was noisy on the shared machine. Median catalog time went from 20.4 to 30.4 seconds, with substantial overlap between samples. Column admission allocated 1,431 B/op versus 1,294 B/op. That benchmark preallocates a full record map for the batch even though only the delta needs it now.

The 1M run with block clocks took 452 seconds, compared with 196 seconds for the packed directory alone and 385 seconds for separate headers. These runs overlapped other work on a shared host. Ingestion alone ranged from 20 to 149 seconds. They establish the heap reduction but leave the throughput impact unresolved.

An isolated benchmark built the same 16,384-slot index with and without block clocks. Across 18 alternating samples per build, allocations fell from 2,411,048 to 1,886,840 bytes per index. Lookups stayed allocation-free. Median lookup time went from 281 to 262 ns and median build time from 12.06 to 12.46 ms. Neither timing change was statistically significant.

### A 50 MB budget for one million rows

The catalog's scalar JSON averages 36.78 bytes per row. Even storing its random IDs in 16 binary bytes would put those two columns alone above budget. A separate in-memory experiment sorted IDs and used their first two bytes to narrow the search. It checked every ID and both scalar values, the clock and visibility. The measured heap increase was 47.32 MB, excluding inputs and build scratch space.

| Sealed representation | MB |
| --- | ---: |
| Exact 128-bit IDs | 16.00 |
| Prefix offsets for lookup | 0.26 |
| UTF-8 names and 32-bit ends | 14.89 |
| Float64 scores | 8.00 |
| Physical clocks | 8.00 |
| Visibility bitmap | 0.13 |

The remaining gap is about 112 bytes per row. On amd64, the live table keeps a 32-byte slot reference and typically 24 bytes of ID storage per row. Scalar JSON and its end offset take about 41 bytes. With the eight-byte clock, that leaves roughly 57 bytes per row for the map, bitmaps and other overhead. Replacing string keys, references and the map with sorted binary IDs and prefix offsets would save around 96 bytes per row. Typed scalar columns account for most of the rest.

This is a capacity experiment for one sealed, single-writer catalog. It assumes a common field layout, logical counter and writer. The live table also has to support arbitrary IDs, private field clocks, edits, overlapping versions and stable references held by readers. A production version of this layout would need typed scalar access and slot-based reads throughout the Go, SQL and vector scan paths. Reconstructing JSON or allocating a reference for each row during a scan could erase much of the benefit.

### Dense scalar blocks in the live table

The one-million-row catalog added **60.94 MB of live heap** when reopened from 45.54 MB of mock S3 objects. The previous implementation added 162.1 MB. A separate earlier run of the compact layout measured 60.98 MB. Both runs verified the updates after another checkpoint and reopen.

| Approximate budget per catalog row | Bytes |
| --- | ---: |
| Original URL-safe ID | 22 |
| Slot index at two-thirds occupancy | 6 |
| Physical clock | 8 |
| Text and end offset | 14.89 |
| Float64 score | 8 |
| Masks, block metadata and allocation overhead | 2.05 |

A live or pinned view builds this index before publication. Every entry identifies a block and slot. Lookups compare the full ID even when hashes collide. The table retains the existing clocks and visibility masks. Edits detach changed slots and use the normal delta. Old snapshots keep reading their immutable blocks.

This applies to tables with at least 1,024 packed rows, at most 65,535 blocks and only TEXT, INTEGER or REAL fields. Within a block, IDs must have equal byte lengths, all rows must still be attached and every field must be present. Other blocks keep the existing layout. New batches use the regular write path until the table reloads. The storage format is unchanged.

The figure measures retained heap after opening. The load still builds the original blocks before conversion, so peak memory can be much higher. Mixed clocks, partially filled blocks, longer strings, queued writes and open cursors can increase the footprint. The measured lifecycle allocated 10.41 GB cumulatively, up from 10.19 GB with compact clocks alone.

Run `go test -run '^$' -bench '^BenchmarkResidentRows$' -benchmem .` to compare point reads and scans on the same 1,024-row fixture. Both paths reported zero allocations for those operations. Use the full catalog benchmark to measure cold-open heap.
