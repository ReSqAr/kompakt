# storage-bench results

Single machine, 2026-12-28. Raw `RESULT` lines are in `raw-results/`; the
tables below are generated from them with `tables.py`. How to run: README.md.

## Machine and method caveats (read first)

* **fsync is unusually fast here** (~80 us fdatasync, ext4, virtual disk). All
  `delay_ms=0` log numbers are therefore best case. `delay_ms=2` adds a 2 ms
  sleep after each *commit* to emulate a slower disk. That emulation charges
  every engine exactly one slow sync per commit; an engine that issues more
  than one fsync per commit (redb's default durable commit) or fsyncs in
  background flushes would look worse on a real 2 ms disk than it does here.
* **Single runs.** Each configuration was run once, a few twice. Differences
  below ~20 % should be treated as noise. The second log pass was 15-25 %
  slower across all engines, including the plain file; another agent was
  building in the same VM during parts of this session (the script only waits
  for `rustc` at the start of a run), so CPU contention cannot be excluded for
  `log-pass2` and `rows-extra`.
* **4 cores, 16 GB RAM, everything fits in the OS page cache.** The data sets
  are 0.5-2 GB, so "disk reads" of the buffered configurations are memcpy from
  the page cache. RSS does not include page cache. Only the `direct` variants
  show real device reads, and the device is fast (see first point).
* **Data set is ~0.9 GB logical (4 M rows), not 10-100 GB.** Index/filter
  memory, LSM depth and compaction cost grow with data size; nothing here
  measures that.
* **Write amplification** = `write_bytes` delta from `/proc/self/io` / logical
  bytes (key + value). It counts whole dirtied 4 KiB pages: the plain file
  shows 1.47 instead of 1.0 because each 8.5 KiB batch re-dirties the partial
  tail page. File-system journal writes are not attributed to the process.
* **Peak RSS** = `VmHWM`; the idle binary (RocksDB, fjall and redb linked in)
  is ~12 MB. glibc malloc, no jemalloc.
* Latencies are service times (measured from the actual start of the
  operation), so they understate queueing when the writer falls behind;
  `upd_per_s` below 5000 shows where that happened.
* Workload B compaction visibility: `compaction_samples` = number of 100 ms
  samples with `rocksdb.num-running-compactions > 0` out of all samples.
  `load_notes`/`notes` are cumulative RocksDB tickers after the preload and at
  the end; their difference is the measured phase. Not available for
  fjall/redb.
* Deviations from the task description: rows preload for RocksDB always runs
  with the WAL disabled; redb gets one durable commit per second in the fold
  phase (and ~1 % of preload batches) because redb only reclaims pages at
  durable commits; fjall uses LZ4 (it has no zstd); sampling is 10 Hz instead
  of 1 Hz; "FIFO-style" was implemented as `disable_auto_compactions` (real
  FIFO compaction, which also deletes old files, was not tested).

## Workload A: log append

2,000,000 x 256-byte records (or what fits in 30 s with the 2 ms delay),
batches of 32, one durable sync per batch. `p50/p99/max` are per-batch commit
latencies including the injected delay. `wa_loop` = at the end of the append
loop, `wa_settled` = after flush + pending compactions.

### Main pass

| engine | delay_ms | records | rec_per_s | p50 | p99 | max | wa_loop | wa_settled | disk_mb | logical_mb | peak_rss_mb |
|---|---|---|---|---|---|---|---|---|---|---|---|
| file | 0 | 2000000 | 195787 | 157us | 308us | 2.53ms | 1.47 | 1.47 | 507.4 | 507.4 | 12.8 |
| file | 2 | 411392 | 13712 | 2.31ms | 2.67ms | 17.67ms | 1.47 | 1.47 | 104.4 | 104.4 | 12.6 |
| rocks-level | 0 | 2000000 | 170486 | 151us | 399us | 31.10ms | 6.58 | 7.01 | 519.2 | 507.4 | 31.3 |
| rocks-level | 2 | 413344 | 13778 | 2.29ms | 2.88ms | 20.45ms | 4.12 | 4.18 | 107.4 | 104.9 | 28.4 |
| rocks-level-zstd | 0 | 2000000 | 173333 | 151us | 436us | 28.12ms | 6.00 | 6.55 | 517.5 | 507.4 | 36.2 |
| rocks-level-zstd | 2 | 414144 | 13804 | 2.28ms | 2.91ms | 25.69ms | 4.11 | 4.17 | 107.2 | 105.1 | 31.3 |
| rocks-universal | 0 | 2000000 | 166832 | 157us | 466us | 13.54ms | 6.17 | 6.29 | 519.6 | 507.4 | 32.0 |
| rocks-universal | 2 | 412896 | 13763 | 2.29ms | 2.81ms | 15.79ms | 4.06 | 4.11 | 107.3 | 104.7 | 29.3 |
| rocks-nocompact | 0 | 2000000 | 189746 | 152us | 334us | 3.99ms | 2.51 | 2.52 | 519.3 | 507.4 | 27.8 |
| rocks-nocompact | 2 | 413696 | 13789 | 2.29ms | 2.83ms | 5.95ms | 2.47 | 2.53 | 107.5 | 104.9 | 27.0 |
| rocks-global | 0 | 2000000 | 196875 | 144us | 325us | 6.38ms | 2.52 | 2.53 | 518.8 | 503.5 | 28.0 |
| rocks-global | 2 | 414464 | 13815 | 2.28ms | 2.80ms | 8.82ms | 2.47 | 2.54 | 107.6 | 104.3 | 27.0 |
| fjall | 0 | 2000000 | 147898 | 163us | 463us | 67.24ms | 7.45 | 7.55 | 565.0 | 507.4 | 53.0 |
| fjall | 2 | 407072 | 13567 | 2.30ms | 3.02ms | 34.59ms | 4.26 | 5.34 | 154.3 | 103.3 | 37.1 |
| redb | 0 | 2000000 | 74311 | 416us | 685us | 15.94ms | 8.79 | 8.79 | 852.9 | 507.4 | 47.4 |
| redb | 2 | 374080 | 12469 | 2.53ms | 3.01ms | 31.72ms | 8.52 | 8.52 | 159.6 | 94.9 | 46.4 |

RocksDB / fjall internals (cumulative MB written by WAL, flush, compaction; SST files per level L0..L6):

| engine | delay_ms | notes |
|---|---|---|
| rocks-level | 0 | wal_mb=515.7 flush_mb=518.7 compact_write_mb=2275.2 stall_ms=0 files_per_level=0/0/0/0/0/2/6 |
| rocks-level | 2 | wal_mb=106.6 flush_mb=107.2 compact_write_mb=173.2 stall_ms=0 files_per_level=3/0/0/0/0/0/2 |
| rocks-level-zstd | 0 | wal_mb=515.7 flush_mb=517.0 compact_write_mb=2046.4 stall_ms=0 files_per_level=0/0/0/0/0/3/6 |
| rocks-level-zstd | 2 | wal_mb=106.8 flush_mb=107.0 compact_write_mb=172.6 stall_ms=0 files_per_level=3/0/0/0/0/0/2 |
| rocks-universal | 0 | wal_mb=515.7 flush_mb=518.7 compact_write_mb=1911.8 stall_ms=0 files_per_level=1/0/0/0/0/2/7 |
| rocks-universal | 2 | wal_mb=106.5 flush_mb=107.1 compact_write_mb=166.0 stall_ms=0 files_per_level=1/0/0/0/0/1/2 |
| rocks-nocompact | 0 | wal_mb=515.7 flush_mb=518.7 compact_write_mb=0.0 stall_ms=0 files_per_level=72/0/0/0/0/0/0 |
| rocks-nocompact | 2 | wal_mb=106.7 flush_mb=107.3 compact_write_mb=0.0 stall_ms=0 files_per_level=15/0/0/0/0/0/0 |
| rocks-global | 0 | wal_mb=511.9 flush_mb=518.2 compact_write_mb=0.0 stall_ms=0 files_per_level=2/0/0/0/0/33/37 |
| rocks-global | 2 | wal_mb=106.1 flush_mb=107.4 compact_write_mb=0.0 stall_ms=0 files_per_level=2/0/0/0/0/0/13 |
| fjall | 0 | settle_s=1 tables=11 l0_tables=2 |
| fjall | 2 | settle_s=1 tables=2 l0_tables=0 |

### Second pass, delay 0 only (variance check; possibly under CPU contention)

| engine | delay_ms | records | rec_per_s | p50 | p99 | max | wa_loop | wa_settled | disk_mb | logical_mb | peak_rss_mb |
|---|---|---|---|---|---|---|---|---|---|---|---|
| file | 0 | 2000000 | 207223 | 130us | 312us | 8.79ms | 1.47 | 1.47 | 507.4 | 507.4 | 13.8 |
| rocks-level | 0 | 2000000 | 142994 | 161us | 1.91ms | 40.21ms | 6.58 | 7.01 | 519.2 | 507.4 | 31.5 |
| rocks-universal | 0 | 2000000 | 133922 | 171us | 2.48ms | 28.30ms | 6.25 | 6.27 | 519.6 | 507.4 | 33.0 |
| rocks-nocompact | 0 | 2000000 | 148804 | 178us | 530us | 10.00ms | 2.51 | 2.52 | 519.3 | 507.4 | 28.3 |
| rocks-global | 0 | 2000000 | 157505 | 171us | 479us | 11.57ms | 2.52 | 2.53 | 518.7 | 503.5 | 27.9 |
| fjall | 0 | 2000000 | 107822 | 177us | 3.40ms | 94.49ms | 7.20 | 7.53 | 556.4 | 507.4 | 52.7 |
| redb | 0 | 2000000 | 66655 | 435us | 1.71ms | 24.77ms | 8.79 | 8.79 | 852.9 | 507.4 | 47.9 |

Observations:

* With the 2 ms delay every engine lands at 12.5-13.8k records/s: the sync
  dominates and the engine is irrelevant for throughput at this batch size
  (32). Throughput then scales with batch size, not with the engine.
* RocksDB with `(stream, seq)` keys and level or universal compaction rewrote
  the data about 4.4x (delay 0: 1.9-2.3 GB of compaction writes for 0.5 GB of
  log); WA 6.3-7.0 vs 2.5 without compaction. Compaction also shows up in the
  tail: max commit 13-40 ms vs 4-12 ms.
* A single global monotone key (`rocks-global`) had **zero** compaction write
  bytes in all runs (trivial moves only) with normal level compaction, and
  ended with a tidy 2/33/37 level shape. `rocks-nocompact` also had zero, but
  leaves 72 overlapping L0 files (every read would have to consult all of
  them; read cost was not measured).
* The RocksDB floor of ~2.5 is WAL (page-rounded, ~1.5) + memtable flush (1.0).
  The plain file is 1.47 by the same accounting.
* zstd made no visible difference on incompressible records (as expected);
  its cost on compressible data was not measured.
* fjall: WA 7.5 (5.3 with delay), highest max latency (35-94 ms), 37-53 MB
  peak RSS. redb: WA 8.5-8.8, ~2.5x slower than the others at delay 0, file
  1.7x the logical size.

## Workload B: projection rows

4,000,000 rows preloaded (896 MB logical), then 60 s of 5,000 updates/s in
commits of 100 x (get + put), plus a reader at 2,000 gets/s. Engine memory
target 64 MiB.

### Main pass

| engine | upd_per_s | commit_p50 | commit_p99 | commit_max | read_p50 | read_p99 | read_p999 | read_max |
|---|---|---|---|---|---|---|---|---|
| rocks-wal | 5002 | 11.46ms | 28.95ms | 33.55ms | 36us | 781us | 942us | 4.53ms |
| rocks-nowal | 4653 | 19.46ms | 37.95ms | 61.29ms | 112us | 911us | 4.47ms | 8.79ms |
| rocks-direct | 2057 | 49.44ms | 79.10ms | 92.99ms | 384us | 1.82ms | 2.49ms | 6.92ms |
| fjall | 5002 | 1.29ms | 5.24ms | 318.84ms | 18us | 38us | 113us | 335.23ms |
| redb | 5000 | 1.82ms | 87.52ms | 184.15ms | 9us | 25us | 58us | 618us |

| engine | load_s | load_peak_rss_mb | peak_rss_mb | rss_max_mb | rss_mean_mb | wa | load_disk_mb | disk_mb | compaction_samples |
|---|---|---|---|---|---|---|---|---|---|
| rocks-wal | 15 | 47.4 | 109.6 | 109.9 | 100.0 | 8.57 | 504.9 | 537.9 | 48/599 |
| rocks-nowal | 15 | 45.3 | 98.3 | 98.6 | 90.9 | 7.96 | 504.9 | 526.8 | 66/599 |
| rocks-direct | 18 | 81.0 | 120.0 | 120.0 | 114.6 | 1.49 | 504.8 | 525.7 | 0/599 |
| fjall | 15 | 112.4 | 188.0 | 188.0 | 184.1 | 13.97 | 1948.7 | 666.4 | 0/0 |
| redb | 60 | 95.1 | 164.4 | 164.2 | 162.8 | 30.10 | 2012.1 | 2012.1 | 0/0 |

| engine | load_notes | notes |
|---|---|---|
| rocks-wal | wal_mb=0.0 flush_mb=510.9 compact_write_mb=1690.2 stall_ms=12238 files_per_level=1/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.2 compact_write_mb=2136.8 stall_ms=12238 files_per_level=2/0/0/0/0/5/5 |
| rocks-nowal | wal_mb=0.0 flush_mb=510.9 compact_write_mb=1669.9 stall_ms=11995 files_per_level=2/0/0/0/0/5/5 | wal_mb=0.0 flush_mb=543.2 compact_write_mb=2111.9 stall_ms=11995 files_per_level=2/0/0/0/0/5/5 |
| rocks-direct | wal_mb=0.0 flush_mb=511.0 compact_write_mb=1785.7 stall_ms=13397 files_per_level=0/0/0/0/0/5/5 | wal_mb=26.8 flush_mb=523.0 compact_write_mb=1785.7 stall_ms=13397 files_per_level=3/0/0/0/0/5/5 |
| fjall | tables=15 l0_tables=3 | tables=13 l0_tables=1 |

### Follow-up: RocksDB index/filter handling, repeats

The main pass showed RocksDB with 100x slower gets than expected (commit p50
11-19 ms for 100 gets, read p99 ~0.8 ms). Hypothesis: with
`cache_index_and_filter_blocks=true` each ~64 MB SST has one monolithic index
block and one monolithic filter block (hundreds of KiB each), and these
thrash in a 48 MiB cache that is also charged for the memtables. The follow-up
adds `part` (partitioned index + filters, 4 KiB partitions, top level pinned)
and `heapidx` (index/filter blocks outside the cache), repeats the baselines,
and runs one `part` config with `MALLOC_ARENA_MAX=1`.

| engine | upd_per_s | commit_p50 | commit_p99 | commit_max | read_p50 | read_p99 | read_p999 | read_max |
|---|---|---|---|---|---|---|---|---|
| rocks-wal-part | 5002 | 1.73ms | 2.53ms | 6.68ms | 28us | 72us | 252us | 4.26ms |
| rocks-nowal-part | 5002 | 1.44ms | 4.41ms | 5.74ms | 34us | 61us | 106us | 6.40ms |
| rocks-wal-heapidx | 5002 | 1.14ms | 3.97ms | 5.75ms | 30us | 58us | 74us | 3.25ms |
| rocks-direct-part | 5002 | 7.40ms | 18.17ms | 60.15ms | 103us | 315us | 3.38ms | 11.43ms |
| rocks-wal | 5000 | 17.27ms | 38.45ms | 65.51ms | 103us | 690us | 1.66ms | 8.64ms |
| rocks-nowal | 5002 | 15.87ms | 34.31ms | 44.00ms | 44us | 806us | 1.05ms | 4.70ms |
| rocks-wal-part | 5002 | 1.37ms | 5.01ms | 5.49ms | 33us | 52us | 70us | 469us |
| rocks-wal-part+MALLOC_ARENA_MAX=1 | 5002 | 1.56ms | 5.58ms | 9.24ms | 35us | 61us | 132us | 4.40ms |

| engine | load_s | load_peak_rss_mb | peak_rss_mb | rss_max_mb | rss_mean_mb | wa | load_disk_mb | disk_mb | compaction_samples |
|---|---|---|---|---|---|---|---|---|---|
| rocks-wal-part | 16 | 56.9 | 90.0 | 89.9 | 83.7 | 8.45 | 504.9 | 538.1 | 49/599 |
| rocks-nowal-part | 17 | 57.5 | 99.9 | 99.8 | 93.4 | 7.61 | 505.0 | 527.4 | 50/599 |
| rocks-wal-heapidx | 18 | 53.8 | 95.3 | 95.5 | 90.7 | 8.63 | 504.9 | 536.1 | 49/599 |
| rocks-direct-part | 22 | 87.8 | 109.1 | 109.6 | 104.1 | 8.32 | 504.8 | 538.2 | 68/599 |
| rocks-wal | 18 | 49.7 | 105.2 | 105.1 | 97.7 | 12.42 | 505.2 | 781.3 | 82/599 |
| rocks-nowal | 15 | 48.2 | 95.7 | 96.2 | 89.9 | 7.54 | 504.9 | 529.1 | 49/599 |
| rocks-wal-part | 18 | 55.1 | 89.0 | 89.1 | 83.3 | 8.64 | 505.0 | 536.2 | 49/600 |
| rocks-wal-part+MALLOC_ARENA_MAX=1 | 21 | 54.2 | 78.9 | 79.1 | 75.0 | 8.86 | 505.4 | 539.6 | 64/599 |

| engine | load_notes | notes |
|---|---|---|
| rocks-wal-part | wal_mb=0.0 flush_mb=511.0 compact_write_mb=1752.0 stall_ms=11610 files_per_level=1/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.3 compact_write_mb=2191.4 stall_ms=11610 files_per_level=2/0/0/0/0/5/5 |
| rocks-nowal-part | wal_mb=0.0 flush_mb=511.1 compact_write_mb=1845.6 stall_ms=13014 files_per_level=0/0/0/0/0/5/5 | wal_mb=0.0 flush_mb=547.3 compact_write_mb=2296.8 stall_ms=13014 files_per_level=1/0/0/0/0/5/5 |
| rocks-wal-heapidx | wal_mb=0.0 flush_mb=510.9 compact_write_mb=1726.3 stall_ms=12602 files_per_level=0/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.2 compact_write_mb=2177.4 stall_ms=12602 files_per_level=1/0/0/0/0/5/5 |
| rocks-direct-part | wal_mb=0.0 flush_mb=511.1 compact_write_mb=1773.8 stall_ms=14861 files_per_level=1/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.4 compact_write_mb=2205.1 stall_ms=14861 files_per_level=2/0/0/0/0/5/5 |
| rocks-wal | wal_mb=0.0 flush_mb=510.9 compact_write_mb=1626.9 stall_ms=13034 files_per_level=3/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.2 compact_write_mb=2320.0 stall_ms=13034 files_per_level=0/0/0/0/0/5/5 |
| rocks-nowal | wal_mb=0.0 flush_mb=510.9 compact_write_mb=1690.2 stall_ms=12185 files_per_level=1/0/0/0/0/5/5 | wal_mb=0.0 flush_mb=547.2 compact_write_mb=2136.8 stall_ms=12185 files_per_level=2/0/0/0/0/5/5 |
| rocks-wal-part | wal_mb=0.0 flush_mb=511.1 compact_write_mb=1841.5 stall_ms=13459 files_per_level=0/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.3 compact_write_mb=2292.7 stall_ms=13459 files_per_level=1/0/0/0/0/5/5 |
| rocks-wal-part+MALLOC_ARENA_MAX=1 | wal_mb=0.0 flush_mb=511.1 compact_write_mb=1704.0 stall_ms=15264 files_per_level=2/0/0/0/0/5/5 | wal_mb=65.3 flush_mb=547.3 compact_write_mb=2169.8 stall_ms=15264 files_per_level=3/0/0/0/0/5/5 |

Observations:

* The baseline RocksDB configuration as specified (index + filter blocks in a
  48 MiB cache, unpartitioned) is slow in all 4 runs: commit p50 11-19 ms,
  read p99 0.7-0.9 ms, and in one run it could not hold 5,000 updates/s
  (4,653). With O_DIRECT it collapsed to 2,057 updates/s.
* Partitioned index/filters fixed this in all 3 buffered runs: commit p50
  1.4-1.7 ms, p99 2.5-5.0 ms, read p99 52-72 us, read max 0.5-6.4 ms, with all
  metadata still inside the cache budget. `heapidx` is equally fast but its
  metadata memory is unbounded (grows with data size).
* With partitioning and O_DIRECT (no page cache help) the target rate was
  held: commit p50 7.4 ms / p99 18 ms, read p50 103 us / p99 315 us /
  p99.9 3.4 ms. This is the closest thing here to a cold-cache picture, on a
  fast device.
* WAL vs no WAL (unsynced): no difference beyond noise in latency; the WAL
  costs ~1 unit of write amplification (65 MB for 64 MB of updates, page
  rounded) out of ~8.5.
* Compactions ran during the measured phase in every buffered RocksDB run
  (48-82 of ~600 samples; ~440 MB of compaction writes for 67 MB of logical
  updates). Reader p99/p99.9 stayed below 0.3 ms in the `part` configs while
  that happened; the reader max (0.5-6.4 ms) may or may not be compaction
  related (not correlated here).
* RocksDB RSS was 79-110 MB peak for a nominal 64 MiB engine budget (12 MB of
  that is the idle binary). `MALLOC_ARENA_MAX=1` gave the lowest value (79 MB,
  one run), which hints at allocator overhead, but this is one run.
* Preload (bulk load of 4 M rows in random order, unthrottled, ~250k rows/s):
  RocksDB stayed at 45-57 MB peak RSS (81-88 MB with O_DIRECT) but stalled
  writers for 12-15 s in total; fjall 112 MB; redb 95 MB and 4x slower (60 s).
* fjall: fast gets (commit p50 1.3 ms, read p99 38 us) but one ~0.32 s stall
  that hit reader and writer at the same time, 188 MB RSS with a 48 MiB cache
  setting, WA 14, and 1.9 GB on disk right after preload. One run.
* redb: fastest reads (p99 25 us, max 0.6 ms), but 164 MB RSS with a 64 MiB
  cache setting, WA 30, 2.0 GB file (no compression), and 88-184 ms for the
  once-per-second durable commit.
