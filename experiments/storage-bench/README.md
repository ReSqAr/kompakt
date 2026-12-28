# storage-bench

Throw-away experiment for the nvzn rewrite: which embedded storage engine (and
which RocksDB settings) fits "log + projection rows in ~100 MB RAM with low
read latency during background work"? Results and caveats are in
[RESULTS.md](RESULTS.md).

Standalone cargo project (own `[workspace]`, own target dir); it is not part
of the parent workspace.

```bash
cd experiments/storage-bench
export CARGO_TARGET_DIR=$PWD/target
cargo build --release          # first build compiles RocksDB (several minutes)

./run-all.sh                   # everything, results appended to out/results.txt
./run-all.sh log               # workload A only
./run-all.sh rows              # workload B only
./run-extra.sh                 # follow-up: RocksDB index/filter variants + repeats
python3 tables.py out/*.txt    # RESULT lines -> markdown tables
```

Each invocation of the binary measures one configuration in a fresh process
(so peak RSS is per configuration), prints one `RESULT key=value ...` line and
deletes its data directory (`data/<workload>-<engine>-<pid>`, on the same
filesystem as the crate).

## Workload A: durable log append

```bash
target/release/storage-bench log <engine> [delay_ms=0] [records=2000000] [max_secs=90]
```

256-byte incompressible records in batches of 32; every batch is one atomic
write plus a durable sync, then `delay_ms` of sleep to emulate a slower disk.
Key = `(stream: u16 BE, seq: u64 BE)`, 3 streams round-robin.

| engine             | what                                                           |
|--------------------|----------------------------------------------------------------|
| `file`             | one append-only file, `write` + `fdatasync`                    |
| `rocks-level`      | RocksDB, level compaction, no compression                      |
| `rocks-level-zstd` | same with zstd                                                 |
| `rocks-universal`  | RocksDB, universal compaction                                  |
| `rocks-nocompact`  | RocksDB, auto compaction disabled (L0 files are kept as-is)    |
| `rocks-global`     | RocksDB, level compaction, key = one global monotone `u64`     |
| `fjall`            | fjall 3, batch with `PersistMode::SyncAll`                     |
| `redb`             | redb 5, durable commit                                         |

RocksDB: 8 MiB write buffer, 32 MiB LRU block cache (index blocks in cache),
16 MiB `WriteBufferManager` charged to the cache, `max_background_jobs=2`,
`WriteOptions::sync=true`.

## Workload B: projection rows

```bash
target/release/storage-bench rows <engine> [rows=4000000] [secs=60]
```

Preload `rows` rows (24-byte key, 200-byte value, about 2x compressible) in
random key order, wait for background work to settle, then for `secs` seconds:
one writer doing 50 commits/s of 100 x (get + put) without fsync, one reader
doing 2,000 random gets/s, and a sampler (RSS, running compactions; 10 Hz).

| engine         | what                                                                 |
|----------------|----------------------------------------------------------------------|
| `rocks-wal`    | RocksDB, WAL written but not synced                                  |
| `rocks-nowal`  | RocksDB, `disable_wal=true`                                          |
| `rocks-direct` | like `rocks-wal` with O_DIRECT reads and flush/compaction (no page cache) |
| `rocks-<flags>` | flags combine: `wal`/`nowal`, `direct`, `part` (partitioned index + filters, top level pinned), `heapidx` (index + filters outside the block cache); e.g. `rocks-wal-part` |
| `fjall`        | fjall 3, 48 MiB cache, LZ4 (fjall has no zstd)                       |
| `redb`         | redb 5, 64 MiB cache, no compression, one durable commit per second  |

RocksDB: 48 MiB LRU block cache holding data + index + filter blocks, 16 MiB
`WriteBufferManager` charged to it, 8 MiB write buffer, 10-bit bloom filters,
zstd, `max_background_jobs=2`. The preload always runs with the WAL disabled.

## Reading the numbers

* `wa_*` / `wa` = delta of `write_bytes` in `/proc/self/io` divided by logical
  bytes (key + value). It counts whole dirtied pages, so even the plain file
  shows 1.47 (the partial tail page is rewritten by the next batch). File
  system journal writes are not attributed to the process.
* `peak_rss_mb` = `VmHWM`. In workload B it is reset after the preload
  (`load_peak_rss_mb` covers the preload). The idle binary is about 12 MB.
* Latencies are service times measured from the actual start of an operation
  (not from its scheduled time), with the injected delay included.
