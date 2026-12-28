//! Workload B: projection rows.
//!
//! Preload N rows (24-byte key, ~200-byte semi-compressible value) in random
//! key order, then for a fixed time run
//!   * one writer doing paced "fold" commits: 100 x (get random row, put new
//!     value) as one atomic batch, no fsync, 50 commits/s = 5,000 updates/s;
//!   * one reader doing random point gets at ~2,000/s;
//!   * a sampler recording RSS and running compactions every 100 ms.

use std::{
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use redb::{ReadableDatabase, ReadableTable};
use rust_rocksdb as rocks;

use crate::util::{
    disk_size, mb, mix, proc_status, proc_write_bytes, reset_hwm, settle, us, Lat, Rng,
};

const VALUE_LEN: usize = 200;
const LOAD_BATCH: u64 = 1000;
const FOLD_BATCH: usize = 100;
const COMMITS_PER_SEC: u64 = 50;
const READS_PER_SEC: u64 = 2000;
const MIB: usize = 1024 * 1024;

type Key = [u8; 24];
type Row = (Key, Vec<u8>);

trait RowEngine: Sync {
    /// Bulk-load batch (no durability requirement).
    fn load(&self, rows: &[Row]);
    /// Called once after the preload (flush memtables, make durable).
    fn flush(&self);
    /// Point lookup; returns the value length.
    fn get(&self, key: &Key) -> Option<usize>;
    /// Fold-like commit: read each row, then write its new value; one atomic
    /// batch, not fsynced. `nth` is the commit number.
    fn fold(&self, rows: &[Row], nth: u64);
    fn running_compactions(&self) -> Option<u64> {
        None
    }
    fn notes(&self) -> String {
        String::new()
    }
}

/// Key of row `i`: fixed 8-byte prefix + 16-byte pseudo-random id, so loading
/// in index order hits the key space in random order.
fn key(i: u64) -> Key {
    let mut k = [0u8; 24];
    k[..8].copy_from_slice(b"proj\0\0\0\x01");
    k[8..16].copy_from_slice(&mix(i).to_be_bytes());
    k[16..].copy_from_slice(&mix(i ^ 0xABCD_EF01_2345_6789).to_be_bytes());
    k
}

/// Half random bytes, half repetitive text: compresses roughly 2x.
fn fill_value(rng: &mut Rng, value: &mut Vec<u8>) {
    const TEXT: &[u8] = b"{\"status\":\"active\",\"region\":\"eu-west-1\",\"owner\":\"tenant-0001\",\"flags\":[\"a\",\"b\"],\"version\":000000001}";
    value.resize(VALUE_LEN, 0);
    rng.fill(&mut value[..VALUE_LEN / 2]);
    value[VALUE_LEN / 2..].copy_from_slice(&TEXT[..VALUE_LEN / 2]);
}

pub fn run(engine: &str, dir: &Path, rows: u64, secs: u64) -> String {
    let eng: Box<dyn RowEngine> = match engine {
        "fjall" => Box::new(FjallRows::open(dir)),
        "redb" => Box::new(RedbRows::open(dir)),
        e if e.starts_with("rocks-") => Box::new(RocksRows::open(dir, e)),
        other => panic!("unknown rows engine {other}"),
    };
    let eng = eng.as_ref();

    // ---- preload
    let start = Instant::now();
    let mut rng = Rng(0xB00F);
    let mut batch: Vec<Row> = vec![([0; 24], Vec::new()); LOAD_BATCH as usize];
    for base in (0..rows).step_by(LOAD_BATCH as usize) {
        for (i, (k, v)) in batch.iter_mut().enumerate() {
            *k = key(base + i as u64);
            fill_value(&mut rng, v);
        }
        eng.load(&batch);
    }
    eng.flush();
    let load_secs = start.elapsed().as_secs_f64();
    let load_settle = settle().as_secs_f64();
    let load_rss = proc_status("VmHWM");
    let load_disk = disk_size(dir);
    let load_notes = eng.notes();
    eprintln!("preload done: {load_secs:.0}s (+{load_settle:.0}s settle)");

    // ---- measured phase
    reset_hwm();
    let stop = AtomicBool::new(false);
    let run_for = Duration::from_secs(secs);
    let io_before = proc_write_bytes();
    let (mut commit_lat, mut read_lat, mut rss, mut compacting) =
        (Lat::default(), Lat::default(), Vec::new(), Vec::new());
    let mut updates = 0u64;
    std::thread::scope(|s| {
        let writer = s.spawn(|| {
            let (mut lat, mut rng, mut n) = (Lat::default(), Rng(0xF01D), 0u64);
            let mut batch: Vec<Row> = vec![([0; 24], Vec::new()); FOLD_BATCH];
            let start = Instant::now();
            while start.elapsed() < run_for {
                pace(start, n, COMMITS_PER_SEC);
                for (k, v) in batch.iter_mut() {
                    *k = key(rng.next() % rows);
                    fill_value(&mut rng, v);
                }
                let t = Instant::now();
                eng.fold(&batch, n);
                lat.record(t.elapsed());
                n += 1;
            }
            (lat, n * FOLD_BATCH as u64)
        });
        let reader = s.spawn(|| {
            let (mut lat, mut rng, mut n) = (Lat::default(), Rng(0x4EAD), 0u64);
            let start = Instant::now();
            while !stop.load(Ordering::Relaxed) {
                pace(start, n, READS_PER_SEC);
                let k = key(rng.next() % rows);
                let t = Instant::now();
                assert_eq!(eng.get(&k), Some(VALUE_LEN));
                lat.record(t.elapsed());
                n += 1;
            }
            lat
        });
        let start = Instant::now();
        while start.elapsed() < run_for {
            std::thread::sleep(Duration::from_millis(100));
            rss.push(proc_status("VmRSS"));
            compacting.extend(eng.running_compactions());
        }
        (commit_lat, updates) = writer.join().unwrap();
        stop.store(true, Ordering::Relaxed);
        read_lat = reader.join().unwrap();
    });
    let io = proc_write_bytes() - io_before;
    let logical = updates * (24 + VALUE_LEN) as u64;

    let c = commit_lat.pcts(&[50.0, 99.0, 100.0]);
    let r = read_lat.pcts(&[50.0, 99.0, 99.9, 100.0]);
    // Number of 100 ms samples in which at least one compaction was running.
    let compact_samples = compacting.iter().filter(|&&n| n > 0).count();
    format!(
        "rows={rows} load_s={load_secs:.0} load_settle_s={load_settle:.0} load_peak_rss_mb={} \
         load_disk_mb={} upd_per_s={:.0} commit_p50={} commit_p99={} commit_max={} \
         reads={} read_p50={} read_p99={} read_p999={} read_max={} peak_rss_mb={} \
         rss_max_mb={} rss_mean_mb={} wa={:.2} disk_mb={} compaction_samples={}/{} load_notes=[{load_notes}] \
         notes=[{}]",
        mb(load_rss),
        mb(load_disk),
        updates as f64 / secs as f64,
        us(c[0]),
        us(c[1]),
        us(c[2]),
        read_lat.len(),
        us(r[0]),
        us(r[1]),
        us(r[2]),
        us(r[3]),
        mb(proc_status("VmHWM")),
        mb(rss.iter().copied().max().unwrap_or(0)),
        mb(rss.iter().sum::<u64>() / rss.len().max(1) as u64),
        io as f64 / logical as f64,
        mb(disk_size(dir)),
        compact_samples,
        compacting.len(),
        eng.notes(),
    )
}

/// Sleeps until operation `n` is due at `per_sec`; never sleeps when behind.
fn pace(start: Instant, n: u64, per_sec: u64) {
    let due = Duration::from_nanos(n * 1_000_000_000 / per_sec);
    if let Some(wait) = due.checked_sub(start.elapsed()) {
        std::thread::sleep(wait);
    }
}

// ------------------------------------------------------------------- rocksdb

struct RocksRows {
    db: rocks::DB,
    opts: rocks::Options,
    load_opts: rocks::WriteOptions,
    fold_opts: rocks::WriteOptions,
}

impl RocksRows {
    /// Config = "rocks" plus dash-separated flags:
    ///   wal      WAL written, not synced (the default)
    ///   nowal    WAL disabled for fold commits
    ///   direct   O_DIRECT for reads and flush/compaction (no OS page cache)
    ///   part     partitioned index + filters (4 KiB partitions, top level pinned)
    ///   heapidx  index + filter blocks on the heap, outside the block cache
    fn open(dir: &Path, config: &str) -> Self {
        let flags: Vec<&str> = config.split('-').skip(1).collect();
        for f in &flags {
            assert!(["wal", "nowal", "direct", "part", "heapidx"].contains(f), "unknown flag {f}");
        }
        let has = |f: &str| flags.contains(&f);

        // One 48 MiB cache holds data, index and filter blocks; memtables
        // (16 MiB budget) are charged against the same cache.
        let cache = rocks::Cache::new_lru_cache(48 * MIB);
        let wbm = rocks::WriteBufferManager::new_write_buffer_manager_with_cache(
            16 * MIB,
            false,
            cache.clone(),
        );
        let mut table = rocks::BlockBasedOptions::default();
        table.set_block_cache(&cache);
        table.set_cache_index_and_filter_blocks(!has("heapidx"));
        table.set_pin_l0_filter_and_index_blocks_in_cache(true);
        table.set_bloom_filter(10.0, false);
        if has("part") {
            // Without this every SST has one monolithic index block and one
            // filter block (hundreds of KiB each) competing for the cache.
            table.set_index_type(rocks::BlockBasedIndexType::TwoLevelIndexSearch);
            table.set_partition_filters(true);
            table.set_metadata_block_size(4096);
            table.set_pin_top_level_index_and_filter(true);
        }

        let mut opts = rocks::Options::default();
        opts.create_if_missing(true);
        opts.set_block_based_table_factory(&table);
        opts.set_write_buffer_manager(&wbm);
        opts.set_write_buffer_size(8 * MIB);
        opts.set_max_background_jobs(2);
        opts.set_compression_type(rocks::DBCompressionType::Zstd);
        opts.enable_statistics();
        if has("direct") {
            opts.set_use_direct_reads(true);
            opts.set_use_direct_io_for_flush_and_compaction(true);
        }

        let mut load_opts = rocks::WriteOptions::default();
        load_opts.disable_wal(true);
        let mut fold_opts = rocks::WriteOptions::default();
        fold_opts.disable_wal(has("nowal"));
        Self { db: rocks::DB::open(&opts, dir).unwrap(), opts, load_opts, fold_opts }
    }

    fn write(&self, rows: &[Row], opts: &rocks::WriteOptions) {
        let mut wb = rocks::WriteBatch::default();
        for (k, v) in rows {
            wb.put(k, v);
        }
        self.db.write_opt(&wb, opts).unwrap();
    }
}

impl RowEngine for RocksRows {
    fn load(&self, rows: &[Row]) {
        self.write(rows, &self.load_opts);
    }

    fn flush(&self) {
        self.db.flush().unwrap();
    }

    fn get(&self, key: &Key) -> Option<usize> {
        self.db.get_pinned(key).unwrap().map(|v| v.len())
    }

    fn fold(&self, rows: &[Row], _nth: u64) {
        for (k, _) in rows {
            assert!(self.get(k).is_some());
        }
        self.write(rows, &self.fold_opts);
    }

    fn running_compactions(&self) -> Option<u64> {
        self.db.property_int_value("rocksdb.num-running-compactions").unwrap()
    }

    fn notes(&self) -> String {
        crate::log::rocks_notes(&self.db, &self.opts)
    }
}

// --------------------------------------------------------------------- fjall

struct FjallRows {
    db: fjall::Database,
    keyspace: fjall::Keyspace,
}

impl FjallRows {
    fn open(dir: &Path) -> Self {
        // fjall has no zstd; it uses its default LZ4 block compression.
        let db = fjall::Database::builder(dir)
            .cache_size(48 * MIB as u64)
            .worker_threads(2)
            .open()
            .unwrap();
        let keyspace = db
            .keyspace("rows", || {
                fjall::KeyspaceCreateOptions::default().max_memtable_size(8 * MIB as u64)
            })
            .unwrap();
        Self { db, keyspace }
    }

    fn write(&self, rows: &[Row]) {
        let mut wb = self.db.batch(); // journal written, not fsynced
        for (k, v) in rows {
            wb.insert(&self.keyspace, k.as_slice(), v.as_slice());
        }
        wb.commit().unwrap();
    }
}

impl RowEngine for FjallRows {
    fn load(&self, rows: &[Row]) {
        self.write(rows);
    }

    fn flush(&self) {
        self.keyspace.rotate_memtable_and_wait().unwrap();
    }

    fn get(&self, key: &Key) -> Option<usize> {
        self.keyspace.get(key).unwrap().map(|v| v.len())
    }

    fn fold(&self, rows: &[Row], _nth: u64) {
        for (k, _) in rows {
            assert!(self.get(k).is_some());
        }
        self.write(rows);
    }

    fn notes(&self) -> String {
        format!(
            "tables={} l0_tables={}",
            self.keyspace.table_count(),
            self.keyspace.l0_table_count()
        )
    }
}

// ---------------------------------------------------------------------- redb

const REDB_ROWS: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("rows");

struct RedbRows {
    db: redb::Database,
}

impl RedbRows {
    fn open(dir: &Path) -> Self {
        // redb has a single page cache and no compression.
        let db = redb::Database::builder()
            .set_cache_size(64 * MIB)
            .create(dir.join("rows.redb"))
            .unwrap();
        Self { db }
    }

    /// Commits without fsync, except that every `durable_every`-th commit is
    /// durable: redb only reclaims freed pages at durable commits.
    fn write(&self, rows: &[Row], read_first: bool, durable: bool) {
        let mut txn = self.db.begin_write().unwrap();
        if !durable {
            txn.set_durability(redb::Durability::None).unwrap();
        }
        {
            let mut table = txn.open_table(REDB_ROWS).unwrap();
            for (k, v) in rows {
                if read_first {
                    assert!(table.get(k.as_slice()).unwrap().is_some());
                }
                table.insert(k.as_slice(), v.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    }
}

impl RowEngine for RedbRows {
    fn load(&self, rows: &[Row]) {
        // Random-order B-tree inserts; roughly every 100th batch is durable.
        let nth = u64::from_be_bytes(rows[0].0[8..16].try_into().unwrap());
        self.write(rows, false, nth % 100 == 0);
    }

    fn flush(&self) {
        self.write(&[], false, true);
    }

    fn get(&self, key: &Key) -> Option<usize> {
        let txn = self.db.begin_read().unwrap();
        let table = txn.open_table(REDB_ROWS).unwrap();
        table.get(key.as_slice()).unwrap().map(|v| v.value().len())
    }

    fn fold(&self, rows: &[Row], nth: u64) {
        // One durable commit per second (every 50th), the rest unsynced.
        self.write(rows, true, nth % COMMITS_PER_SEC == COMMITS_PER_SEC - 1);
    }
}
