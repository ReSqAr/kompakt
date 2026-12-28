//! Workload A: durable log append.
//!
//! 256-byte incompressible records, group-committed in batches of 32. Every
//! batch is one atomic write followed by a durable sync, then an optional
//! injected sleep that emulates a slower disk (this machine fsyncs in ~80us).

use std::{
    fs::File,
    io::Write,
    path::Path,
    time::{Duration, Instant},
};

use rust_rocksdb as rocks;

use crate::util::{disk_size, mb, proc_status, proc_write_bytes, us, Lat, Rng};

const VALUE_LEN: usize = 256;
const BATCH: usize = 32;
const STREAMS: u64 = 3;
const MIB: usize = 1024 * 1024;

type Record = (Vec<u8>, Vec<u8>);

trait LogEngine {
    /// Atomically appends the batch and makes it durable.
    fn append(&mut self, batch: &[Record]);
    /// Flushes/settles background work and returns engine-specific notes.
    fn finish(self: Box<Self>) -> String;
}

pub fn run(engine: &str, dir: &Path, delay_ms: u64, records: u64, max_secs: u64) -> String {
    // "rocks-global" uses one global monotone u64 key; all others use
    // (stream: u16 BE, seq: u64 BE) with 3 streams interleaved round-robin.
    let global_key = engine == "rocks-global";
    let mut eng: Box<dyn LogEngine> = match engine {
        "file" => Box::new(FileLog::open(dir)),
        "fjall" => Box::new(FjallLog::open(dir)),
        "redb" => Box::new(RedbLog::open(dir)),
        e if e.starts_with("rocks-") => Box::new(RocksLog::open(dir, e)),
        other => panic!("unknown log engine {other}"),
    };

    let key_len = if global_key { 8 } else { 10 };
    let mut batch: Vec<Record> = vec![(vec![0; key_len], vec![0; VALUE_LEN]); BATCH];
    let mut rng = Rng(0x5EED);
    let delay = Duration::from_millis(delay_ms);
    let deadline = Duration::from_secs(max_secs);

    let io_before = proc_write_bytes();
    let start = Instant::now();
    let mut lat = Lat::default();
    let mut written = 0u64;
    while written < records && start.elapsed() < deadline {
        for (key, value) in batch.iter_mut() {
            if global_key {
                key.copy_from_slice(&written.to_be_bytes());
            } else {
                key[..2].copy_from_slice(&((written % STREAMS) as u16).to_be_bytes());
                key[2..].copy_from_slice(&(written / STREAMS).to_be_bytes());
            }
            rng.fill(value);
            written += 1;
        }
        let t = Instant::now();
        eng.append(&batch);
        if delay_ms > 0 {
            std::thread::sleep(delay); // emulated slow fsync, part of commit latency
        }
        lat.record(t.elapsed());
    }
    let elapsed = start.elapsed();
    let io_loop = proc_write_bytes() - io_before;
    let notes = eng.finish();
    let io_total = proc_write_bytes() - io_before;

    let logical = written * (key_len + VALUE_LEN) as u64;
    let p = lat.pcts(&[50.0, 99.0, 100.0]);
    format!(
        "delay_ms={delay_ms} records={written} secs={:.1} rec_per_s={:.0} batches={} \
         p50={} p99={} max={} logical_mb={} wa_loop={:.2} wa_settled={:.2} disk_mb={} \
         peak_rss_mb={} notes=[{notes}]",
        elapsed.as_secs_f64(),
        written as f64 / elapsed.as_secs_f64(),
        lat.len(),
        us(p[0]),
        us(p[1]),
        us(p[2]),
        mb(logical),
        io_loop as f64 / logical as f64,
        io_total as f64 / logical as f64,
        mb(disk_size(dir)),
        mb(proc_status("VmHWM")),
    )
}

// ---------------------------------------------------------------- plain file

/// Reference point: one append-only file, write + fdatasync per batch.
struct FileLog {
    file: File,
    buf: Vec<u8>,
}

impl FileLog {
    fn open(dir: &Path) -> Self {
        Self { file: File::create(dir.join("log")).unwrap(), buf: Vec::new() }
    }
}

impl LogEngine for FileLog {
    fn append(&mut self, batch: &[Record]) {
        self.buf.clear();
        for (key, value) in batch {
            self.buf.extend_from_slice(key);
            self.buf.extend_from_slice(value);
        }
        self.file.write_all(&self.buf).unwrap();
        self.file.sync_data().unwrap();
    }

    fn finish(self: Box<Self>) -> String {
        String::new()
    }
}

// ------------------------------------------------------------------- rocksdb

struct RocksLog {
    db: rocks::DB,
    opts: rocks::Options,
    write_opts: rocks::WriteOptions,
}

impl RocksLog {
    /// Configs: rocks-level, rocks-level-zstd, rocks-universal,
    /// rocks-nocompact (auto compaction off), rocks-global (level compaction,
    /// key chosen by the caller).
    fn open(dir: &Path, config: &str) -> Self {
        let cache = rocks::Cache::new_lru_cache(32 * MIB);
        let wbm = rocks::WriteBufferManager::new_write_buffer_manager_with_cache(
            16 * MIB,
            false,
            cache.clone(),
        );
        let mut table = rocks::BlockBasedOptions::default();
        table.set_block_cache(&cache);
        table.set_cache_index_and_filter_blocks(true);

        let mut opts = rocks::Options::default();
        opts.create_if_missing(true);
        opts.set_block_based_table_factory(&table);
        opts.set_write_buffer_manager(&wbm);
        opts.set_write_buffer_size(8 * MIB);
        opts.set_max_background_jobs(2);
        opts.enable_statistics();
        opts.set_compression_type(if config == "rocks-level-zstd" {
            rocks::DBCompressionType::Zstd
        } else {
            rocks::DBCompressionType::None
        });
        match config {
            "rocks-level" | "rocks-level-zstd" | "rocks-global" => {}
            "rocks-universal" => opts.set_compaction_style(rocks::DBCompactionStyle::Universal),
            "rocks-nocompact" => {
                // Flushed L0 files are simply kept; nothing is ever rewritten.
                opts.set_disable_auto_compactions(true);
                opts.set_level_zero_slowdown_writes_trigger(1 << 30);
                opts.set_level_zero_stop_writes_trigger(1 << 30);
            }
            other => panic!("unknown rocksdb log config {other}"),
        }

        let mut write_opts = rocks::WriteOptions::default();
        write_opts.set_sync(true); // fsync the WAL on every batch
        Self { db: rocks::DB::open(&opts, dir).unwrap(), opts, write_opts }
    }
}

impl LogEngine for RocksLog {
    fn append(&mut self, batch: &[Record]) {
        let mut wb = rocks::WriteBatch::default();
        for (key, value) in batch {
            wb.put(key, value);
        }
        self.db.write_opt(&wb, &self.write_opts).unwrap();
    }

    fn finish(self: Box<Self>) -> String {
        self.db.flush().unwrap();
        self.db.wait_for_compact(&rocks::WaitForCompactOptions::default()).unwrap();
        rocks_notes(&self.db, &self.opts)
    }
}

/// WAL / flush / compaction byte counters and the LSM shape, for the notes.
pub fn rocks_notes(db: &rocks::DB, opts: &rocks::Options) -> String {
    use rocks::statistics::Ticker;
    let files: Vec<String> = (0..7)
        .map(|l| {
            db.property_int_value(&format!("rocksdb.num-files-at-level{l}"))
                .unwrap()
                .unwrap_or(0)
                .to_string()
        })
        .collect();
    format!(
        "wal_mb={} flush_mb={} compact_write_mb={} stall_ms={} files_per_level={}",
        mb(opts.get_ticker_count(Ticker::WalFileBytes)),
        mb(opts.get_ticker_count(Ticker::FlushWriteBytes)),
        mb(opts.get_ticker_count(Ticker::CompactWriteBytes)),
        opts.get_ticker_count(Ticker::StallMicros) / 1000,
        files.join("/"),
    )
}

// --------------------------------------------------------------------- fjall

struct FjallLog {
    db: fjall::Database,
    keyspace: fjall::Keyspace,
}

impl FjallLog {
    fn open(dir: &Path) -> Self {
        let db = fjall::Database::builder(dir)
            .cache_size(32 * MIB as u64)
            .worker_threads(2)
            .open()
            .unwrap();
        let keyspace = db
            .keyspace("log", || {
                fjall::KeyspaceCreateOptions::default()
                    .max_memtable_size(8 * MIB as u64)
                    .data_block_compression_policy(fjall::config::CompressionPolicy::disabled())
            })
            .unwrap();
        Self { db, keyspace }
    }
}

impl LogEngine for FjallLog {
    fn append(&mut self, batch: &[Record]) {
        let mut wb = self.db.batch().durability(Some(fjall::PersistMode::SyncAll));
        for (key, value) in batch {
            wb.insert(&self.keyspace, key.as_slice(), value.as_slice());
        }
        wb.commit().unwrap();
    }

    fn finish(self: Box<Self>) -> String {
        self.keyspace.rotate_memtable_and_wait().unwrap();
        let settle = crate::util::settle();
        format!(
            "settle_s={:.0} tables={} l0_tables={}",
            settle.as_secs_f64(),
            self.keyspace.table_count(),
            self.keyspace.l0_table_count()
        )
    }
}

// ---------------------------------------------------------------------- redb

const REDB_LOG: redb::TableDefinition<&[u8], &[u8]> = redb::TableDefinition::new("log");

struct RedbLog {
    db: redb::Database,
}

impl RedbLog {
    fn open(dir: &Path) -> Self {
        let db = redb::Database::builder()
            .set_cache_size(32 * MIB)
            .create(dir.join("log.redb"))
            .unwrap();
        Self { db }
    }
}

impl LogEngine for RedbLog {
    fn append(&mut self, batch: &[Record]) {
        // Default durability is Immediate: commit() returns after fsync.
        let txn = self.db.begin_write().unwrap();
        {
            let mut table = txn.open_table(REDB_LOG).unwrap();
            for (key, value) in batch {
                table.insert(key.as_slice(), value.as_slice()).unwrap();
            }
        }
        txn.commit().unwrap();
    }

    fn finish(self: Box<Self>) -> String {
        String::new()
    }
}
