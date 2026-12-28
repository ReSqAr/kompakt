//! Small measurement helpers: latency recorder, /proc readers, RNG.

use std::{fs, os::unix::fs::MetadataExt, path::Path, time::Duration};

/// Latency samples in nanoseconds. Plain vector; sorted on demand.
#[derive(Default)]
pub struct Lat(Vec<u64>);

impl Lat {
    pub fn record(&mut self, d: Duration) {
        self.0.push(d.as_nanos() as u64);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Returns the requested percentiles (0..=100) in microseconds.
    pub fn pcts(&mut self, ps: &[f64]) -> Vec<f64> {
        self.0.sort_unstable();
        ps.iter()
            .map(|p| {
                if self.0.is_empty() {
                    return f64::NAN;
                }
                let idx = ((p / 100.0) * (self.0.len() - 1) as f64).round() as usize;
                self.0[idx] as f64 / 1000.0
            })
            .collect()
    }
}

/// Formats microseconds compactly ("85us", "2.31ms").
pub fn us(v: f64) -> String {
    if v >= 1000.0 {
        format!("{:.2}ms", v / 1000.0)
    } else {
        format!("{v:.0}us")
    }
}

pub fn mb(bytes: u64) -> String {
    format!("{:.1}", bytes as f64 / (1024.0 * 1024.0))
}

/// Bytes this process caused to be written to the block layer (`write_bytes`
/// in /proc/self/io). Buffered writes are counted when pages are dirtied.
pub fn proc_write_bytes() -> u64 {
    let io = fs::read_to_string("/proc/self/io").unwrap();
    let field = |name: &str| -> u64 {
        io.lines()
            .find_map(|l| l.strip_prefix(name))
            .map(|v| v.trim().parse().unwrap())
            .unwrap()
    };
    field("write_bytes:")
}

/// Reads a kB field (`VmHWM`, `VmRSS`) from /proc/self/status, in bytes.
pub fn proc_status(field: &str) -> u64 {
    let status = fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find(|l| l.starts_with(field)).unwrap();
    let kb: u64 = line.split_whitespace().nth(1).unwrap().parse().unwrap();
    kb * 1024
}

/// Resets the peak-RSS watermark (VmHWM) so phases can be measured apart.
pub fn reset_hwm() {
    let _ = fs::write("/proc/self/clear_refs", "5");
}

/// Allocated on-disk size of a file or directory tree (st_blocks based).
pub fn disk_size(path: &Path) -> u64 {
    let Ok(md) = fs::symlink_metadata(path) else { return 0 };
    if md.is_dir() {
        fs::read_dir(path).unwrap().map(|e| disk_size(&e.unwrap().path())).sum()
    } else {
        md.blocks() * 512
    }
}

/// Waits until the process stops writing (background flush/compaction done):
/// `write_bytes` unchanged for 3 consecutive seconds. Returns the wait time.
pub fn settle() -> Duration {
    let start = std::time::Instant::now();
    let (mut last, mut quiet) = (proc_write_bytes(), 0);
    while quiet < 3 && start.elapsed() < Duration::from_secs(300) {
        std::thread::sleep(Duration::from_secs(1));
        let now = proc_write_bytes();
        quiet = if now == last { quiet + 1 } else { 0 };
        last = now;
    }
    start.elapsed().saturating_sub(Duration::from_secs(3))
}

/// splitmix64 finalizer: a cheap bijective hash for deriving keys from indices.
pub fn mix(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

/// xorshift64* generator (deterministic, fast, good enough for a benchmark).
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    pub fn fill(&mut self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(8) {
            let bytes = self.next().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}
