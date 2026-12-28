//! A recorder that keeps only the histograms of the path that builds the
//! stable log, and prints where the time went. Everything else is dropped, so
//! recording does not weigh on the write path being measured.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use metrics::{
    Counter, Gauge, Histogram, HistogramFn, Key, KeyName, Metadata, Recorder, SharedString, Unit,
};

const KEPT: &[&str] = &[
    "snapshot",
    "stable",
    "cutoff",
    "drain",
    "quorum",
    "manifest",
    "integrat",
    "local_store",
    "object",
    "raft",
    "learner",
];

struct Samples(Mutex<Vec<f64>>);

impl HistogramFn for Samples {
    fn record(&self, value: f64) {
        if let Ok(mut samples) = self.0.lock() {
            samples.push(value);
        }
    }
}

#[derive(Default)]
struct Kept {
    histograms: Mutex<BTreeMap<String, Arc<Samples>>>,
}

struct Timings(Arc<Kept>);

impl Recorder for Timings {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
        Counter::noop()
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, key: &Key, _: &Metadata<'_>) -> Histogram {
        if !KEPT.iter().any(|part| key.name().contains(part)) {
            return Histogram::noop();
        }
        let mut name = key.name().to_owned();
        for label in key.labels() {
            name.push_str(&format!(" {}={}", label.key(), label.value()));
        }
        let Ok(mut histograms) = self.0.histograms.lock() else {
            return Histogram::noop();
        };
        let samples = histograms
            .entry(name)
            .or_insert_with(|| Arc::new(Samples(Mutex::new(Vec::new()))))
            .clone();
        Histogram::from_arc(samples)
    }
}

/// What [`install`] returns: call [`Report::print`] at the end of the run.
pub(crate) struct Report(Arc<Kept>);

/// Install the recorder for the process.
#[must_use]
pub(crate) fn install() -> Report {
    let kept = Arc::new(Kept::default());
    let _ = metrics::set_global_recorder(Timings(kept.clone()));
    Report(kept)
}

impl Report {
    /// One line per histogram that recorded anything, largest sum first.
    pub(crate) fn print(&self) {
        let Ok(histograms) = self.0.histograms.lock() else {
            return;
        };
        let mut rows = Vec::new();
        for (name, samples) in histograms.iter() {
            let Ok(mut values) = samples.0.lock().map(|v| v.clone()) else {
                continue;
            };
            if values.is_empty() {
                continue;
            }
            values.sort_by(f64::total_cmp);
            let at = |q: f64| values[((values.len() - 1) as f64 * q) as usize];
            let sum: f64 = values.iter().sum();
            rows.push((sum, name.clone(), values.len(), at(0.5), at(0.99), at(1.0)));
        }
        rows.sort_by(|a, b| b.0.total_cmp(&a.0));
        println!("  histograms of the stable log path (values as recorded, mostly seconds):");
        for (sum, name, n, p50, p99, max) in rows {
            println!(
                "    {name:<78} n={n:<8} sum={sum:<12.3} p50={p50:<10.5} p99={p99:<10.5} max={max:.5}"
            );
        }
    }
}
