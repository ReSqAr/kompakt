//! Forward `tokio-metrics` output into the application's `metrics` recorder.
//!
//! `tokio-metrics` (0.5.2, the latest release) is built against `metrics` 0.24,
//! the rest of the workspace against 0.25. Each `metrics` version keeps its own
//! global recorder, so without this bridge the `tokio_*` series would be
//! recorded into a 0.24 recorder nobody installed and silently disappear. This
//! installs a 0.24 recorder that forwards every metric into the 0.25 global
//! recorder (the Prometheus exporter).
//!
//! Delete this module, and the `metrics-v024` dev-dependency, once
//! `tokio-metrics` releases on `metrics` 0.25.

use std::sync::Arc;

use metrics_v024 as old;

/// Install the forwarding recorder as the 0.24 global recorder.
///
/// Call after the 0.25 recorder is installed and before spawning the
/// `tokio-metrics` reporter. Idempotent: a second call is a no-op.
pub fn install() {
    let _ = old::set_global_recorder(Bridge);
}

struct Bridge;

fn name(key: &old::Key) -> String {
    key.name().to_owned()
}

fn labels(key: &old::Key) -> Vec<metrics::Label> {
    key.labels()
        .map(|l| metrics::Label::new(l.key().to_owned(), l.value().to_owned()))
        .collect()
}

fn unit(unit: Option<old::Unit>) -> Option<metrics::Unit> {
    unit.and_then(|u| metrics::Unit::from_string(u.as_str()))
}

impl old::Recorder for Bridge {
    fn describe_counter(&self, key: old::KeyName, u: Option<old::Unit>, desc: old::SharedString) {
        let (key, desc) = (key.as_str().to_owned(), desc.into_owned());
        metrics::with_recorder(|r| {
            r.describe_counter(key.into(), unit(u), desc.into());
        });
    }

    fn describe_gauge(&self, key: old::KeyName, u: Option<old::Unit>, desc: old::SharedString) {
        let (key, desc) = (key.as_str().to_owned(), desc.into_owned());
        metrics::with_recorder(|r| {
            r.describe_gauge(key.into(), unit(u), desc.into());
        });
    }

    fn describe_histogram(&self, key: old::KeyName, u: Option<old::Unit>, desc: old::SharedString) {
        let (key, desc) = (key.as_str().to_owned(), desc.into_owned());
        metrics::with_recorder(|r| {
            r.describe_histogram(key.into(), unit(u), desc.into());
        });
    }

    fn register_counter(&self, key: &old::Key, _: &old::Metadata<'_>) -> old::Counter {
        old::Counter::from_arc(Arc::new(Counter(metrics::counter!(name(key), labels(key)))))
    }

    fn register_gauge(&self, key: &old::Key, _: &old::Metadata<'_>) -> old::Gauge {
        old::Gauge::from_arc(Arc::new(Gauge(metrics::gauge!(name(key), labels(key)))))
    }

    fn register_histogram(&self, key: &old::Key, _: &old::Metadata<'_>) -> old::Histogram {
        old::Histogram::from_arc(Arc::new(Histogram(metrics::histogram!(
            name(key),
            labels(key)
        ))))
    }
}

struct Counter(metrics::Counter);
struct Gauge(metrics::Gauge);
struct Histogram(metrics::Histogram);

impl old::CounterFn for Counter {
    fn increment(&self, value: u64) {
        self.0.increment(value);
    }
    fn absolute(&self, value: u64) {
        self.0.absolute(value);
    }
}

impl old::GaugeFn for Gauge {
    fn increment(&self, value: f64) {
        self.0.increment(value);
    }
    fn decrement(&self, value: f64) {
        self.0.decrement(value);
    }
    fn set(&self, value: f64) {
        self.0.set(value);
    }
}

impl old::HistogramFn for Histogram {
    fn record(&self, value: f64) {
        self.0.record(value);
    }
}
