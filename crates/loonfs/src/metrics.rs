//! Runtime metrics API.
//!
//! Embedders can implement [`MetricsRecorder`] for an existing registry or
//! use [`DefaultMetricsRecorder`] to collect a [`MetricsSnapshot`]. Without a
//! recorder, the runtime reports into a [`NoopMetricsRecorder`].
//!
//! Metric names use `loonfs.<subsystem>.<metric>`. Names and labels are static
//! strings so request IDs, paths, and other unbounded values cannot become
//! labels. This module also re-exports the object-store metrics API.

pub(crate) mod labels;
pub(crate) mod object_store;
mod runtime;

pub use loonfs_objectstore::metrics::{
    InstrumentedObjectStore, JsonlObjectStoreMetricsRecorder, ObjectKeyKind,
    ObjectStoreMetricSample, ObjectStoreMetricsRecorder, ObjectStoreOperation,
    ObjectStoreOutcomeKind, PutModeKind, RangeKind, VecObjectStoreMetricsRecorder,
};

pub(crate) use object_store::fan_out_object_store_recorder;
pub(crate) use runtime::{ReadHeadSource, RuntimeInstruments};

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

/// `result` label for a successful operation.
pub const RESULT_OK: &str = "ok";
/// `result` label for an operation that failed.
pub const RESULT_ERROR: &str = "error";
/// `result` label for a lookup served from the cache.
pub const RESULT_HIT: &str = "hit";
/// `result` label for a lookup the cache did not have.
pub const RESULT_MISS: &str = "miss";

/// Bucket upper bounds for a latency histogram, in seconds.
///
/// Covers latencies from one millisecond to two minutes.
pub const LATENCY_SECONDS_BOUNDARIES: &[f64] = &[
    0.001, 0.003, 0.01, 0.03, 0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 60.0, 120.0,
];

/// Bucket upper bounds for histograms over small counts.
pub const SMALL_COUNT_BOUNDARIES: &[f64] = &[1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0];

pub(crate) fn seconds_from_ms(milliseconds: u64) -> f64 {
    milliseconds as f64 / 1_000.0
}

/// Registers instruments used by the runtime.
///
/// Embedders may adapt this trait to an existing metrics registry. The runtime
/// registers each instrument once and uses the returned handles on hot paths.
///
/// Registering the same `(name, labels)` pair twice returns a handle to the
/// same underlying value.
///
/// Static names and labels prevent unbounded runtime values from increasing
/// metric cardinality.
///
/// Several runtimes may report to one recorder. A count that each of them
/// has a part of is an up-down counter, which every runtime changes by its
/// own part, so the counter reads their sum. A gauge is the value of one
/// object, and two objects that set one gauge overwrite each other.
pub trait MetricsRecorder: Send + Sync + 'static {
    /// Registers a monotonically increasing count.
    fn register_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn CounterHandle>;

    /// Registers a value that its one owner sets.
    fn register_gauge(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn GaugeHandle>;

    /// Registers a count that rises and falls by the changes reported to it.
    fn register_up_down_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn UpDownCounterHandle>;

    /// Registers a distribution over `boundaries`, which are inclusive
    /// bucket upper bounds in ascending order.
    fn register_histogram(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
        boundaries: &'static [f64],
    ) -> Arc<dyn HistogramHandle>;
}

/// A registered counter.
pub trait CounterHandle: Send + Sync {
    /// Adds `value` to the count.
    fn increment(&self, value: u64);
}

/// A registered gauge.
pub trait GaugeHandle: Send + Sync {
    /// Replaces the reported value.
    fn set(&self, value: i64);
}

/// A registered up-down counter.
pub trait UpDownCounterHandle: Send + Sync {
    /// Adds `value`, which may be negative, to the count.
    fn increment(&self, value: i64);
}

/// One owner's share of a count that several owners report to one up-down
/// counter, such as one runtime's open sessions among those of every runtime
/// on a recorder.
///
/// The counter reads the sum of the shares. Dropping a share subtracts what
/// is left of it, so an owner that goes away takes its part out of the sum.
///
/// The counter is caller code, so call [`Self::add`] and [`Self::set`]
/// without a lock that the counter's code could take.
pub struct CountShare {
    share: AtomicI64,
    counter: Arc<dyn UpDownCounterHandle>,
}

impl CountShare {
    /// Creates a share of zero of `counter`.
    pub fn new(counter: Arc<dyn UpDownCounterHandle>) -> Self {
        Self {
            share: AtomicI64::new(0),
            counter,
        }
    }

    /// Adds `change`, which may be negative, to the share and to the counter.
    pub fn add(&self, change: i64) {
        if change != 0 {
            self.share.fetch_add(change, Ordering::Relaxed);
            self.counter.increment(change);
        }
    }

    /// Moves the share to `value`, and the counter by the difference.
    pub fn set(&self, value: i64) {
        let before = self.share.swap(value, Ordering::Relaxed);
        if value != before {
            self.counter.increment(value - before);
        }
    }
}

impl Drop for CountShare {
    fn drop(&mut self) {
        let left = *self.share.get_mut();
        if left != 0 {
            self.counter.increment(-left);
        }
    }
}

impl std::fmt::Debug for CountShare {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CountShare")
            .field("share", &self.share)
            .finish_non_exhaustive()
    }
}

/// A registered histogram.
pub trait HistogramHandle: Send + Sync {
    /// Files one observation.
    fn record(&self, value: f64);
}

/// The recorder that discards everything, and the runtime's default.
///
/// Its handles are shared singletons whose methods are empty, so a runtime
/// built without a recorder pays one virtual call per report and allocates
/// nothing.
#[derive(Debug, Default)]
pub struct NoopMetricsRecorder;

impl MetricsRecorder for NoopMetricsRecorder {
    fn register_counter(
        &self,
        _name: &'static str,
        _description: &'static str,
        _labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn CounterHandle> {
        Arc::clone(&NOOP_COUNTER)
    }

    fn register_gauge(
        &self,
        _name: &'static str,
        _description: &'static str,
        _labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn GaugeHandle> {
        Arc::clone(&NOOP_GAUGE)
    }

    fn register_up_down_counter(
        &self,
        _name: &'static str,
        _description: &'static str,
        _labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn UpDownCounterHandle> {
        Arc::clone(&NOOP_UP_DOWN_COUNTER)
    }

    fn register_histogram(
        &self,
        _name: &'static str,
        _description: &'static str,
        _labels: &[(&'static str, &'static str)],
        _boundaries: &'static [f64],
    ) -> Arc<dyn HistogramHandle> {
        Arc::clone(&NOOP_HISTOGRAM)
    }
}

/// The handles that every registration with [`NoopMetricsRecorder`] returns.
static NOOP_COUNTER: LazyLock<Arc<dyn CounterHandle>> = LazyLock::new(|| Arc::new(NoopInstrument));
static NOOP_GAUGE: LazyLock<Arc<dyn GaugeHandle>> = LazyLock::new(|| Arc::new(NoopInstrument));
static NOOP_UP_DOWN_COUNTER: LazyLock<Arc<dyn UpDownCounterHandle>> =
    LazyLock::new(|| Arc::new(NoopInstrument));
static NOOP_HISTOGRAM: LazyLock<Arc<dyn HistogramHandle>> =
    LazyLock::new(|| Arc::new(NoopInstrument));

struct NoopInstrument;

impl CounterHandle for NoopInstrument {
    fn increment(&self, _value: u64) {}
}

impl GaugeHandle for NoopInstrument {
    fn set(&self, _value: i64) {}
}

impl UpDownCounterHandle for NoopInstrument {
    fn increment(&self, _value: i64) {}
}

impl HistogramHandle for NoopInstrument {
    fn record(&self, _value: f64) {}
}

/// Identity of one registered instrument: its name and its label set.
///
/// Labels are sorted at registration, so two registrations that name the
/// same labels in different orders are the same instrument.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct InstrumentKey {
    name: &'static str,
    labels: Vec<(&'static str, &'static str)>,
}

impl InstrumentKey {
    fn new(name: &'static str, labels: &[(&'static str, &'static str)]) -> Self {
        let mut labels = labels.to_vec();
        labels.sort_unstable();
        Self { name, labels }
    }
}

/// In-process metrics recorder backed by atomic values.
#[derive(Debug, Default)]
pub struct DefaultMetricsRecorder {
    registry: Mutex<BTreeMap<InstrumentKey, RegisteredInstrument>>,
}

#[derive(Debug, Clone)]
enum RegisteredInstrument {
    Counter(Arc<CounterValue>),
    Gauge(Arc<GaugeValue>),
    UpDownCounter(Arc<UpDownCounterValue>),
    Histogram(Arc<HistogramValue>),
}

impl DefaultMetricsRecorder {
    /// Creates an empty recorder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Reads every registered instrument's current value.
    ///
    /// Instruments are read independently, so a snapshot is not atomic across
    /// all values.
    pub fn snapshot(&self) -> MetricsSnapshot {
        let registry = self
            .registry
            .lock()
            .expect("the instrument registry lock should not be poisoned");
        MetricsSnapshot {
            entries: registry
                .iter()
                .map(|(key, instrument)| MetricEntry {
                    name: key.name,
                    labels: key.labels.clone(),
                    description: instrument.description(),
                    value: instrument.value(),
                })
                .collect(),
        }
    }

    /// Returns the instrument registered under `name` and `labels`,
    /// installing `fresh` if there is none.
    ///
    /// # Panics
    ///
    /// Panics if `name` and `labels` are registered as another kind.
    fn register(
        &self,
        name: &'static str,
        labels: &[(&'static str, &'static str)],
        fresh: RegisteredInstrument,
    ) -> RegisteredInstrument {
        let expected_kind = fresh.kind();
        let registered = self
            .registry
            .lock()
            .expect("the instrument registry lock should not be poisoned")
            .entry(InstrumentKey::new(name, labels))
            .or_insert(fresh)
            .clone();
        assert!(
            registered.kind() == expected_kind,
            "metric `{name}` is registered as a {} and can't be registered as a {expected_kind}",
            registered.kind()
        );
        registered
    }
}

impl RegisteredInstrument {
    fn counter(self) -> Option<Arc<CounterValue>> {
        match self {
            Self::Counter(counter) => Some(counter),
            _ => None,
        }
    }

    fn gauge(self) -> Option<Arc<GaugeValue>> {
        match self {
            Self::Gauge(gauge) => Some(gauge),
            _ => None,
        }
    }

    fn up_down_counter(self) -> Option<Arc<UpDownCounterValue>> {
        match self {
            Self::UpDownCounter(counter) => Some(counter),
            _ => None,
        }
    }

    fn histogram(self) -> Option<Arc<HistogramValue>> {
        match self {
            Self::Histogram(histogram) => Some(histogram),
            _ => None,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Self::Counter(_) => "counter",
            Self::Gauge(_) => "gauge",
            Self::UpDownCounter(_) => "up-down counter",
            Self::Histogram(_) => "histogram",
        }
    }

    fn description(&self) -> &'static str {
        match self {
            Self::Counter(counter) => counter.description,
            Self::Gauge(gauge) => gauge.description,
            Self::UpDownCounter(counter) => counter.description,
            Self::Histogram(histogram) => histogram.description,
        }
    }

    fn value(&self) -> MetricValue {
        match self {
            Self::Counter(counter) => MetricValue::Counter(counter.value.load(Ordering::Relaxed)),
            Self::Gauge(gauge) => MetricValue::Gauge(gauge.value.load(Ordering::Relaxed)),
            Self::UpDownCounter(counter) => {
                MetricValue::UpDownCounter(counter.value.load(Ordering::Relaxed))
            }
            Self::Histogram(histogram) => histogram.value(),
        }
    }
}

impl MetricsRecorder for DefaultMetricsRecorder {
    fn register_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn CounterHandle> {
        let fresh = RegisteredInstrument::Counter(Arc::new(CounterValue::new(description)));
        self.register(name, labels, fresh)
            .counter()
            .expect("`register` checked the instrument's kind")
    }

    fn register_gauge(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn GaugeHandle> {
        let fresh = RegisteredInstrument::Gauge(Arc::new(GaugeValue::new(description)));
        self.register(name, labels, fresh)
            .gauge()
            .expect("`register` checked the instrument's kind")
    }

    fn register_up_down_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn UpDownCounterHandle> {
        let fresh =
            RegisteredInstrument::UpDownCounter(Arc::new(UpDownCounterValue::new(description)));
        self.register(name, labels, fresh)
            .up_down_counter()
            .expect("`register` checked the instrument's kind")
    }

    fn register_histogram(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
        boundaries: &'static [f64],
    ) -> Arc<dyn HistogramHandle> {
        let fresh =
            RegisteredInstrument::Histogram(Arc::new(HistogramValue::new(description, boundaries)));
        self.register(name, labels, fresh)
            .histogram()
            .expect("`register` checked the instrument's kind")
    }
}

#[derive(Debug)]
struct CounterValue {
    description: &'static str,
    value: AtomicU64,
}

impl CounterValue {
    fn new(description: &'static str) -> Self {
        Self {
            description,
            value: AtomicU64::new(0),
        }
    }
}

impl CounterHandle for CounterValue {
    fn increment(&self, value: u64) {
        self.value.fetch_add(value, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct GaugeValue {
    description: &'static str,
    value: AtomicI64,
}

impl GaugeValue {
    fn new(description: &'static str) -> Self {
        Self {
            description,
            value: AtomicI64::new(0),
        }
    }
}

impl GaugeHandle for GaugeValue {
    fn set(&self, value: i64) {
        self.value.store(value, Ordering::Relaxed);
    }
}

#[derive(Debug)]
struct UpDownCounterValue {
    description: &'static str,
    value: AtomicI64,
}

impl UpDownCounterValue {
    fn new(description: &'static str) -> Self {
        Self {
            description,
            value: AtomicI64::new(0),
        }
    }
}

impl UpDownCounterHandle for UpDownCounterValue {
    fn increment(&self, value: i64) {
        self.value.fetch_add(value, Ordering::Relaxed);
    }
}

/// A fixed-boundary histogram over atomics.
///
/// The sum accumulates as a fixed-point integer stepping by one millionth
/// rather than as a float: every value this runtime files is a duration in
/// seconds or a small count, both of which that step has exactly at the
/// scales involved, and integer addition needs no compare-and-swap loop the
/// way a float sum would. A negative observation cannot arise from any
/// instrument here and contributes nothing to the sum if one ever does.
#[derive(Debug)]
struct HistogramValue {
    description: &'static str,
    boundaries: &'static [f64],
    /// One counter per boundary plus one for the overflow bucket.
    bucket_counts: Vec<AtomicU64>,
    count: AtomicU64,
    sum_millionths: AtomicU64,
}

impl HistogramValue {
    fn new(description: &'static str, boundaries: &'static [f64]) -> Self {
        Self {
            description,
            boundaries,
            bucket_counts: (0..=boundaries.len()).map(|_| AtomicU64::new(0)).collect(),
            count: AtomicU64::new(0),
            sum_millionths: AtomicU64::new(0),
        }
    }

    fn value(&self) -> MetricValue {
        MetricValue::Histogram {
            boundaries: self.boundaries,
            bucket_counts: self
                .bucket_counts
                .iter()
                .map(|bucket| bucket.load(Ordering::Relaxed))
                .collect(),
            count: self.count.load(Ordering::Relaxed),
            sum: self.sum_millionths.load(Ordering::Relaxed) as f64 / 1_000_000.0,
        }
    }
}

impl HistogramHandle for HistogramValue {
    fn record(&self, value: f64) {
        let bucket = self
            .boundaries
            .iter()
            .position(|boundary| value <= *boundary)
            .unwrap_or(self.boundaries.len());
        self.bucket_counts[bucket].fetch_add(1, Ordering::Relaxed);
        self.count.fetch_add(1, Ordering::Relaxed);
        if value > 0.0 {
            #[expect(
                clippy::cast_possible_truncation,
                reason = "a float-to-integer `as` saturates, and no `try_from` exists for it"
            )]
            let millionths = (value * 1_000_000.0).round().min(u64::MAX as f64) as u64;
            self.sum_millionths.fetch_add(millionths, Ordering::Relaxed);
        }
    }
}

/// One instrument's current reading.
#[derive(Debug, Clone, PartialEq)]
pub enum MetricValue {
    /// A monotonically increasing count.
    Counter(u64),
    /// A value that its one owner sets.
    Gauge(i64),
    /// A count that rises and falls by the changes reported to it.
    UpDownCounter(i64),
    /// A fixed-boundary distribution.
    Histogram {
        /// Inclusive bucket upper bounds, ascending.
        boundaries: &'static [f64],
        /// Observations per bucket, one longer than `boundaries`: the last
        /// entry counts observations above the highest boundary.
        bucket_counts: Vec<u64>,
        /// Observations filed.
        count: u64,
        /// Sum of the observed values.
        sum: f64,
    },
}

/// One instrument in a snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricEntry {
    /// The instrument's dotted name.
    pub name: &'static str,
    /// Its label set, sorted by key.
    pub labels: Vec<(&'static str, &'static str)>,
    /// What the instrument measures, as given at registration.
    pub description: &'static str,
    /// The reading.
    pub value: MetricValue,
}

/// Every instrument a [`DefaultMetricsRecorder`] keeps, read at one moment.
///
/// Entries are ordered by name and then by labels, so a host that renders a
/// snapshot renders it deterministically without sorting again.
#[derive(Debug, Clone, PartialEq)]
pub struct MetricsSnapshot {
    entries: Vec<MetricEntry>,
}

impl MetricsSnapshot {
    /// Returns every entry, ordered by name and then by labels.
    pub fn all(&self) -> &[MetricEntry] {
        &self.entries
    }

    /// Returns the entries registered under `name`, one per label set.
    pub fn by_name<'snapshot>(
        &'snapshot self,
        name: &'snapshot str,
    ) -> impl Iterator<Item = &'snapshot MetricEntry> + 'snapshot {
        self.entries.iter().filter(move |entry| entry.name == name)
    }
}

#[cfg(test)]
mod tests;
