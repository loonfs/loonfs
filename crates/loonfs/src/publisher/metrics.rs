//! The instruments of the publication service.

use crate::metrics::labels::{LabeledCounters, MetricLabel};
use crate::metrics::{
    seconds_from_ms, CountGauge, CounterHandle, GaugeHandle, HistogramHandle, MetricsRecorder,
    LATENCY_SECONDS_BOUNDARIES, RESULT_ERROR, RESULT_OK, SMALL_COUNT_BOUNDARIES,
};
use std::sync::Arc;

/// Bucket upper bounds for the segments that a fold's manifest lists. By
/// estimate from the format spec's example of a compacted namespace (about
/// 700 segments in a 440 KiB manifest), a manifest at the 512 MiB manifest
/// limit lists about 830,000 segments, so the last bound is above it. Many
/// small runs reach the limit with fewer segments.
const FOLD_MANIFEST_SEGMENT_BOUNDARIES: &[f64] = &[
    64.0, 256.0, 1024.0, 4096.0, 16384.0, 65536.0, 262144.0, 1048576.0,
];

/// The closed outcome vocabulary for a publication delivered to its caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublishOutcome {
    Ok,
    Error,
}

impl PublishOutcome {
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Ok => RESULT_OK,
            Self::Error => RESULT_ERROR,
        }
    }
}

impl MetricLabel for PublishOutcome {
    const VALUES: &'static [Self] = &[Self::Ok, Self::Error];

    fn as_str(self) -> &'static str {
        PublishOutcome::as_str(self)
    }
}

/// Publication instruments. Every label here is closed and known at
/// construction, so all of them register once.
pub(crate) struct PublisherInstruments {
    batches: Arc<dyn CounterHandle>,
    wal_folds: Arc<dyn CounterHandle>,
    wal_fold_seconds: Arc<dyn HistogramHandle>,
    fold_manifest_segments: Arc<dyn HistogramHandle>,
    write_stop_waits: Arc<dyn CounterHandle>,
    write_stop_wait_seconds: Arc<dyn HistogramHandle>,
    write_stop_refusals: Arc<dyn CounterHandle>,
    tail_replays: Arc<dyn CounterHandle>,
    batch_size: Arc<dyn HistogramHandle>,
    /// The candidates queued at every namespace publisher of the runtime.
    queued_candidates: CountGauge,
    sessions_open: Arc<dyn GaugeHandle>,
    panics: Arc<dyn CounterHandle>,
    displacements: Arc<dyn CounterHandle>,
    publishes: LabeledCounters<PublishOutcome>,
}

impl PublisherInstruments {
    pub(crate) fn register(recorder: &dyn MetricsRecorder) -> Self {
        Self {
            batches: recorder.register_counter(
                "loonfs.publisher.batches",
                "Mutation batches taken for publication",
                &[],
            ),
            wal_folds: recorder.register_counter(
                "loonfs.publisher.wal_folds",
                "WAL tails folded by namespace publishers",
                &[],
            ),
            wal_fold_seconds: recorder.register_histogram(
                "loonfs.publisher.wal_fold_seconds",
                "Duration of a WAL-tail fold in seconds",
                &[],
                LATENCY_SECONDS_BOUNDARIES,
            ),
            fold_manifest_segments: recorder.register_histogram(
                "loonfs.publisher.fold_manifest_segments",
                "Segments that the manifest of an ordinary fold that published lists",
                &[],
                FOLD_MANIFEST_SEGMENT_BOUNDARIES,
            ),
            write_stop_waits: recorder.register_counter(
                "loonfs.publisher.write_stop_waits",
                "Commits that waited in a namespace's queue at the write stop for a fold",
                &[],
            ),
            write_stop_wait_seconds: recorder.register_histogram(
                "loonfs.publisher.write_stop_wait_seconds",
                "Duration of a namespace queue's wait at the write stop in seconds",
                &[],
                LATENCY_SECONDS_BOUNDARIES,
            ),
            write_stop_refusals: recorder.register_counter(
                "loonfs.publisher.write_stop_refusals",
                "Commits refused because they waited for the whole write-stop wait",
                &[],
            ),
            tail_replays: recorder.register_counter(
                "loonfs.publisher.tail_replays",
                "Publishes that read the WAL tail from the store because the writer session had no position to start from",
                &[],
            ),
            batch_size: recorder.register_histogram(
                "loonfs.publisher.batch_size",
                "Candidates in one published batch",
                &[],
                SMALL_COUNT_BOUNDARIES,
            ),
            queued_candidates: CountGauge::new(recorder.register_gauge(
                "loonfs.publisher.queue_depth",
                "Candidates queued at every namespace publisher and not yet taken",
                &[],
            )),
            sessions_open: recorder.register_gauge(
                "loonfs.publisher.sessions_open",
                "Namespace writer sessions that a handle holds or whose admitted work is still running",
                &[],
            ),
            panics: recorder.register_counter(
                "loonfs.publisher.panics",
                "Publisher tasks that panicked",
                &[],
            ),
            displacements: recorder.register_counter(
                "loonfs.publisher.displacements",
                "Writer sessions that found another writer's newer epoch and were fenced",
                &[],
            ),
            publishes: LabeledCounters::register(
                recorder,
                "loonfs.publisher.publishes",
                "Publication results delivered to their callers",
                "result",
                &[],
            ),
        }
    }

    /// Moves one namespace's share of the queued candidates from `before`
    /// to `after`. The caller holds the namespace's state lock, so the
    /// namespace's changes apply in order and the total never falls below
    /// zero, and reports with [`Self::queue_depth`] once the lock is released.
    pub(crate) fn move_queued_candidates(&self, before: usize, after: usize) {
        if after >= before {
            self.queued_candidates.add(after - before);
        } else {
            self.queued_candidates.sub(before - after);
        }
    }

    /// Reports the candidates queued at every namespace and not yet taken.
    pub(crate) fn queue_depth(&self) {
        self.queued_candidates.report();
    }

    pub(crate) fn sessions(&self, open: usize) {
        self.sessions_open
            .set(i64::try_from(open).unwrap_or(i64::MAX));
    }

    /// Reports one publisher task that panicked.
    pub(crate) fn panic(&self) {
        self.panics.increment(1);
    }

    /// Reports one writer session that another writer fenced.
    pub(crate) fn displacement(&self) {
        self.displacements.increment(1);
    }

    /// Reports one batch taken for publication.
    pub(crate) fn batch(&self, batch_size: usize) {
        self.batches.increment(1);
        self.batch_size.record(batch_size as f64);
    }

    /// Reports one WAL-tail fold on the publication path that published a
    /// manifest.
    pub(crate) fn wal_fold(&self) {
        self.wal_folds.increment(1);
    }

    pub(crate) fn wal_fold_duration(&self, elapsed_ms: u64) {
        self.wal_fold_seconds.record(seconds_from_ms(elapsed_ms));
    }

    /// Reports the segments that the manifest of one ordinary fold that
    /// published lists. The fold of what arrived, which a retention advance
    /// or a deletion publishes while commits pause, isn't reported, because
    /// the ordinary fold just before it reports nearly the same manifest.
    pub(crate) fn fold_manifest_segments(&self, segments: usize) {
        self.fold_manifest_segments.record(segments as f64);
    }

    /// Reports commits that waited in the queue at the write stop for the
    /// first time.
    pub(crate) fn write_stop_wait(&self, commits: u64) {
        self.write_stop_waits.increment(commits);
    }

    /// Reports one wait of a namespace's queue at the write stop.
    pub(crate) fn write_stop_wait_duration(&self, elapsed_ms: u64) {
        self.write_stop_wait_seconds
            .record(seconds_from_ms(elapsed_ms));
    }

    /// Reports commits that returned `maintenance_required` because they
    /// waited for the whole write-stop wait.
    pub(crate) fn write_stop_refusal(&self, commits: u64) {
        self.write_stop_refusals.increment(commits);
    }

    pub(crate) fn tail_replay(&self) {
        self.tail_replays.increment(1);
    }

    /// Reports one publication result delivered to its caller.
    pub(crate) fn publish(&self, outcome: PublishOutcome) {
        self.publishes.get(outcome).increment(1);
    }
}
