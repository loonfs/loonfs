//! The instruments of the publication service.

use crate::metrics::labels::{LabeledCounters, MetricLabel};
use crate::metrics::{
    seconds_from_ms, CountShare, CounterHandle, HistogramHandle, MetricsRecorder,
    LATENCY_SECONDS_BOUNDARIES, RESULT_ERROR, RESULT_OK, SMALL_COUNT_BOUNDARIES,
};
use std::sync::Arc;

/// Bucket upper bounds, in bytes, for the document of a manifest that a
/// writer session published: 64 KiB to 512 MiB, the manifest limit
/// (`MAX_NAMESPACE_MANIFEST_BYTES`), and one bound above it, so a document at
/// the limit falls in a bucket of its own.
const MANIFEST_DOCUMENT_BYTES_BOUNDARIES: &[f64] = &[
    65536.0,
    262144.0,
    1048576.0,
    4194304.0,
    16777216.0,
    67108864.0,
    134217728.0,
    268435456.0,
    402653184.0,
    536870912.0,
    1073741824.0,
];

// The second-to-last bound is the manifest limit.
const _: () = assert!(loonfs_types::format::manifest::MAX_NAMESPACE_MANIFEST_BYTES == 536_870_912);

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
    manifest_document_bytes: Arc<dyn HistogramHandle>,
    write_stop_waits: Arc<dyn CounterHandle>,
    write_stop_wait_seconds: Arc<dyn HistogramHandle>,
    write_stop_refusals: Arc<dyn CounterHandle>,
    tail_replays: Arc<dyn CounterHandle>,
    batch_size: Arc<dyn HistogramHandle>,
    /// The runtime's share of the candidates queued at every namespace
    /// publisher of every runtime on the recorder.
    queued_candidates: CountShare,
    /// The runtime's share of the open writer sessions of every runtime on
    /// the recorder.
    sessions_open: CountShare,
    panics: Arc<dyn CounterHandle>,
    sessions_fenced: Arc<dyn CounterHandle>,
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
            manifest_document_bytes: recorder.register_histogram(
                "loonfs.publisher.manifest_document_bytes",
                "Decompressed document bytes of a manifest that a writer session published",
                &[],
                MANIFEST_DOCUMENT_BYTES_BOUNDARIES,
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
            queued_candidates: CountShare::new(recorder.register_up_down_counter(
                "loonfs.publisher.queue_depth",
                "Candidates queued at every namespace publisher and not yet taken",
                &[],
            )),
            sessions_open: CountShare::new(recorder.register_up_down_counter(
                "loonfs.publisher.sessions_open",
                "Namespace writer sessions that a handle holds or whose admitted work is still running",
                &[],
            )),
            panics: recorder.register_counter(
                "loonfs.publisher.panics",
                "Publisher tasks that panicked",
                &[],
            ),
            sessions_fenced: recorder.register_counter(
                "loonfs.publisher.sessions_fenced",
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

    /// Reports a change in the candidates queued at one namespace and not
    /// yet taken. Changes from different threads reach the counter in any
    /// order, so a reading can be briefly without a change that is on its
    /// way.
    pub(crate) fn queued_candidates(&self, change: i64) {
        self.queued_candidates.add(change);
    }

    /// Reports one writer session that entered the runtime's table.
    pub(crate) fn session_opened(&self) {
        self.sessions_open.add(1);
    }

    /// Reports one writer session that left the runtime's table.
    pub(crate) fn session_removed(&self) {
        self.sessions_open.add(-1);
    }

    /// Reports one publisher task that panicked.
    pub(crate) fn panic(&self) {
        self.panics.increment(1);
    }

    /// Reports one writer session that another writer fenced.
    pub(crate) fn session_fenced(&self) {
        self.sessions_fenced.increment(1);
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

    /// Reports the decompressed document bytes of one manifest that a writer
    /// session published, the length that the manifest limit applies to.
    pub(crate) fn manifest_document_bytes(&self, document_bytes: usize) {
        self.manifest_document_bytes.record(document_bytes as f64);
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
