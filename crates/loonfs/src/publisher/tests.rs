//! Publisher batching, shutdown, retry, and observability tests.

use super::admission::{AdmittedWaiter, PublicationAdmission};
use super::queue::{queued_candidates, PreparedCandidate};
use super::*;
use crate::content_tokens::ContentTokenError;
use crate::execution_budget::BudgetPermit;
use crate::metrics::DefaultMetricsRecorder;
use crate::publish::{CommitCandidate, CommitIntent, ContentPreparationError, FilesystemOperation};
use crate::{
    ConfiguredObjectStoreKind, ErrorCode, ExecutionBudget, MetadataCache,
    SharedObjectStore as SharedStore, TraceMode,
};
use crate::{CoreError, DeleteNamespaceOptions, DeleteNamespaceResponse, Error, FoldWalOutcome};
use async_trait::async_trait;
use bytes::Bytes;
use loonfs_core::limits::{FOLD_AT_WAL_OBJECTS, MAX_UNFOLDED_WAL_OBJECTS};
use loonfs_core::publish::RecordedCommit;
use loonfs_core::test_support::WriterAt;
use loonfs_objectstore::keys::{metadata_manifest_prefix, wal_prefix};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{ObjectMetadata, ObjectStore, ObjectStoreError, PutMode};
use loonfs_test_support::clock::{bounded, ManualClock};
use loonfs_test_support::stores::{
    delegate_object_store, BlockingStore, FailStore, InjectedError, KeyPredicate,
    NamespaceOverlapStore, OperationContext, OperationKind, OperationSelector, RecordingStore,
};
use loonfs_types::format::wal::decode_wal_object_envelope_zstd;
use loonfs_types::format::wal::{MAX_WAL_OBJECT_BYTES, WAL_OBJECT_OVERHEAD_BYTES};
use loonfs_types::Commit;
use loonfs_types::CommitId;
use loonfs_types::{AbsolutePath, ActorId, CommitSeq, DestinationBehavior};
use std::assert_matches;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::Condvar;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

fn is_publication(bytes: &[u8]) -> bool {
    decode_wal_object_envelope_zstd(bytes).is_ok_and(|wal| {
        matches!(
            wal.payload().body,
            loonfs_types::format::wal::WalObjectBody::Commits(_)
        )
    }) || loonfs_types::format::manifest::decode_namespace_manifest_json(bytes)
        .is_ok_and(|manifest| manifest.payload().status.is_deleted())
}

fn is_fold(operation: &OperationContext<'_>) -> bool {
    match operation.kind() {
        OperationKind::Put {
            bytes,
            mode: PutMode::CreateIfAbsent,
        } => loonfs_types::format::manifest::decode_namespace_manifest_json(bytes).is_ok_and(
            |manifest| {
                manifest.payload().folded_wal_no.0 > 0 && !manifest.payload().status.is_deleted()
            },
        ),
        _ => false,
    }
}

/// Whether `operation` is the put of a fold's manifest whose head is
/// `head_seq`.
fn is_fold_at(operation: &OperationContext<'_>, head_seq: CommitSeq) -> bool {
    is_fold(operation)
        && matches!(operation.kind(), OperationKind::Put { bytes, .. }
            if loonfs_types::format::manifest::decode_namespace_manifest_json(bytes)
                .is_ok_and(|manifest| manifest.payload().head_seq == head_seq))
}

fn blocking_fold_store<S>(inner: S, prefix: String) -> BlockingStore<S> {
    BlockingStore::matching(inner, move |operation| {
        operation.key().starts_with(&prefix) && is_fold(operation)
    })
}

fn blocking_publication_store(
    root: impl AsRef<Path>,
    namespace_id: &NamespaceId,
) -> BlockingStore<LocalFsStore> {
    blocking_publications(
        LocalFsStore::new(root.as_ref()).expect("store"),
        namespace_id,
    )
}

/// Wraps `inner` so that a test can park the namespace's publication puts.
fn blocking_publications<S>(inner: S, namespace_id: &NamespaceId) -> BlockingStore<S> {
    let prefix = loonfs_objectstore::keys::namespace_prefix(namespace_id);
    BlockingStore::matching(inner, move |operation| {
        operation.key().starts_with(&prefix)
            && matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes))
    })
}

#[derive(Debug)]
struct PanicWalPutStore {
    inner: LocalFsStore,
    namespace_prefix: String,
    gate: Arc<PanicGate>,
}

#[derive(Debug)]
struct PanicGate {
    state: Mutex<PanicGateState>,
    cvar: Condvar,
}

#[derive(Debug)]
struct PanicGateState {
    armed: bool,
    /// Whether the armed put stores its object before it panics, instead of
    /// waiting until the test opens the gate and panicking before it stores
    /// anything.
    after_put: bool,
    entered: bool,
    released: bool,
}

impl PanicWalPutStore {
    fn new(root: impl AsRef<Path>, namespace_id: &NamespaceId) -> Self {
        Self {
            inner: LocalFsStore::new(root.as_ref()).expect("store"),
            namespace_prefix: loonfs_objectstore::keys::namespace_prefix(namespace_id),
            gate: Arc::new(PanicGate {
                state: Mutex::new(PanicGateState {
                    armed: false,
                    after_put: false,
                    entered: false,
                    released: false,
                }),
                cvar: Condvar::new(),
            }),
        }
    }

    fn arm_blocking_panic(&self) {
        let mut state = self.gate.lock_state();
        state.armed = true;
        state.after_put = false;
        state.entered = false;
        state.released = false;
    }

    /// Arms the next WAL publication put to store its object and then panic,
    /// without waiting until the test opens the gate.
    fn arm_panic_after_put(&self) {
        let mut state = self.gate.lock_state();
        state.armed = true;
        state.after_put = true;
    }

    async fn wait_until_blocked(&self) {
        let gate = self.gate.clone();
        tokio::task::spawn_blocking(move || {
            let mut state = gate.lock_state();
            while !state.entered {
                state = gate
                    .cvar
                    .wait(state)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        })
        .await
        .expect("wait for blocked WAL put");
    }

    fn release_into_panic(&self) {
        let mut state = self.gate.lock_state();
        state.released = true;
        self.gate.cvar.notify_all();
    }
}

impl PanicGate {
    // The injected panic poisons this mutex by design; later store calls
    // must keep working, so recover instead of unwrapping.
    fn lock_state(&self) -> std::sync::MutexGuard<'_, PanicGateState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[async_trait]
impl ObjectStore for PanicWalPutStore {
    delegate_object_store!(self => self.inner; except put);

    async fn put(
        &self,
        key: &str,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<ObjectMetadata, ObjectStoreError> {
        let panics_after_put = if key.starts_with(&self.namespace_prefix)
            && matches!(mode, PutMode::CreateIfAbsent)
            && is_publication(&bytes)
        {
            let gate = self.gate.clone();
            tokio::task::spawn_blocking(move || {
                let mut state = gate.lock_state();
                if !state.armed {
                    return false;
                }
                state.armed = false;
                if state.after_put {
                    return true;
                }
                state.entered = true;
                gate.cvar.notify_all();
                while !state.released {
                    state = gate
                        .cvar
                        .wait(state)
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                }
                panic!("injected publish task panic");
            })
            .await
            .expect("WAL put gate task")
        } else {
            false
        };
        let stored = self.inner.put(key, bytes, mode).await;
        if panics_after_put {
            panic!("injected publish task panic after the put");
        }
        stored
    }
}

fn lost_wal_put_ack_store(
    root: impl AsRef<Path>,
    namespace_id: &NamespaceId,
) -> FailStore<LocalFsStore> {
    let prefix = wal_prefix(namespace_id);
    FailStore::matching(LocalFsStore::new(root.as_ref()).expect("store"), move |operation| {
        operation.key().starts_with(&prefix) && matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes))
    }, InjectedError::Transport("lost WAL put acknowledgement".to_owned())).apply_then_fail()
}

/// The settings and the clocks of a test writer runtime.
struct TestCore {
    config: crate::RuntimeConfig,
    execution_budget: ExecutionBudget,
    run_policy: loonfs_core::MetadataRunPolicy,
    timer: Arc<dyn loonfs_types::MonotonicTimer>,
    wall_clock: Arc<dyn crate::WallClock>,
    /// The recorder of the runtime's metrics, or `None` to record none.
    metrics_recorder: Option<Arc<DefaultMetricsRecorder>>,
}

impl Default for TestCore {
    fn default() -> Self {
        Self {
            config: crate::RuntimeConfig {
                min_publish_interval_ms: TEST_PACING_MS,
                trace_mode: TraceMode::Remote,
                ..crate::RuntimeConfig::default()
            },
            execution_budget: ExecutionBudget::default(),
            run_policy: loonfs_core::MetadataRunPolicy::default(),
            timer: Arc::new(loonfs_types::StdMonotonicTimer::default()),
            wall_clock: Arc::new(loonfs_core::time::SystemWallClock),
            metrics_recorder: None,
        }
    }
}

impl TestCore {
    /// Returns the settings of a runtime whose publishers aren't paced.
    fn unpaced() -> Self {
        let mut core = Self::default();
        core.config.min_publish_interval_ms = 0;
        core
    }

    /// Builds a writer runtime over `store` with these settings and clocks.
    async fn writer(self, store: SharedStore) -> crate::LoonFs<crate::Writable> {
        let builder = crate::LoonFs::builder_with_store(store, crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .config(self.config)
            .execution_budget(self.execution_budget)
            .run_policy(self.run_policy)
            .monotonic_timer(self.timer)
            .wall_clock(self.wall_clock)
            .store_kind(ConfiguredObjectStoreKind::LocalFs);
        let builder = match self.metrics_recorder {
            Some(recorder) => builder.metrics_recorder(recorder),
            None => builder,
        };
        builder
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor())
    }
}

/// A writer runtime and an open namespace, which a test keeps alive while it
/// drives the session.
struct TestSession {
    _writer: crate::LoonFs<crate::Writable>,
    _namespace: crate::Namespace<crate::Writable>,
}

/// Returns the session's publisher of a new namespace in `store`, in a
/// writer runtime with the settings and the clocks of `core`. The session is
/// in its runtime's table, as every session of a runtime is.
async fn session_publisher(
    store: SharedStore,
    namespace_id: &NamespaceId,
    core: TestCore,
) -> (TestSession, NamespacePublisher) {
    let writer = core.writer(store).await;
    writer
        .create_namespace(namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace");
    let publisher = namespace.session().publisher.clone();
    (
        TestSession {
            _writer: writer,
            _namespace: namespace,
        },
        publisher,
    )
}

async fn test_writer(store: SharedStore) -> crate::LoonFs<crate::Writable> {
    test_writer_with_interval(
        store,
        crate::RuntimeConfig::default().min_publish_interval_ms,
    )
    .await
}

async fn test_writer_with_interval(
    store: SharedStore,
    min_publish_interval_ms: u64,
) -> crate::LoonFs<crate::Writable> {
    crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms,
            trace_mode: TraceMode::Remote,
            ..crate::RuntimeConfig::default()
        })
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

async fn test_writer_with_cache(
    store: SharedStore,
    metadata_cache: MetadataCache,
    recorder: Arc<DefaultMetricsRecorder>,
) -> crate::LoonFs<crate::Writable> {
    crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            trace_mode: TraceMode::Remote,
            ..crate::RuntimeConfig::default()
        })
        .metadata_cache(metadata_cache)
        .metrics_recorder(recorder)
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

fn counter(recorder: &DefaultMetricsRecorder, name: &str) -> u64 {
    crate::test_support::counter(&recorder.snapshot(), name, &[])
}

/// Bootstraps `namespaces` under `writer` and publishes one directory into
/// each, in order, so the cache's recency order is the namespace order.
/// The sessions stay in the table while the caller holds the handles.
async fn publish_once_into_each(
    writer: &crate::LoonFs<crate::Writable>,
    namespaces: &[NamespaceId],
) -> Vec<crate::Namespace<crate::Writable>> {
    let mut namespace_writers = Vec::new();
    for namespace_id in namespaces {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("bootstrap");
        let namespace = writer
            .open_namespace(namespace_id)
            .await
            .expect("open namespace");
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "seed", "docs",
            )))
            .await
            .expect("commit");
        namespace_writers.push(namespace);
    }
    namespace_writers
}

fn test_namespaces(count: usize) -> Vec<NamespaceId> {
    (0..count)
        .map(|index| NamespaceId::parse(format!("ns-{index:02}")).expect("valid namespace id"))
        .collect()
}

/// The default pacing of a [`TestCore`], long enough that a test sees a
/// request wait for it.
const TEST_PACING_MS: u64 = 1_000;

/// Returns an operation that puts the prepared content at `path`.
fn put_operation(path: &str, prepared: &crate::publish::PreparedContent) -> FilesystemOperation {
    FilesystemOperation::PutFile {
        path: AbsolutePath::parse(path).expect("path"),
        content: loonfs_types::FileContent::Ref(prepared.content_ref().clone()),
        behavior: DestinationBehavior::NoReplace,
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

/// The number of requests in each queued batch, front first.
fn queued_batch_sizes(publisher: &NamespacePublisher) -> Vec<usize> {
    publisher_state(publisher)
        .queue
        .iter()
        .map(|batch| batch.candidates.len())
        .collect()
}

fn publisher_state(
    publisher: &NamespacePublisher,
) -> std::sync::MutexGuard<'_, NamespacePublisherState> {
    publisher
        .state
        .lock()
        .expect("namespace publisher mutex should not be poisoned")
}

/// Yields until the publisher's queue holds at least `expected` candidates
/// the worker has not taken yet.
async fn wait_for_queued_candidates(publisher: &NamespacePublisher, expected: usize) {
    while queued_candidates(&publisher_state(publisher)) < expected {
        tokio::task::yield_now().await;
    }
}

/// Returns the weight of the loaded rows that the queued candidates keep.
/// Their admissions are charged this weight beside their own estimates.
fn queued_rows_bytes(publisher: &NamespacePublisher) -> usize {
    publisher_state(publisher)
        .queue
        .iter()
        .flat_map(|batch| &batch.candidates)
        .map(|queued| queued.candidate.loaded_rows().bytes())
        .sum()
}

async fn wait_for_fold_waiters(writer: &crate::LoonFs<crate::Writable>, expected: usize) {
    bounded(Duration::from_secs(10), async {
        while writer.execution_budget().stats().folds_waiting != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("fold waiters should reach the expected count");
}

/// Takes every fold permit of a runtime with the default fold limit, so no
/// fold starts until they drop.
async fn hold_every_fold_permit(writer: &crate::LoonFs<crate::Writable>) -> Vec<BudgetPermit<'_>> {
    let mut permits = Vec::new();
    for _ in 0..crate::DEFAULT_MAX_CONCURRENT_FOLDS.get() {
        permits.push(writer.execution_budget().fold_permit().await);
    }
    permits
}

/// Takes every publication permit of a runtime with the default
/// publication limit, so no batch publishes until they drop.
async fn hold_every_publication_permit(
    writer: &crate::LoonFs<crate::Writable>,
) -> Vec<BudgetPermit<'_>> {
    let mut permits = Vec::new();
    for _ in 0..crate::execution_budget::DEFAULT_MAX_CONCURRENT_PUBLICATIONS.get() {
        permits.push(writer.execution_budget().publication_permit().await);
    }
    permits
}

/// A budget whose folds run one at a time.
fn one_fold_at_a_time() -> ExecutionBudget {
    ExecutionBudget::builder()
        .max_concurrent_folds(NonZeroUsize::MIN)
        .build()
}

/// Waits until `expected` requests that have `commit_id` are queued.
async fn wait_for_queued_commit_id(
    publisher: &NamespacePublisher,
    commit_id: &CommitId,
    expected: usize,
) {
    bounded(Duration::from_secs(10), async {
        while publisher_state(publisher)
            .queue
            .iter()
            .flat_map(|batch| &batch.candidates)
            .filter(|queued| queued.candidate.commit_id() == commit_id)
            .count()
            < expected
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the requests are queued");
}

/// Returns the administrator proof for the namespace of `publisher`, whose
/// runtime has no subject in these tests, so the proof needs no read.
fn administrator(publisher: &NamespacePublisher) -> loonfs_core::Administrator {
    publisher
        .context
        .runtime_core
        .reader_engine(&publisher.namespace_id)
        .find_administrator_without_read()
        .expect("a runtime without a subject needs no read for the proof")
}

fn spawn_delete(
    publisher: &NamespacePublisher,
    options: DeleteNamespaceOptions,
) -> tokio::task::JoinHandle<crate::Result<DeleteNamespaceResponse>> {
    let publisher = publisher.clone();
    tokio::spawn(async move {
        let administrator = administrator(&publisher);
        publisher.delete_namespace(&administrator, options).await
    })
}

/// Bounded: a stranded delete waiter is a hang, and a hang must fail
/// the test.
async fn settle_delete(
    handle: tokio::task::JoinHandle<crate::Result<DeleteNamespaceResponse>>,
    label: &str,
) -> crate::Result<DeleteNamespaceResponse> {
    bounded(Duration::from_secs(10), handle)
        .await
        .unwrap_or_else(|_| panic!("{label} must settle, not hang"))
        .unwrap_or_else(|err| panic!("{label} task failed: {err}"))
}

/// One directory creation directly under the root, named by the directory
/// the test wants: the cheapest mutation that is distinct per name.
pub(super) fn create_directory_request(
    commit_id: impl Into<String>,
    directory_name: impl AsRef<str>,
) -> CommitIntent {
    CommitIntent::single(
        CommitId::parse(commit_id.into()).expect("valid commit id"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse(format!("/{}", directory_name.as_ref()))
                .expect("valid absolute path"),
            parents: false,
        },
    )
}

fn admit_commit(
    publisher: &NamespacePublisher,
    namespace_id: &NamespaceId,
    request: CommitIntent,
) -> oneshot::Receiver<crate::Result<RecordedCommit>> {
    try_admit_commit(publisher, namespace_id, request).expect("admit mutation")
}

fn try_admit_commit(
    publisher: &NamespacePublisher,
    namespace_id: &NamespaceId,
    request: CommitIntent,
) -> Result<oneshot::Receiver<crate::Result<RecordedCommit>>, CoreError> {
    let candidate = CommitCandidate::new(request);
    try_admit_candidate(publisher, namespace_id, candidate)
}

fn try_admit_candidate(
    publisher: &NamespacePublisher,
    namespace_id: &NamespaceId,
    candidate: CommitCandidate,
) -> Result<oneshot::Receiver<crate::Result<RecordedCommit>>, CoreError> {
    try_admit_prepared_candidate(publisher, namespace_id, PreparedCandidate::new(candidate))
}

fn try_admit_prepared_candidate(
    publisher: &NamespacePublisher,
    namespace_id: &NamespaceId,
    candidate: PreparedCandidate,
) -> Result<oneshot::Receiver<crate::Result<RecordedCommit>>, CoreError> {
    drop(publisher.admitted_session(&publisher.lock_state())?);
    let permit = publisher
        .context
        .admission
        .acquire_candidate(namespace_id, &candidate)?;
    let (sender, receiver) = oneshot::channel();
    publisher.admit(
        candidate,
        AdmittedWaiter::new(sender, &permit),
        publisher.context.runtime_core.timer().monotonic_now_ms(),
    )?;
    Ok(receiver)
}

/// Admits a merge as a merge's commit is admitted: under a reservation of
/// the merge allowance, which the merge's size is checked against.
fn try_admit_merge(
    publisher: &NamespacePublisher,
    candidate: CommitCandidate,
) -> Result<oneshot::Receiver<crate::Result<RecordedCommit>>, CoreError> {
    let reservation = publisher.reserve_merge()?;
    let candidate = PreparedCandidate::new(candidate);
    PublicationAdmission::validate_merge(
        &candidate.candidate,
        candidate.wal_record_bytes_upper_bound,
        &reservation.allowance(),
    )?;
    let (sender, receiver) = oneshot::channel();
    publisher.admit(
        candidate,
        AdmittedWaiter::new(sender, &reservation.permit),
        publisher.context.runtime_core.timer().monotonic_now_ms(),
    )?;
    Ok(receiver)
}

async fn recv_commit(
    receiver: oneshot::Receiver<crate::Result<RecordedCommit>>,
    label: &str,
) -> Commit {
    receiver
        .await
        .unwrap_or_else(|err| panic!("{label} receiver dropped: {err}"))
        .unwrap_or_else(|err| panic!("{label} failed: {err}"))
        .into_commit()
}

/// Receives the `outcome_unknown` of a commit whose WAL put lost its answer.
async fn recv_unknown_outcome(
    receiver: oneshot::Receiver<crate::Result<RecordedCommit>>,
    label: &str,
) {
    let error = receiver
        .await
        .unwrap_or_else(|err| panic!("{label} receiver dropped: {err}"))
        .expect_err("a commit whose WAL put loses its answer has an unknown outcome");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown, "{label}");
}

/// Sends the commit that creates the directory `name` twice, on a store that
/// loses the answer of the next WAL put. The first request, through
/// `publisher`, returns `outcome_unknown`, which ends the session's writer
/// epoch and the session. The second goes through a new session of the
/// namespace in `writer`, whose open claims a new epoch, and returns the
/// commit, from its receipt when the store wrote the first request's put.
/// Returns the commit and the handle of the new session.
async fn commit_again_after_an_unknown_outcome(
    writer: &crate::LoonFs<crate::Writable>,
    publisher: &NamespacePublisher,
    name: &str,
) -> (Commit, crate::Namespace<crate::Writable>) {
    let namespace_id = publisher.namespace_id.clone();
    let send = |publisher: &NamespacePublisher| {
        admit_commit(
            publisher,
            &namespace_id,
            create_directory_request(name, name),
        )
    };
    recv_unknown_outcome(send(publisher), name).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session after the unknown outcome");
    let commit = recv_commit(send(&namespace.session().publisher), name).await;
    (commit, namespace)
}

#[tokio::test]
async fn publisher_splits_batches_at_the_wal_bound_in_admission_order() {
    for extra_bytes in [0, 1] {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("bounded").expect("namespace");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
        ));
        let (_session, publisher) =
            session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
        recv_commit(
            admit_commit(
                &publisher,
                &namespace_id,
                create_directory_request("warmup", "warmup"),
            ),
            "warmup",
        )
        .await;
        store.reset();

        let available_bytes = MAX_WAL_OBJECT_BYTES - WAL_OBJECT_OVERHEAD_BYTES;
        let first_bound = available_bytes / 2;
        let mut responses = Vec::new();
        for (name, bound) in [
            ("first", first_bound),
            ("second", available_bytes - first_bound + extra_bytes),
        ] {
            let mut candidate =
                PreparedCandidate::new(CommitCandidate::new(create_directory_request(name, name)));
            candidate.wal_record_bytes_upper_bound = bound;
            responses.push(
                try_admit_prepared_candidate(&publisher, &namespace_id, candidate).expect("admit"),
            );
        }
        let expected_batches = if extra_bytes == 0 {
            vec![2]
        } else {
            vec![1, 1]
        };
        let batches = publisher_state(&publisher)
            .queue
            .iter()
            .map(|batch| batch.candidates.len())
            .collect::<Vec<_>>();
        assert_eq!(batches, expected_batches);
        for (response, expected_seq) in responses.into_iter().zip([CommitSeq(2), CommitSeq(3)]) {
            assert_eq!(
                recv_commit(response, "bounded").await.committed_seq,
                expected_seq
            );
        }
        assert_eq!(
            store.count(OperationSelector::PutCreateIfAbsent),
            expected_batches.len()
        );
        publisher.wait_for_worker().await;
    }
}

#[tokio::test]
async fn publisher_splits_batches_at_the_inline_limit_without_failing_commits() {
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    for extra_values in [0, 1] {
        let directory = tempdir().expect("directory");
        let namespace_id = NamespaceId::parse("inline-batches").expect("namespace");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
        ));
        let (_session, publisher) =
            inline_limit_publisher(&store, &namespace_id, TestCore::unpaced()).await;
        let half = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES / 2;
        let mut responses = Vec::new();
        for (name, count) in [("first", half), ("second", half + extra_values)] {
            responses.push(
                try_admit_candidate(&publisher, &namespace_id, inline_put_candidate(name, count))
                    .expect("admit"),
            );
        }
        let expected_batches = if extra_values == 0 { 1 } else { 2 };
        assert_eq!(publisher_state(&publisher).queue.len(), expected_batches);
        for (response, expected_seq) in responses.into_iter().zip([CommitSeq(2), CommitSeq(3)]) {
            assert_eq!(
                recv_commit(response, "inline commit").await.committed_seq,
                expected_seq
            );
        }
        assert_eq!(
            store.count(OperationSelector::PutCreateIfAbsent),
            expected_batches
        );
        publisher.wait_for_worker().await;
    }
}

/// Checks that copies of a small file, queued together, all commit when
/// their bytes pass the WAL object's inline limit. Each copy is charged the
/// inline threshold before planning, so the queue puts 64 copies of a
/// 64 KiB file in one WAL object (4 MiB) and the 65th in a second one.
#[tokio::test]
async fn queued_copies_of_a_small_file_split_into_batches_at_the_inline_limit() {
    use loonfs_core::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES as THRESHOLD;
    use loonfs_core::publish::InlineContent;
    use loonfs_types::format::wal::MAX_WAL_OBJECT_INLINE_CONTENT_BYTES;

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("copy-batches").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let mut core = TestCore::unpaced();
    core.config
        .inline_content
        .inline_content_wal_object_budget_bytes = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES;
    let (_session, publisher) = session_publisher(store.clone(), &namespace_id, core).await;
    let value = InlineContent::new(
        loonfs_types::ContentId::generate(),
        Bytes::from(vec![7; THRESHOLD]),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let put = CommitIntent::single(
        CommitId::parse("source").expect("commit"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/source").expect("path"),
            content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    );
    recv_commit(
        try_admit_candidate(
            &publisher,
            &namespace_id,
            CommitCandidate::with_inline_content(put, Vec::new(), vec![value]),
        )
        .expect("admit"),
        "source",
    )
    .await;
    store.reset();
    let copies = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / THRESHOLD + 1;
    let responses: Vec<_> = (0..copies)
        .map(|index| {
            let request = CommitIntent::single(
                CommitId::parse(format!("copy-{index}")).expect("commit"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::CopyPath {
                    source_path: AbsolutePath::parse("/source").expect("path"),
                    destination_path: AbsolutePath::parse(format!("/copy-{index}")).expect("path"),
                    precondition: Default::default(),
                },
            );
            admit_commit(&publisher, &namespace_id, request)
        })
        .collect();
    assert_eq!(
        publisher_state(&publisher)
            .queue
            .iter()
            .map(|batch| batch.candidates.len())
            .collect::<Vec<_>>(),
        [copies - 1, 1]
    );
    for response in responses {
        recv_commit(response, "copy").await;
    }
    assert_eq!(store.count(OperationSelector::PutCreateIfAbsent), 2);
    publisher.wait_for_worker().await;
}

/// Returns a candidate that puts `count` files of 256 KiB each with inline
/// content, under paths that start with `name`.
fn inline_put_candidate(name: &str, count: usize) -> CommitCandidate {
    use loonfs_core::publish::InlineContent;
    use loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;

    let values: Vec<_> = (0..count)
        .map(|_| {
            InlineContent::new(
                loonfs_types::ContentId::generate(),
                Bytes::from(vec![1; MAX_WAL_INLINE_CONTENT_BYTES]),
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            )
        })
        .collect();
    let request = CommitIntent {
        commit_id: CommitId::parse(name).expect("commit"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations: values
            .iter()
            .enumerate()
            .map(|(index, value)| FilesystemOperation::PutFile {
                path: AbsolutePath::parse(format!("/{name}-{index}")).expect("path"),
                content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            })
            .collect(),
    };
    CommitCandidate::with_inline_content(request, Vec::new(), values)
}

/// Joins every queued batch into one, as the queue would if its bounds
/// estimated fewer bytes than the plans write.
fn join_queued_batches(publisher: &NamespacePublisher) {
    let mut state = publisher_state(publisher);
    let mut candidates = Vec::new();
    let (mut wal_record_bytes, mut inline_bytes) = (0, 0);
    while let Some(batch) = state.queue.pop_front() {
        let queue::BatchAdmission::Open {
            wal_record_bytes_upper_bound,
            inline_content_bytes,
        } = batch.admission
        else {
            panic!("only open batches are joined");
        };
        wal_record_bytes += wal_record_bytes_upper_bound;
        inline_bytes += inline_content_bytes;
        candidates.extend(batch.candidates);
    }
    state.queue.push_back(queue::QueuedBatch {
        candidates,
        admission: queue::BatchAdmission::Open {
            wal_record_bytes_upper_bound: wal_record_bytes,
            inline_content_bytes: inline_bytes,
        },
    });
}

/// Returns a publisher whose WAL objects take the whole inline limit, in a
/// runtime with the other settings and the clocks of `core`, after a first
/// commit, with `store` reset, so that it records only later puts.
async fn inline_limit_publisher(
    store: &Arc<RecordingStore<LocalFsStore>>,
    namespace_id: &NamespaceId,
    mut core: TestCore,
) -> (TestSession, NamespacePublisher) {
    use loonfs_types::format::wal::MAX_WAL_OBJECT_INLINE_CONTENT_BYTES;

    core.config
        .inline_content
        .inline_content_wal_object_budget_bytes = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES;
    let (session, publisher) = session_publisher(store.clone(), namespace_id, core).await;
    recv_commit(
        admit_commit(
            &publisher,
            namespace_id,
            create_directory_request("warmup", "warmup"),
        ),
        "warmup",
    )
    .await;
    store.reset();
    (session, publisher)
}

/// Checks that a commit that the queue puts in one batch with another, by
/// their bounds before planning, commits in the next WAL object when the
/// layouts that its plan adds leave no room for it in the first. A's access
/// updates take the bound of the two commits to just under one WAL object,
/// and each of B's file creates adds a layout of one extent to B's plan, so
/// A fills the first WAL object and B commits in the second.
#[tokio::test]
async fn a_commit_whose_planned_layouts_fill_the_wal_object_commits_in_the_next() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("full-batch").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let (session, publisher) =
        session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
    let upload = session._namespace.create_upload().await.expect("upload");
    let staged = session
        ._namespace
        .put_upload_content(&upload.upload_id, b"content")
        .await
        .expect("stage content");
    let shared = store.clone() as SharedStore;
    let live_context = loonfs_core::test_support::namespace_store(&shared, &namespace_id)
        .load_manifest_context()
        .await
        .expect("load the namespace's read context");
    let prepared = loonfs_core::content::prepare_existing_content_ref(
        &shared,
        &live_context,
        staged.content_ref().expect("staged content").clone(),
    )
    .await
    .expect("prepare content");
    store.reset();

    let request = |name: &str, operations: Vec<FilesystemOperation>| CommitIntent {
        commit_id: CommitId::parse(name).expect("commit"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations,
    };
    let access_updates = |count: usize| {
        let operations = (0..count)
            .map(|_| FilesystemOperation::UpdateAccess {
                path: AbsolutePath::parse("/").expect("path"),
                boundary: false,
                grants: Default::default(),
                expected_inode_id: None,
                expected_access_revision_no: None,
            })
            .collect();
        CommitCandidate::new(request("a", operations))
    };
    let file_creates = |directories: usize| {
        let operations = (0..20)
            .map(|index| {
                FilesystemOperation::create_file_by_inode(
                    loonfs_types::ROOT_INODE_ID,
                    loonfs_types::DisplayName::parse(format!("b-{index}")).expect("name"),
                    loonfs_types::FileContent::Ref(prepared.content_ref().clone()),
                )
            })
            .chain(
                (0..directories).map(|index| FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse(format!("/d-{index}")).expect("path"),
                    parents: false,
                }),
            )
            .collect();
        CommitCandidate::prepared(request("b", operations), vec![prepared.clone()])
    };
    // Size the two commits by their bounds before planning. A takes the
    // room that B leaves, in whole access updates, and B takes what remains
    // in directory creates, so the two bounds fall short of the WAL object
    // by less than one directory create, which is fewer bytes than the 20
    // layouts that B's plan adds.
    let bound = |candidate: &CommitCandidate| candidate.wal_record_bytes_upper_bound();
    let access_update_bytes = bound(&access_updates(2)) - bound(&access_updates(1));
    let a_fields_bytes = bound(&access_updates(1)) - access_update_bytes;
    let directory_bytes = bound(&file_creates(1)) - bound(&file_creates(0));
    let room =
        MAX_WAL_OBJECT_BYTES - WAL_OBJECT_OVERHEAD_BYTES - a_fields_bytes - bound(&file_creates(0));
    let updates = room / access_update_bytes;
    let directories = room % access_update_bytes / directory_bytes;
    let (a, b) = (access_updates(updates), file_creates(directories));
    assert!(
        bound(&a) + bound(&b) + WAL_OBJECT_OVERHEAD_BYTES <= MAX_WAL_OBJECT_BYTES,
        "the queue should put A and B in one batch"
    );

    let responses = [a, b]
        .map(|candidate| try_admit_candidate(&publisher, &namespace_id, candidate).expect("admit"));
    assert_eq!(queued_batch_sizes(&publisher), [2]);
    let mut commits = Vec::new();
    for response in responses {
        let commit = recv_commit(response, "commit").await;
        commits.push((commit.commit_id.as_str().to_owned(), commit.committed_seq));
    }
    assert_eq!(
        commits,
        [
            ("a".to_owned(), CommitSeq(1)),
            ("b".to_owned(), CommitSeq(2))
        ]
    );
    assert_eq!(store.count(OperationSelector::PutCreateIfAbsent), 2);
    publisher.wait_for_worker().await;
}

/// Checks that a commit that a full WAL object left out is planned before a
/// commit that arrived after it. A and B, which each put 3 MiB of inline
/// content, are one batch, and C arrives after them in a batch of its own.
/// B goes back to the front of the queue, ahead of C, so A, B and C commit
/// in arrival order, in three WAL objects.
#[tokio::test]
async fn a_commit_left_out_of_a_full_wal_object_is_planned_before_a_later_one() {
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("full-batch-order").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let (_session, publisher) =
        inline_limit_publisher(&store, &namespace_id, TestCore::unpaced()).await;
    // Three quarters of the WAL object's inline limit each, so that A and B
    // fit one at a time and not together.
    let values = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES * 3 / 4;
    let mut responses = Vec::new();
    for name in ["a", "b"] {
        responses.push(
            try_admit_candidate(
                &publisher,
                &namespace_id,
                inline_put_candidate(name, values),
            )
            .expect("admit"),
        );
    }
    join_queued_batches(&publisher);
    responses.push(admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("c", "c"),
    ));
    assert_eq!(queued_batch_sizes(&publisher), [2, 1]);
    let mut commits = Vec::new();
    for response in responses {
        let commit = recv_commit(response, "commit").await;
        commits.push((commit.commit_id.as_str().to_owned(), commit.committed_seq));
    }
    assert_eq!(
        commits,
        [
            ("a".to_owned(), CommitSeq(2)),
            ("b".to_owned(), CommitSeq(3)),
            ("c".to_owned(), CommitSeq(4)),
        ]
    );
    assert_eq!(store.count(OperationSelector::PutCreateIfAbsent), 3);
    publisher.wait_for_worker().await;
}

/// Checks that a commit that a full WAL object left out waits out the pacing
/// interval from its batch's publish, as a request queued behind that
/// publish does, and that the namespace is idle again once that commit has
/// its result. A and B are one batch, and they fit one WAL object one at a
/// time. The session's clock moves only when the test moves it, so B
/// publishes once the clock reaches the end of the interval, and C, sent
/// after B's result, publishes without the clock moving again.
#[tokio::test]
async fn a_commit_left_out_of_a_full_wal_object_waits_out_the_pacing_interval() {
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("paced-full-batch").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let timer = Arc::new(ManualClock::new(0));
    let mut core = TestCore {
        timer: timer.clone(),
        ..TestCore::default()
    };
    core.config.min_publish_interval_ms = 400;
    let (_session, publisher) = inline_limit_publisher(&store, &namespace_id, core).await;
    let values = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES * 3 / 4;
    let [a, mut b] = ["a", "b"].map(|name| {
        try_admit_candidate(
            &publisher,
            &namespace_id,
            inline_put_candidate(name, values),
        )
        .expect("admit")
    });
    join_queued_batches(&publisher);
    recv_commit(a, "a").await;

    bounded(Duration::from_millis(200), &mut b)
        .await
        .expect_err("a commit that its batch left out waits out the pacing interval");
    timer.set_ms(400);
    bounded(Duration::from_secs(10), b)
        .await
        .expect("the commit publishes at the end of the interval")
        .expect("receiver")
        .expect("commit");
    bounded(
        Duration::from_secs(10),
        recv_commit(
            admit_commit(
                &publisher,
                &namespace_id,
                create_directory_request("c", "c"),
            ),
            "c",
        ),
    )
    .await
    .expect("a request to the idle namespace publishes at once");
    publisher.wait_for_worker().await;
}

/// Checks that the queue charges a restore's possible piece to its batch's
/// record bound, so that the bound, and not the inline budget, splits a
/// batch that a restore would take past one WAL object. The first commit's
/// bound leaves room for the restore's bound and the charge, or one byte
/// less, and the restore of a small file, which fits alone, commits either
/// way.
#[tokio::test]
async fn a_queued_restore_is_charged_its_piece_in_the_batchs_record_bound() {
    use loonfs_core::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES as THRESHOLD;
    use loonfs_core::publish::InlineContent;

    for missing_bytes in [0, 1] {
        let directory = tempdir().expect("directory");
        let namespace_id = NamespaceId::parse("restore-bound").expect("namespace");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
        ));
        let (_session, publisher) =
            session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
        let value = InlineContent::new(
            loonfs_types::ContentId::generate(),
            Bytes::from_static(b"a small file"),
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let put = CommitIntent::single(
            CommitId::parse("source").expect("commit"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/source").expect("path"),
                content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        );
        recv_commit(
            try_admit_candidate(
                &publisher,
                &namespace_id,
                CommitCandidate::with_inline_content(put, Vec::new(), vec![value]),
            )
            .expect("admit"),
            "source",
        )
        .await;
        store.reset();

        let restore = PreparedCandidate::new(CommitCandidate::new(CommitIntent::single(
            CommitId::parse("restore").expect("commit"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::RestoreRevision {
                path: AbsolutePath::parse("/source").expect("path"),
                source_revision_no: loonfs_types::RevisionNo(1),
            },
        )));
        let charge = restore
            .candidate
            .copied_wal_record_bytes_upper_bound(THRESHOLD);
        assert!(
            charge > THRESHOLD,
            "the charge includes the piece's framing"
        );
        let mut first = PreparedCandidate::new(CommitCandidate::new(create_directory_request(
            "first", "first",
        )));
        first.wal_record_bytes_upper_bound = MAX_WAL_OBJECT_BYTES
            - WAL_OBJECT_OVERHEAD_BYTES
            - restore.wal_record_bytes_upper_bound
            - charge
            + missing_bytes;
        let responses = [
            try_admit_prepared_candidate(&publisher, &namespace_id, first).expect("admit"),
            try_admit_prepared_candidate(&publisher, &namespace_id, restore).expect("admit"),
        ];
        let expected_batches = if missing_bytes == 0 {
            vec![2]
        } else {
            vec![1, 1]
        };
        assert_eq!(
            publisher_state(&publisher)
                .queue
                .iter()
                .map(|batch| batch.candidates.len())
                .collect::<Vec<_>>(),
            expected_batches
        );
        for response in responses {
            recv_commit(response, "restore-bound").await;
        }
        assert_eq!(
            store.count(OperationSelector::PutCreateIfAbsent),
            expected_batches.len()
        );
        publisher.wait_for_worker().await;
    }
}

/// Checks that a request sent again while the first is queued gets a
/// candidate of its own in a later batch, and that a copy whose content was
/// refused returns the first request's commit from the receipt.
#[tokio::test]
async fn a_request_sent_again_with_refused_content_replays_the_queued_request() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let writer = test_writer(store).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let publisher = namespace.session().publisher.clone();
    let request = create_directory_request("ready-first", "ready-first");

    let first = try_admit_candidate(
        &publisher,
        &namespace_id,
        CommitCandidate::new(request.clone()),
    )
    .expect("admit the ready request");
    let again = try_admit_candidate(
        &publisher,
        &namespace_id,
        CommitCandidate::rejected(
            request,
            ContentPreparationError::ContentToken(vec![(
                loonfs_types::ContentId::generate(),
                ContentTokenError::Expired,
            )]),
        ),
    )
    .expect("admit the refused copy");
    assert_eq!(queued_batch_sizes(&publisher), [1, 1]);

    let first = first.await.expect("first result channel");
    let again = again.await.expect("second result channel");
    assert_eq!(
        again.as_ref().expect("the receipt's commit"),
        first.as_ref().expect("the first commit")
    );
}

/// Checks that a ready request sent again after a copy whose content was
/// refused commits, because each request gets its own result.
#[tokio::test]
async fn a_request_sent_again_after_its_content_was_refused_commits() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let writer = test_writer(store).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let publisher = namespace.session().publisher.clone();
    let request = create_directory_request("refused-first", "refused-first");

    let refused = try_admit_candidate(
        &publisher,
        &namespace_id,
        CommitCandidate::rejected(
            request.clone(),
            ContentPreparationError::ContentToken(vec![(
                loonfs_types::ContentId::generate(),
                ContentTokenError::Expired,
            )]),
        ),
    )
    .expect("admit the refused copy");
    let ready = try_admit_candidate(&publisher, &namespace_id, CommitCandidate::new(request))
        .expect("admit the ready request");
    assert_eq!(queued_batch_sizes(&publisher), [1, 1]);

    let refused = refused.await.expect("refused result channel");
    assert_eq!(
        refused.expect_err("the preparation error").code(),
        ErrorCode::ContentNotPrepared
    );
    let ready = ready.await.expect("ready result channel");
    assert_eq!(
        ready
            .expect("the ready request commits")
            .commit()
            .committed_seq,
        CommitSeq(1)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_admits_pending_batch_while_active_publish_blocks() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    store.block_next();
    let active = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("active", "active"),
    );
    store.wait_until_blocked().await;

    let pending = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("pending", "pending"),
    );
    {
        let state = publisher_state(&publisher);
        assert!(state.worker.is_some());
        assert_eq!(queued_candidates(&state), 1);
    }

    store.release();
    let active_response = recv_commit(active, "active").await;
    let pending_response = recv_commit(pending, "pending").await;
    assert_eq!(active_response.committed_seq, CommitSeq(1));
    assert_eq!(pending_response.committed_seq, CommitSeq(2));

    let wal_keys = shared
        .list_prefix(&wal_prefix(
            &loonfs_types::NamespaceId::parse("demo").expect("valid namespace id"),
        ))
        .await
        .expect("list wal");
    assert_eq!(wal_keys.len(), 3);
}

/// Checks that a retry of a request that committed replays its commit, and
/// that another request with the same commit ID, queued before the retry
/// while a publication waits in the store, gets the conflict with the first
/// request's receipt. The other request enters the queue first, so it
/// finishes in a batch before the retry's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retry_of_a_committed_request_replays_beside_another_request_under_its_commit_id() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;
    let original = create_directory_request("reused", "original");
    let original_identity = CommitCandidate::new(original.clone()).semantic_identity(&namespace_id);
    let committed = recv_commit(
        admit_commit(&publisher, &namespace_id, original.clone()),
        "original",
    )
    .await;
    assert_eq!(committed.committed_seq, CommitSeq(1));

    // Another commit's publication waits in the store, so the requests that
    // follow wait in the queue, in later batches because they share a commit
    // ID.
    store.block_next();
    let blocked = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("blocked", "blocked"),
    );
    store.wait_until_blocked().await;
    let other = {
        let publisher = publisher.clone();
        let request = create_directory_request("reused", "other");
        tokio::spawn(async move { publisher.submit(CommitCandidate::new(request)).await })
    };
    let reused = CommitId::parse("reused").expect("valid commit id");
    wait_for_queued_commit_id(&publisher, &reused, 1).await;
    let retry = admit_commit(&publisher, &namespace_id, original);
    wait_for_queued_commit_id(&publisher, &reused, 2).await;

    store.release();
    assert_eq!(
        recv_commit(blocked, "blocked").await.committed_seq,
        CommitSeq(2)
    );
    assert_eq!(
        recv_commit(retry, "retry").await.committed_seq,
        CommitSeq(1)
    );
    let conflict = other
        .await
        .expect("the other request's task")
        .expect_err("the commit ID belongs to the request that committed");
    assert_matches!(
        conflict,
        Error::Core(CoreError::CommitIdReuseConflict {
            commit_id,
            committed: loonfs_types::CommittedReceipt {
                committed_seq: CommitSeq(1),
                committed_fingerprint: fingerprint,
            },
        }) if commit_id == "reused" && fingerprint == original_identity
    );
}

/// Checks that a request whose commit ID is in flight with another
/// fingerprint is queued as a request of its own, and that the engine
/// refuses it with the receipt of the request that committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_request_under_a_commit_id_in_flight_gets_the_conflict_with_the_receipt() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    store.block_next();
    let active_request = create_directory_request("active", "active");
    let active_identity =
        CommitCandidate::new(active_request.clone()).semantic_identity(&namespace_id);
    let active = admit_commit(&publisher, &namespace_id, active_request);
    store.wait_until_blocked().await;

    let duplicate = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("active", "active"),
    );
    let conflict = {
        let publisher = publisher.clone();
        let request = create_directory_request("active", "different-active");
        tokio::spawn(async move { publisher.submit(CommitCandidate::new(request)).await })
    };
    let active_commit_id = CommitId::parse("active").expect("valid commit id");
    wait_for_queued_commit_id(&publisher, &active_commit_id, 2).await;

    store.release();
    let active_response = recv_commit(active, "active").await;
    let duplicate_response = recv_commit(duplicate, "duplicate").await;
    let conflict = conflict
        .await
        .expect("conflict task")
        .expect_err("different request conflicts after the primary is committed");
    assert_eq!(active_response.committed_seq, CommitSeq(1));
    assert_eq!(duplicate_response.committed_seq, CommitSeq(1));
    assert_matches!(
        conflict,
        Error::Core(CoreError::CommitIdReuseConflict {
            commit_id,
            committed: loonfs_types::CommittedReceipt {
                committed_seq: CommitSeq(1),
                committed_fingerprint: fingerprint,
            },
        }) if commit_id == "active" && fingerprint == active_identity
    );
}

/// Checks that another request under the commit ID of a request in the
/// queue waits for a later batch, so when the first request is refused
/// without a write, the other request commits under the commit ID.
#[tokio::test]
async fn another_request_under_a_commit_id_commits_when_the_first_request_is_refused() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    // Another commit's publication waits in the store, so the two requests
    // under one commit ID are queued together. The first creates the
    // directory that the blocked commit creates, so it's refused.
    store.block_next();
    let blocked = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("blocked", "blocked"),
    );
    store.wait_until_blocked().await;
    let refused = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("reused", "blocked"),
    );
    let other = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("reused", "other"),
    );
    let reused = CommitId::parse("reused").expect("valid commit id");
    assert_eq!(queued_batch_sizes(&publisher), [1, 1]);

    store.release();
    assert_eq!(
        recv_commit(blocked, "blocked").await.committed_seq,
        CommitSeq(1)
    );
    assert_eq!(
        refused
            .await
            .expect("the refused request's result")
            .expect_err("the blocked commit created the directory")
            .code(),
        ErrorCode::PathConflict
    );
    let committed = recv_commit(other, "other").await;
    assert_eq!(committed.commit_id, reused);
    assert_eq!(committed.committed_seq, CommitSeq(2));
}

/// Checks that a request sent again while the first copy's batch is being
/// published gets a result of its own, planned after that batch, and not the
/// first copy's refusal, which a view from before the copy arrived decided.
#[tokio::test]
async fn a_request_sent_again_during_its_batchs_publish_gets_its_own_result() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;
    let after_first_commit = || {
        let mut request = create_directory_request("after-first", "after-first");
        request.preconditions = vec![loonfs_types::CommitPrecondition::NamespaceHead {
            expected_head_seq: CommitSeq(1),
        }];
        request
    };

    // The first copy expects the head that the other commit of its batch
    // makes, so the batch refuses it, and the batch's put waits in the store.
    store.block_next();
    let refused = admit_commit(&publisher, &namespace_id, after_first_commit());
    let first = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("first", "first"),
    );
    store.wait_until_blocked().await;
    let again = admit_commit(&publisher, &namespace_id, after_first_commit());
    assert_eq!(queued_batch_sizes(&publisher), [1]);

    store.release();
    assert_eq!(
        refused
            .await
            .expect("the first copy's result")
            .expect_err("the head was 0 when the batch planned it")
            .code(),
        ErrorCode::StaleHead
    );
    assert_eq!(
        recv_commit(first, "first").await.committed_seq,
        CommitSeq(1)
    );
    assert_eq!(
        recv_commit(again, "again").await.committed_seq,
        CommitSeq(2)
    );
}

/// Checks that the queue limit counts a request in flight, its duplicate
/// and another request under its commit ID. The other request is in the
/// batch after the request whose ID it reuses, so its conflict has that
/// request's receipt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_limit_counts_a_request_its_duplicate_and_another_request_under_its_id() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    store.block_next();
    let active = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("active", "active"),
    );
    store.wait_until_blocked().await;

    let pending_identity = CommitCandidate::new(create_directory_request("pending-0", "pending-0"))
        .semantic_identity(&namespace_id);
    let mut pending = Vec::new();
    for index in 0..crate::PublicationPolicy::default()
        .max_requests_per_namespace
        .get()
        - 3
    {
        pending.push(admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request(format!("pending-{index}"), format!("pending-{index}")),
        ));
    }

    let duplicate = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("pending-0", "pending-0"),
    );
    let conflict = {
        let publisher = publisher.clone();
        let request = create_directory_request("pending-0", "different-pending");
        tokio::spawn(async move { publisher.submit(CommitCandidate::new(request)).await })
    };
    let pending_commit_id = CommitId::parse("pending-0").expect("valid commit id");
    wait_for_queued_commit_id(&publisher, &pending_commit_id, 3).await;

    let overflow = try_admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("overflow", "overflow"),
    );
    assert_matches!(overflow, Err(CoreError::CommitQueueFull));

    assert_matches!(
        try_admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request("pending-0", "pending-0")
        ),
        Err(CoreError::CommitQueueFull)
    );

    store.release();
    assert_eq!(
        recv_commit(active, "active").await.committed_seq,
        CommitSeq(1)
    );
    for (index, receiver) in pending.into_iter().enumerate() {
        assert_eq!(
            recv_commit(receiver, "pending").await.committed_seq,
            CommitSeq(index as u64 + 2)
        );
    }
    assert_eq!(
        recv_commit(duplicate, "duplicate").await.committed_seq,
        CommitSeq(2)
    );
    let conflict = conflict
        .await
        .expect("conflict task")
        .expect_err("the commit ID belongs to the request that committed");
    assert_matches!(
        conflict,
        Error::Core(CoreError::CommitIdReuseConflict {
            commit_id,
            committed: loonfs_types::CommittedReceipt {
                committed_seq: CommitSeq(2),
                committed_fingerprint: fingerprint,
            },
        }) if commit_id == "pending-0" && fingerprint == pending_identity
    );
}

#[tokio::test(flavor = "current_thread")]
async fn publisher_takes_a_cold_full_batch_immediately() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    store.block_next();
    let mut receivers = Vec::new();
    for index in 0..crate::PublicationPolicy::default()
        .max_requests_per_namespace
        .get()
    {
        receivers.push(admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request(format!("full-{index}"), format!("full-{index}")),
        ));
    }

    tokio::task::yield_now().await;
    {
        let state = publisher_state(&publisher);
        assert!(state.worker.is_some());
        assert!(state.queue.is_empty());
    }
    store.release();
    for (index, receiver) in receivers.into_iter().enumerate() {
        assert_eq!(
            recv_commit(receiver, "full").await.committed_seq,
            CommitSeq(index as u64 + 1)
        );
    }
}

#[tokio::test(flavor = "current_thread")]
async fn cold_submission_publishes_without_a_coalescing_delay() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let (_session, publisher) = session_publisher(store, &namespace_id, TestCore::default()).await;

    let receiver = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("cold", "cold"),
    );
    tokio::task::yield_now().await;
    assert!(
        publisher_state(&publisher).queue.is_empty(),
        "a cold batch must be taken immediately, not held for a coalescing timer"
    );
    let response = recv_commit(receiver, "cold").await;
    assert_eq!(response.committed_seq, CommitSeq(1));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_queued_behind_a_publish_waits_out_the_pacing_interval() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let timer = Arc::new(ManualClock::new(0));
    let mut core = TestCore {
        timer: timer.clone(),
        ..TestCore::default()
    };
    core.config.min_publish_interval_ms = 400;
    let (_session, publisher) = session_publisher(store.clone(), &namespace_id, core).await;

    store.block_next();
    let active = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("active", "active"),
    );
    store.wait_until_blocked().await;
    let mut queued = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("queued", "queued"),
    );
    store.release();
    recv_commit(active, "active").await;

    // `queued` was waiting when `active` settled, so it is paced.
    bounded(Duration::from_millis(200), &mut queued)
        .await
        .expect_err("a request queued behind a publish must wait out the pacing interval");
    timer.set_ms(400);
    bounded(Duration::from_secs(10), queued)
        .await
        .expect("queued request publishes at the interval boundary")
        .expect("queued receiver")
        .expect("queued commit");
}

#[tokio::test]
async fn a_sequential_follow_up_publishes_at_once() {
    tokio::time::pause();
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 400,
            ..crate::RuntimeConfig::default()
        })
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    for (commit_id, directory) in [("first", "first"), ("second", "second"), ("first", "first")] {
        loonfs_test_support::clock::bounded(
            Duration::from_millis(399),
            namespace.commit_candidate(CommitCandidate::new(create_directory_request(
                commit_id, directory,
            ))),
        )
        .await
        .expect("a request after its predecessor settled must not be paced")
        .expect("commit");
    }
}

/// Checks that a session's `last_published_seq` counts only commits that
/// the session wrote, and not a replay of another session's commit.
#[tokio::test]
async fn a_replay_leaves_the_sessions_last_published_seq_alone() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let first_writer = test_writer(store.clone()).await;
    first_writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let request = || CommitCandidate::new(create_directory_request("reused", "reused"));
    let committed = first_writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .commit_candidate(request())
        .await
        .expect("first commit");

    let second_writer = test_writer(store).await;
    let namespace = second_writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace again");
    let replayed = namespace.commit_candidate(request()).await.expect("replay");
    assert_eq!(replayed, committed);
    assert_eq!(namespace.last_published_seq(), None);
    let next = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "next", "next",
        )))
        .await
        .expect("next commit");
    assert_eq!(namespace.last_published_seq(), Some(next.committed_seq));
}

/// Checks that a commit whose WAL put is written and loses its answer
/// returns `outcome_unknown`, and that the same request sent again through
/// a new session of the namespace replays the commit's receipt.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_sent_again_after_an_unknown_outcome_replays_its_receipt() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(lost_wal_put_ack_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (session, publisher) = session_publisher(shared, &namespace_id, TestCore::default()).await;

    // One clean commit first, so the commit that the test sends twice is
    // the session's second.
    let warm = recv_commit(
        admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request("warm-epoch", "warm-epoch"),
        ),
        "warm-epoch",
    )
    .await;
    assert_eq!(warm.committed_seq, CommitSeq(1));

    store.fail_next(1);
    let (replayed, _reopened) =
        commit_again_after_an_unknown_outcome(&session._writer, &publisher, "unknown-ack").await;
    assert_eq!(replayed.committed_seq, CommitSeq(2));
}

/// Checks that a replay of a committed request returns `outcome_unknown`
/// with the batch's new commit when the WAL put of its batch is written and
/// loses its answer, because the put didn't confirm the view that the replay
/// read its receipt from.
#[tokio::test]
async fn a_replay_returns_outcome_unknown_when_its_batchs_put_has_an_unknown_outcome() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(lost_wal_put_ack_store(temp_dir.path(), &namespace_id));
    let (_session, publisher) =
        session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
    let settled = || create_directory_request("settled", "settled");
    recv_commit(
        admit_commit(&publisher, &namespace_id, settled()),
        "settled",
    )
    .await;

    store.fail_next(1);
    let replay = admit_commit(&publisher, &namespace_id, settled());
    let unresolved = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("unresolved", "unresolved"),
    );
    let batches = publisher_state(&publisher)
        .queue
        .iter()
        .map(|batch| batch.candidates.len())
        .collect::<Vec<_>>();
    assert_eq!(batches, [2], "both candidates share one batch");

    recv_unknown_outcome(unresolved, "unresolved").await;
    recv_unknown_outcome(replay, "replay").await;
}

/// Checks that a deletion folds the WAL tail with the runtime's configured
/// run policy, not the default policy.
#[tokio::test]
async fn deletion_folds_the_tail_with_the_configured_run_policy() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let one_row_segments = loonfs_core::MetadataRunPolicy {
        max_rows_per_segment: NonZeroUsize::MIN,
        ..loonfs_core::MetadataRunPolicy::default()
    };
    let (_session, publisher) = session_publisher(
        store.clone(),
        &namespace_id,
        TestCore {
            run_policy: one_row_segments,
            ..TestCore::default()
        },
    )
    .await;
    for name in ["a", "b"] {
        let receiver = admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request(name, name),
        );
        recv_commit(receiver, name).await;
    }
    let diagnostics = loonfs_core::test_support::namespace_store(store.as_ref(), &namespace_id)
        .load_wal_tail_usage()
        .await
        .expect("load namespace diagnostics");
    assert!(diagnostics.wal_tail_objects > 0, "the tail is unfolded");

    publisher
        .delete_namespace(
            &administrator(&publisher),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete");
    let deleted = loonfs_core::test_support::namespace_store(store.as_ref(), &namespace_id)
        .load_current_manifest()
        .await
        .expect("load the deleted manifest");
    let payload = deleted.payload();
    assert!(payload.status.is_deleted());
    let row_counts: Vec<u64> = payload
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .map(|segment| segment.row_count)
        .collect();
    assert!(
        row_counts.len() > 1 && row_counts.iter().all(|rows| *rows == 1),
        "every folded segment has one row: {row_counts:?}"
    );
}

/// Checks that two deletions at once don't share an outcome: the second one
/// waits for the first one's fold lock and returns `namespace_deleted`, and
/// a commit that waits for the first one's pause returns `namespace_deleted`
/// too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_deletion_during_a_deletion_returns_namespace_deleted() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let (_session, publisher) =
        session_publisher(shared.clone(), &namespace_id, TestCore::default()).await;

    // One publication first, so the session already holds its writer epoch:
    // the next WAL put is the delete's own tombstone swap.
    recv_commit(
        admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request("seed", "seed"),
        ),
        "seed",
    )
    .await;

    store.block_next();
    let first = spawn_delete(&publisher, DeleteNamespaceOptions::default());
    store.wait_until_blocked().await;

    // Sent while the first deletion's tombstone put is in flight, with the
    // commit queue paused: a commit, then a second deletion.
    let orphan = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("orphan", "orphan"),
    );
    let second = spawn_delete(&publisher, DeleteNamespaceOptions::default());

    store.release();
    let first_response = first
        .await
        .expect("first delete task")
        .expect("first delete succeeds");
    assert_eq!(first_response.head_seq, CommitSeq(1));

    // Bounded: a stranded waiter is a hang, and a hang must fail the test.
    let second_error = bounded(Duration::from_secs(10), second)
        .await
        .expect("the second delete must settle, not hang")
        .expect("second delete task")
        .expect_err("second delete after the tombstone");
    assert_eq!(second_error.code(), ErrorCode::NamespaceDeleted);
    let orphan_error = orphan
        .await
        .expect("orphan waiter answered")
        .expect_err("queued at the first deletion's pause");
    assert_eq!(orphan_error.code(), ErrorCode::NamespaceDeleted);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_batches_concurrent_distinct_commits_into_one_wal_object() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let writer = test_writer(shared.clone()).await;
    let namespace = writer.namespace(&namespace_id);
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace_writer = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    // Hold the cold publication in flight so both concurrent submissions are
    // deterministically admitted to the pending batch behind it.
    store.block_next();
    let warmup = {
        let namespace_writer = namespace_writer.clone();
        tokio::spawn(async move {
            namespace_writer
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "warmup", "warmup",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;

    let actor_a = ActorId::parse("user-a").expect("actor id");
    let actor_b = ActorId::parse("service-b").expect("actor id");
    let response_a = {
        let namespace_writer = namespace_writer.with_actor(actor_a.clone());
        tokio::spawn(async move {
            namespace_writer
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "req-a", "alpha",
                )))
                .await
        })
    };
    let response_b = {
        let namespace_writer = namespace_writer.with_actor(actor_b.clone());
        tokio::spawn(async move {
            namespace_writer
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "req-b", "beta",
                )))
                .await
        })
    };
    let publisher = namespace_writer.session().publisher.clone();
    wait_for_queued_candidates(&publisher, 2).await;

    store.release();
    assert_eq!(
        warmup
            .await
            .expect("warmup task")
            .expect("warmup response")
            .committed_seq,
        CommitSeq(1)
    );
    let response_a = response_a
        .await
        .expect("response a task")
        .expect("response a");
    let response_b = response_b
        .await
        .expect("response b task")
        .expect("response b");
    let mut committed_seqs = [response_a.committed_seq, response_b.committed_seq];
    committed_seqs.sort_unstable();
    assert_eq!(committed_seqs, [CommitSeq(2), CommitSeq(3)]);

    // The warmup published alone; the two concurrent submissions share
    // one WAL object.
    let wal_keys = shared
        .list_prefix(&wal_prefix(
            &loonfs_types::NamespaceId::parse("demo").expect("valid namespace id"),
        ))
        .await
        .expect("list wal");
    assert_eq!(wal_keys.len(), 3);

    let mut batched_actors = std::collections::BTreeMap::new();
    for key in &wal_keys {
        let bytes = shared
            .get(key, None)
            .await
            .expect("read WAL object")
            .expect("WAL object exists");
        let wal_object = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL object");
        if wal_object.payload().records().len() == 2 {
            for record in wal_object.payload().records() {
                batched_actors.insert(record.commit_id.to_string(), record.committed_by.clone());
            }
        }
    }
    assert_eq!(batched_actors.get("req-a"), Some(&actor_a));
    assert_eq!(batched_actors.get("req-b"), Some(&actor_b));

    let changes = namespace
        .list_changes(CommitSeq(0))
        .page()
        .await
        .expect("read change feed");
    let feed_actors = changes
        .changes
        .into_iter()
        .map(|change| (change.commit_id.to_string(), change.committed_by))
        .collect::<std::collections::BTreeMap<_, _>>();
    assert_eq!(feed_actors.get("req-a"), Some(&actor_a));
    assert_eq!(feed_actors.get("req-b"), Some(&actor_b));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn publisher_batches_plain_and_prepared_mutations_together() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let writer = test_writer(shared.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let upload = namespace.create_upload().await.expect("begin upload");
    let staged = namespace
        .put_upload_content(&upload.upload_id, b"hello")
        .await
        .expect("stage content");
    let live_context = loonfs_core::test_support::namespace_store(&shared, &namespace_id)
        .load_manifest_context()
        .await
        .expect("load the namespace's read context");
    let prepared_content = loonfs_core::content::prepare_existing_content_ref(
        &shared,
        &live_context,
        staged.content_ref().expect("staged content").clone(),
    )
    .await
    .expect("prepare existing content");

    // Hold the cold publication in flight so both concurrent submissions are
    // deterministically admitted to the pending batch behind it.
    store.block_next();
    let warmup = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "warmup", "warmup",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;

    let plain = create_directory_request("plain-mutation", "alpha");
    let prepared = CommitIntent::single(
        CommitId::parse("prepared-put").expect("valid commit id"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/file.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(prepared_content.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    );
    let plain_response = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(plain))
                .await
        })
    };
    let prepared_response = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::prepared(prepared, vec![prepared_content]))
                .await
        })
    };
    let publisher = namespace.session().publisher.clone();
    wait_for_queued_candidates(&publisher, 2).await;

    store.release();
    assert_eq!(
        warmup
            .await
            .expect("warmup task")
            .expect("warmup response")
            .committed_seq,
        CommitSeq(1)
    );
    let plain_response = plain_response
        .await
        .expect("plain task")
        .expect("plain response");
    let prepared_response = prepared_response
        .await
        .expect("prepared task")
        .expect("prepared response");
    let mut committed_seqs = [
        plain_response.committed_seq,
        prepared_response.committed_seq,
    ];
    committed_seqs.sort_unstable();
    assert_eq!(committed_seqs, [CommitSeq(2), CommitSeq(3)]);

    let wal_keys = shared
        .list_prefix(&wal_prefix(
            &loonfs_types::NamespaceId::parse("demo").expect("valid namespace id"),
        ))
        .await
        .expect("list wal");
    let mut record_counts = Vec::new();
    for key in &wal_keys {
        let wal_bytes = store
            .get(key, None)
            .await
            .expect("read wal")
            .expect("wal exists");
        let wal_object = decode_wal_object_envelope_zstd(&wal_bytes).expect("decode WAL object");
        record_counts.push(wal_object.payload().records().len());
    }
    record_counts.sort_unstable();
    // The warmup published alone; the concurrent pair shares a WAL object.
    assert_eq!(record_counts, vec![0, 1, 2]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_close_admission_refuses_new_work_while_admitted_work_drains() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let writer = test_writer(shared.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let registry = writer.mode.publisher.clone();
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    // An admitted publication blocks at its WAL put...
    store.block_next();
    let active = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "active", "active",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;

    // Admission then closes, and new work is refused.
    writer.close_admission();
    let refused = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "refused", "refused",
        )))
        .await
        .expect_err("submission after close_admission");
    assert_eq!(refused.code(), ErrorCode::ShuttingDown);

    // A publisher clone that predates the sweep also refuses directly.
    let publisher = namespace.session().publisher.clone();
    let direct = try_admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("direct", "direct"),
    );
    assert_matches!(direct, Err(CoreError::ShuttingDown));

    // The admitted publication still settles, and drain joins its worker.
    store.release();
    let response = active
        .await
        .expect("submit task")
        .expect("admitted commit publishes");
    assert_eq!(response.committed_seq, CommitSeq(1));
    writer.drain().await.expect("drain settles publish tasks");
    assert!(registry
        .shared
        .lock_state()
        .sessions
        .values()
        .all(|live| publisher_state(&live.publisher).worker.is_none()));
}

/// Checks that a publisher worker contains a panic, counts it in
/// `loonfs.publisher.panics`, and settles the work queued behind it. The
/// panic leaves the outcome of the put unknown, so the session ends and the
/// queued commit returns `writer_session_closed`. A new session of the
/// namespace publishes that commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn worker_survives_panic_and_settles_later_queue_items() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(PanicWalPutStore::new(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer =
        test_writer_with_cache(shared.clone(), MetadataCache::default(), recorder.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let registry = writer.mode.publisher.clone();
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    store.arm_blocking_panic();
    let doomed = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "doomed", "doomed",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;

    // Queued behind the doomed batch: only a worker that survives the panic
    // publishes this one, and the drain must wait for it.
    let queued = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "queued", "queued",
                )))
                .await
        })
    };
    let publisher = namespace.session().publisher.clone();
    wait_for_queued_candidates(&publisher, 1).await;

    store.release_into_panic();

    let doomed_error = doomed
        .await
        .expect("doomed submit task")
        .expect_err("doomed commit did not complete");
    assert_eq!(doomed_error.code(), ErrorCode::OutcomeUnknown);
    let queued_error = queued
        .await
        .expect("queued submit task")
        .expect_err("the surviving worker settles queued work of the ended session");
    assert_eq!(queued_error.code(), ErrorCode::WriterSessionClosed);
    assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1);
    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session");
    let queued_response = reopened
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "queued", "queued",
        )))
        .await
        .expect("a new session publishes the queued commit");
    assert_eq!(queued_response.committed_seq, CommitSeq(1));
    writer.close_admission();

    let drain_error = writer
        .drain()
        .await
        .expect_err("drain surfaces the contained panic");
    assert!(
        drain_error
            .to_string()
            .contains("1 publisher task(s) panicked"),
        "drain reports the count of panicked publisher tasks: {drain_error}"
    );
    assert_eq!(
        registry.shared.context.admission.used_requests(),
        0,
        "panic and drain refund admission"
    );
    assert_eq!(
        writer.execution_budget().stats(),
        crate::ExecutionBudgetStats::default(),
        "panic and drain refund the budget"
    );
}

/// Checks that a publish that panics while it has the engine locked drops the
/// runtime's view of the namespace, as an unknown outcome does, so the next
/// read loads the namespace by discovery instead of starting from the
/// position that the publish had when it panicked.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contained_panic_drops_the_view_and_the_next_read_loads_the_namespace() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(PanicWalPutStore::new(temp_dir.path(), &namespace_id));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        recorder.clone(),
    )
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect("a commit before the panic");
    assert!(writer.core.writer_position(&namespace_id).is_some());

    store.arm_blocking_panic();
    let doomed = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "doomed", "doomed",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;
    store.release_into_panic();
    let doomed_error = doomed
        .await
        .expect("doomed submit task")
        .expect_err("the doomed commit panicked");
    assert_eq!(doomed_error.code(), ErrorCode::OutcomeUnknown);
    assert!(writer.core.writer_position(&namespace_id).is_none());
    assert!(
        writer
            .core
            .head_and_wal_tail_cache()
            .get_head(&namespace_id)
            .is_none(),
        "the position that the panic left doesn't stay as the cached head"
    );

    let loaded = || {
        crate::test_support::counter(
            &recorder.snapshot(),
            "loonfs.read_head.source",
            &[("source", "loaded")],
        )
    };
    let before = loaded();
    namespace
        .stat("/first")
        .await
        .expect("a read after the panic");
    assert_eq!(loaded(), before + 1, "the read loads the namespace");
}

/// Checks that a session's first commit whose WAL put stores its object and
/// then panics drops the cached head that the create installed, so an
/// eventual read right after the commit's `outcome_unknown` sees the
/// directory that the commit created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_first_commit_that_panics_after_its_put_drops_the_cached_head() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(PanicWalPutStore::new(temp_dir.path(), &namespace_id));
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        Arc::new(DefaultMetricsRecorder::new()),
    )
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    assert!(
        writer
            .core
            .head_and_wal_tail_cache()
            .get_head(&namespace_id)
            .is_some(),
        "the create installs the cached head"
    );
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    store.arm_panic_after_put();
    let error = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect_err("the commit panicked after its put");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    namespace
        .stat("/first")
        .await
        .expect("an eventual read sees the directory that the put stored");
}

/// Checks that a session's first commit whose WAL put stores its object and
/// loses the store's response, and whose retries can't read the store, drops
/// the cached head that the create installed, so an eventual read after the
/// commit's `outcome_unknown` sees the directory that the commit created.
#[tokio::test]
async fn a_first_commit_with_an_unknown_outcome_drops_the_cached_head() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let lost = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (put_armed, put_lost) = (Arc::clone(&armed), Arc::clone(&lost));
    let wal = wal_prefix(&namespace_id);
    let lost_answer = FailStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        move |operation| {
            if operation.key().starts_with(&wal)
                && matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes))
                && put_armed.swap(false, AtomicOrdering::SeqCst)
            {
                put_lost.store(true, AtomicOrdering::SeqCst);
                true
            } else {
                false
            }
        },
        InjectedError::Transport("lost WAL put answer".to_owned()),
    )
    .apply_then_fail();
    lost_answer.fail_all();
    let reads_lost = Arc::clone(&lost);
    let store = Arc::new(FailStore::matching(
        lost_answer,
        move |operation| {
            reads_lost.load(AtomicOrdering::SeqCst)
                && matches!(
                    operation.kind(),
                    OperationKind::Get { .. }
                        | OperationKind::GetWithMetadata
                        | OperationKind::Head
                )
        },
        InjectedError::Transport("reads unavailable".to_owned()),
    ));
    store.fail_all();
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        Arc::new(DefaultMetricsRecorder::new()),
    )
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    armed.store(true, AtomicOrdering::SeqCst);
    let error = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect_err("the put's answer and the retries' reads are lost");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    assert!(lost.load(AtomicOrdering::SeqCst));
    lost.store(false, AtomicOrdering::SeqCst);
    namespace
        .stat("/first")
        .await
        .expect("an eventual read sees the directory that the put stored");
}

/// Checks that a deletion whose tombstone put stores the tombstone and then
/// panics acknowledges no commit queued at its pause. The deletion runs in
/// its caller's task, as other maintenance does, so the panic reaches the
/// caller. The deletion waits at the put of its fold while a commit queues,
/// and its tombstone put panics after the store keeps the tombstone. If that
/// commit were acknowledged, its WAL object would come after the tombstone's
/// folded WAL number, so no read would replay it. The panic leaves the
/// outcome of the tombstone put unknown, which ends the session, so the
/// queued commit and a retried deletion through the session return
/// `writer_session_closed`, and an open of a new session finds the
/// tombstone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletion_that_panics_after_its_tombstone_put_acknowledges_no_later_commit() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let first_fold = Arc::new(BlockingStore::matching(
        BlockingStore::matching(
            PanicWalPutStore::new(temp_dir.path(), &namespace_id),
            |operation| is_fold_at(operation, CommitSeq(2)),
        ),
        |operation| is_fold_at(operation, CommitSeq(1)),
    ));
    let paused_fold = first_fold.inner();
    let writer = test_writer(first_fold.clone() as SharedStore).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "first", "first",
        )))
        .await
        .expect("a commit before the deletion");
    let publisher = namespace.session().publisher.clone();

    // The deletion's ordinary fold waits at its put while a second commit
    // is acknowledged, so the deletion's fold at the pause has that commit
    // to fold, and waits at its own put while a third commit queues.
    first_fold.block_next();
    paused_fold.block_next();
    let delete = spawn_delete(&publisher, DeleteNamespaceOptions::default());
    first_fold.wait_until_blocked().await;
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "second", "second",
        )))
        .await
        .expect("a commit during the deletion's ordinary fold");
    first_fold.release();
    paused_fold.wait_until_blocked().await;
    let queued = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("queued", "queued"),
    );
    paused_fold.inner().arm_panic_after_put();
    paused_fold.release();

    let panicked = bounded(Duration::from_secs(10), delete)
        .await
        .expect("the panicked deletion must settle, not hang")
        .expect_err("the deletion panicked after its tombstone put");
    assert!(panicked.is_panic());
    let manifest = loonfs_core::test_support::namespace_store(first_fold.as_ref(), &namespace_id)
        .load_current_manifest()
        .await
        .expect("the current manifest");
    assert!(
        manifest.payload().status.is_deleted(),
        "the tombstone is durable"
    );
    assert_eq!(manifest.payload().head_seq, CommitSeq(2));
    let queued_error = bounded(Duration::from_secs(10), queued)
        .await
        .expect("the queued commit settles")
        .expect("the queued commit's answer")
        .expect_err("a commit queued at the deletion's pause");
    assert_eq!(queued_error.code(), ErrorCode::WriterSessionClosed);
    let strong = namespace
        .strong()
        .metadata()
        .await
        .expect_err("a strong read after the tombstone");
    assert_eq!(strong.code(), ErrorCode::NamespaceDeleted);
    let retried = settle_delete(
        spawn_delete(&publisher, DeleteNamespaceOptions::default()),
        "the retried deletion",
    )
    .await
    .expect_err("a retried deletion through the ended session");
    assert_eq!(retried.code(), ErrorCode::WriterSessionClosed);
    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect_err("an open after the tombstone");
    assert_eq!(reopened.code(), ErrorCode::NamespaceDeleted);
}

/// Checks that `loonfs.publisher.queue_depth` reports the candidates queued
/// at every namespace's publisher together, and falls to zero once both
/// queues are taken.
#[tokio::test]
async fn the_queue_depth_sums_the_queues_of_every_namespace() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        |operation| matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes)),
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        recorder.clone(),
    )
    .await;
    let mut namespaces = Vec::new();
    for name in ["first", "second"] {
        let namespace_id = NamespaceId::parse(name).expect("valid namespace id");
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("bootstrap");
        namespaces.push(
            writer
                .open_namespace(&namespace_id)
                .await
                .expect("open namespace"),
        );
    }
    let queue_depth = || {
        crate::test_support::up_down_counter(
            &recorder.snapshot(),
            "loonfs.publisher.queue_depth",
            &[],
        )
    };

    // Each namespace's worker takes its first commit and parks at the WAL
    // put, so each namespace's second commit stays in its queue.
    store.arm();
    let commit = |namespace: &crate::Namespace<crate::Writable>, name: &'static str| {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(name, name)))
                .await
        })
    };
    let mut commits = Vec::new();
    for namespace in &namespaces {
        let publisher = namespace.session().publisher.clone();
        commits.push(commit(namespace, "parked"));
        bounded(Duration::from_secs(10), async {
            loop {
                {
                    let state = publisher_state(&publisher);
                    if state.in_flight.len() == 1 && queued_candidates(&state) == 0 {
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the worker takes the first commit");
        commits.push(commit(namespace, "queued"));
        bounded(
            Duration::from_secs(10),
            wait_for_queued_candidates(&publisher, 1),
        )
        .await
        .expect("the second commit stays queued");
    }
    // A publisher reports the depth after it releases the queue's lock, with
    // no await in between. The test runs on one thread, so the reports of the
    // queue changes that the waits above found have run.
    assert_eq!(queue_depth(), 2);

    store.release();
    for commit in commits {
        commit
            .await
            .expect("commit task")
            .expect("the commit publishes");
    }
    assert_eq!(queue_depth(), 0);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that `loonfs.publisher.sessions_open` reads the open sessions of
/// every runtime on one recorder, and that a runtime that shuts down, or
/// whose writer is dropped, takes its sessions out of the count.
#[tokio::test]
async fn open_sessions_of_runtimes_on_one_recorder_add_up() {
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let sessions_open = || {
        crate::test_support::up_down_counter(
            &recorder.snapshot(),
            "loonfs.publisher.sessions_open",
            &[],
        )
    };
    let namespace_id = NamespaceId::parse("counted").expect("valid namespace id");
    let mut runtimes = Vec::new();
    let mut temp_dirs = Vec::new();
    for _ in 0..2 {
        let temp_dir = tempdir().expect("tempdir");
        let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
        let writer = test_writer_with_cache(
            store as SharedStore,
            MetadataCache::default(),
            recorder.clone(),
        )
        .await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("bootstrap");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        runtimes.push((writer, namespace));
        temp_dirs.push(temp_dir);
    }
    assert_eq!(sessions_open(), 2);

    let (first, first_namespace) = runtimes.remove(0);
    drop(first_namespace);
    first.shutdown().await.expect("shutdown");
    assert_eq!(sessions_open(), 1);

    // The second writer goes away without a shutdown, with its session in
    // its table. A read-only view of it stays, which keeps the runtime's
    // instruments and not the session table.
    let reader = runtimes[0].0.read_only();
    drop(runtimes);
    assert_eq!(sessions_open(), 0);
    drop(reader);
}

/// A recorder whose publisher queue depth counter reads the namespace's
/// session status each time it changes, as a host's recorder may.
struct SessionStatusRecorder {
    inner: DefaultMetricsRecorder,
    namespace: Arc<std::sync::Mutex<Option<crate::Namespace<crate::Writable>>>>,
}

struct SessionStatusCounter {
    inner: Arc<dyn crate::metrics::UpDownCounterHandle>,
    namespace: Arc<std::sync::Mutex<Option<crate::Namespace<crate::Writable>>>>,
}

impl crate::metrics::UpDownCounterHandle for SessionStatusCounter {
    fn increment(&self, value: i64) {
        if let Some(namespace) = self.namespace.lock().expect("namespace lock").as_ref() {
            let _ = namespace.session_status();
        }
        self.inner.increment(value);
    }
}

impl crate::metrics::MetricsRecorder for SessionStatusRecorder {
    fn register_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn crate::metrics::CounterHandle> {
        self.inner.register_counter(name, description, labels)
    }

    fn register_gauge(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn crate::metrics::GaugeHandle> {
        self.inner.register_gauge(name, description, labels)
    }

    fn register_up_down_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn crate::metrics::UpDownCounterHandle> {
        let inner = self
            .inner
            .register_up_down_counter(name, description, labels);
        if name != "loonfs.publisher.queue_depth" {
            return inner;
        }
        Arc::new(SessionStatusCounter {
            inner,
            namespace: Arc::clone(&self.namespace),
        })
    }

    fn register_histogram(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
        boundaries: &'static [f64],
    ) -> Arc<dyn crate::metrics::HistogramHandle> {
        self.inner
            .register_histogram(name, description, labels, boundaries)
    }
}

/// Checks that a commit completes when the host's recorder reads the
/// namespace's session status while the publisher reports its queue depth.
/// The report runs after the publisher releases its state lock and its
/// writer-session lock, which the status read takes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_recorder_may_read_the_session_status_while_the_queue_depth_is_reported() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let namespace_slot = Arc::new(std::sync::Mutex::new(None));
    let recorder = Arc::new(SessionStatusRecorder {
        inner: DefaultMetricsRecorder::new(),
        namespace: Arc::clone(&namespace_slot),
    });
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            trace_mode: TraceMode::Remote,
            ..crate::RuntimeConfig::default()
        })
        .metrics_recorder(recorder)
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("status-read").expect("valid namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    *namespace_slot.lock().expect("namespace lock") = Some(namespace.clone());

    // The commit runs in its own task, so a report that still held a lock
    // the status read takes would block that task, and the bound fails the
    // test instead of hanging it.
    let commit = tokio::spawn(async move {
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "reported", "reported",
            )))
            .await
    });
    bounded(Duration::from_secs(10), commit)
        .await
        .expect("the commit is admitted and published while the recorder reads the session status")
        .expect("commit task")
        .expect("the commit publishes");
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a session's fold, in a runtime whose read cache keeps
/// nothing, folds the tail that the session keeps and moves the session's
/// position to the fold's manifest.
#[tokio::test]
async fn a_fold_with_no_read_cache_moves_the_position_to_its_manifest() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let namespace_id = NamespaceId::parse("no-projection").expect("valid namespace id");
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metadata_cache(
            MetadataCache::builder()
                .max_segment_bytes(0)
                .max_manifest_bytes(0)
                .max_head_bytes(0)
                .max_wal_tail_bytes(0)
                .build(),
        )
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    loonfs_core::test_support::NamespaceFixture::new(
        store.as_ref(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-threshold",
            "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    namespace
        .wait_for_fold()
        .await
        .expect("fold the session's tail");

    let status = writer
        .maintenance()
        .diagnostics(&namespace_id)
        .await
        .expect("inspect the folded namespace");
    assert!(status.current_manifest_no.is_some(), "{status:?}");
    assert!(
        status.wal_tail_objects < FOLD_AT_WAL_OBJECTS.get(),
        "{status:?}"
    );
    let position = writer
        .core
        .writer_position(&namespace_id)
        .expect("the fold moved the position");
    assert_eq!(
        Some(position.read_basis().basis().manifest_no()),
        status.current_manifest_no
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a runtime's fold writes a small inline file to an inline extent,
/// with no content request, that a fresh reader reads the file with no
/// content request, and that the writer's position moves to an empty tail,
/// so a retry of the commit returns its receipt without a write.
#[tokio::test]
async fn a_runtime_fold_writes_inline_content_to_an_inline_extent_and_reanchors_to_an_empty_tail() {
    use loonfs_core::publish::InlineContent;

    let directory = tempdir().expect("directory");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::content_blob(),
    ));
    let namespace_id = NamespaceId::parse("inline-fold").expect("namespace");
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer"))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    loonfs_core::test_support::NamespaceFixture::new(
        store.as_ref(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("seed").expect("writer"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed tail");
    let namespace_writer = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let value = InlineContent::new(
        loonfs_types::ContentId::generate(),
        Bytes::from_static(b"folded inline bytes"),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let candidate = CommitCandidate::with_inline_content(
        CommitIntent::single(
            CommitId::parse("inline").expect("commit"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/inline").expect("path"),
                content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
        Vec::new(),
        vec![value.clone()],
    );
    namespace_writer
        .commit_candidate(candidate.clone())
        .await
        .expect("publish");
    namespace_writer.wait_for_fold().await.expect("fold");
    let folded = loonfs_core::test_support::namespace_store(store.as_ref(), &namespace_id)
        .load_statistics()
        .await
        .expect("inline statistics");
    assert_eq!(
        folded.activity.content_bytes.get(),
        value.bytes().len() as u64
    );
    assert_eq!(folded.activity.file_revisions.get(), 1);
    // The store records content requests only, and the fold writes the file
    // to an inline extent in its segments.
    assert_eq!(store.count(OperationSelector::Put), 0);
    let reader = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .read_only()
        .build()
        .await
        .expect("fresh reader");
    let namespace = reader.namespace(&namespace_id);
    assert_eq!(
        namespace
            .read_file("/inline")
            .await
            .expect("read after fold")
            .bytes,
        value.bytes().as_ref()
    );
    assert_eq!(store.count(OperationSelector::Read), 0);
    let input = namespace_writer
        .session()
        .publisher
        .lock_engine()
        .await
        .writer_position()
        .expect("reanchored projection");
    assert_eq!(input.wal_tail_objects(), 0);
    assert_eq!(
        input.tail().decoded_bytes(),
        loonfs_core::cache::ProjectedWalTail::default().decoded_bytes()
    );
    store.reset();
    namespace_writer
        .commit_candidate(candidate)
        .await
        .expect("folded receipt");
    assert_eq!(store.count(OperationSelector::Put), 0);
    assert_eq!(
        loonfs_core::test_support::namespace_store(store.as_ref(), &namespace_id)
            .load_statistics()
            .await
            .expect("after extraction and retry")
            .activity,
        folded.activity
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a session's fold that fails leaves the session's position
/// where it was, and that the session's next fold folds the whole tail from
/// that position.
#[tokio::test]
async fn a_failed_fold_keeps_the_position_until_the_next_fold() {
    let temp_dir = tempdir().expect("tempdir");
    let failing = Arc::new(FailStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        is_fold,
        InjectedError::PermissionDenied("injected manifest write failure".to_owned()),
    ));
    let namespace_id = NamespaceId::parse("failed-fold").expect("valid namespace id");
    let writer = crate::LoonFs::builder_with_store(failing.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    loonfs_core::test_support::NamespaceFixture::new(
        failing.as_ref(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    failing.fail_next(1);
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-threshold",
            "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    namespace
        .wait_for_fold()
        .await
        .expect("settle the failed fold");
    let publisher = writer
        .mode
        .publisher
        .live_publisher(&namespace_id)
        .expect("live session");
    let tail_objects = || async { publisher.lock_engine().await.wal_tail_objects() };

    assert_eq!(failing.attempts(), 1);
    assert!(
        tail_objects()
            .await
            .is_some_and(|objects| objects >= FOLD_AT_WAL_OBJECTS.get()),
        "the failed fold kept the position"
    );
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after-fold",
            "after-fold",
        )))
        .await
        .expect("publish on the kept position");
    namespace
        .wait_for_fold()
        .await
        .expect("fold the rest of the tail");
    let tail_objects = tail_objects().await;
    assert!(
        tail_objects.is_some_and(|objects| objects < FOLD_AT_WAL_OBJECTS.get()),
        "{tail_objects:?}"
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a session task contains a panic in its fold: the writer
/// records the panic in `loonfs.publisher.panics` and in the count that a
/// drain reports, and drops the session's position and the namespace's
/// cached head. The panic leaves the outcome of the fold's put unknown, so
/// the session ends and a commit through its handle returns
/// `writer_session_closed`. A new session of the namespace publishes, and
/// the fold after its commit folds the tail.
#[tokio::test]
async fn a_panicked_fold_drops_the_position_and_ends_the_session() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(loonfs_test_support::stores::PanicStore::panicking_on(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        is_fold,
    ));
    let namespace_id = NamespaceId::parse("panicked-fold").expect("valid namespace id");
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        recorder.clone(),
    )
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    loonfs_core::test_support::NamespaceFixture::new(
        store.as_ref(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    store.arm();
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-threshold",
            "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    namespace
        .wait_for_fold()
        .await
        .expect("the fold task contains the panic");
    assert_eq!(store.attempts(), 1);
    assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1);
    assert!(
        writer.core.writer_position(&namespace_id).is_none(),
        "the panicked fold dropped the position"
    );
    assert!(
        writer
            .core
            .head_and_wal_tail_cache()
            .get_head(&namespace_id)
            .is_none(),
        "the panicked fold dropped the cached head"
    );

    store.disarm();
    let closed = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after-panic",
            "after-panic",
        )))
        .await
        .expect_err("a commit through the ended session");
    assert_eq!(closed.code(), ErrorCode::WriterSessionClosed);
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session");
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after-panic",
            "after-panic",
        )))
        .await
        .expect("publish after the panicked fold");
    namespace
        .wait_for_fold()
        .await
        .expect("fold the tail after the panic");
    let publisher = writer
        .mode
        .publisher
        .live_publisher(&namespace_id)
        .expect("live session");
    let tail_objects = publisher.lock_engine().await.wal_tail_objects();
    assert!(
        tail_objects.is_some_and(|objects| objects < FOLD_AT_WAL_OBJECTS.get()),
        "{tail_objects:?}"
    );
    let drain_error = writer
        .drain()
        .await
        .expect_err("drain reports the contained panic");
    assert!(
        drain_error
            .to_string()
            .contains("1 publisher task(s) panicked"),
        "{drain_error}"
    );
}

#[tokio::test]
async fn wal_folds_share_the_writer_concurrency_bound() {
    let temp_dir = tempdir().expect("tempdir");
    let namespaces = [
        NamespaceId::parse("fold-a").expect("valid namespace id"),
        NamespaceId::parse("fold-b").expect("valid namespace id"),
        NamespaceId::parse("fold-c").expect("valid namespace id"),
    ];
    let fold_c = blocking_fold_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        metadata_manifest_prefix(&namespaces[2]),
    );
    let fold_b = blocking_fold_store(fold_c, metadata_manifest_prefix(&namespaces[1]));
    let blocking = Arc::new(blocking_fold_store(
        fold_b,
        metadata_manifest_prefix(&namespaces[0]),
    ));
    let writer = crate::LoonFs::builder_with_store(blocking.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .execution_budget(one_fold_at_a_time())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace_id in &namespaces {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("bootstrap");
        loonfs_core::test_support::NamespaceFixture::new(
            blocking.as_ref(),
            namespace_id,
            &WriterAt {
                writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
                now_ms: 1_000,
            },
        )
        .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
        .await
        .expect("seed the WAL tail below the fold threshold");
    }
    let mut namespace_writers = Vec::new();
    for namespace_id in &namespaces {
        namespace_writers.push(
            writer
                .open_namespace(namespace_id)
                .await
                .expect("open namespace"),
        );
    }
    blocking.block_next();
    blocking.inner().block_next();
    blocking.inner().inner().block_next();

    for (index, namespace) in namespace_writers.iter().enumerate() {
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                format!("cross-threshold-{index}"),
                "docs",
            )))
            .await
            .expect("publish across the fold threshold");
        if index == 0 {
            blocking.wait_until_blocked().await;
        } else {
            wait_for_fold_waiters(&writer, index).await;
        }
    }
    assert_eq!(writer.execution_budget().stats().folds_running, 1);
    let closing = tokio::spawn(namespace_writers[2].clone().close());
    while namespace_writers[2].session_status() == NamespaceSessionStatus::Open {
        tokio::task::yield_now().await;
    }

    blocking.release();
    blocking.inner().wait_until_blocked().await;
    blocking.inner().release();
    blocking.inner().inner().wait_until_blocked().await;
    blocking.inner().inner().release();
    for namespace in &namespace_writers[..2] {
        namespace
            .wait_for_fold()
            .await
            .expect("released fold settles");
    }
    bounded(Duration::from_secs(10), closing)
        .await
        .expect("namespace close should settle")
        .expect("join namespace close");
    assert_eq!(
        writer.execution_budget().stats(),
        crate::ExecutionBudgetStats::default()
    );
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a session's fold of a tail that an explicit fold already
/// folded publishes no manifest, and that the publisher counts only the
/// session folds that published.
#[tokio::test]
async fn a_late_fold_does_not_republish_an_already_folded_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_a = NamespaceId::parse("fold-a").expect("valid namespace id");
    let namespace_b = NamespaceId::parse("fold-b").expect("valid namespace id");
    let blocked = blocking_fold_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        metadata_manifest_prefix(&namespace_a),
    );
    let recording = Arc::new(RecordingStore::new(
        blocked,
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_b)),
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(recording.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .execution_budget(one_fold_at_a_time())
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace_id in [&namespace_a, &namespace_b] {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("bootstrap");
        loonfs_core::test_support::NamespaceFixture::new(
            recording.as_ref(),
            namespace_id,
            &WriterAt {
                writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
                now_ms: 1_000,
            },
        )
        .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
        .await
        .expect("seed the WAL tail below the fold threshold");
    }
    let namespace_writer_a = writer
        .open_namespace(&namespace_a)
        .await
        .expect("open namespace");
    let namespace_writer_b = writer
        .open_namespace(&namespace_b)
        .await
        .expect("open namespace");
    recording.inner().block_next();
    namespace_writer_a
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-a", "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    recording.inner().wait_until_blocked().await;

    // An explicit fold takes the namespace's fold lock before it waits for a
    // permit, so the fold that the next publication starts waits for the
    // lock, and finds the tail folded.
    let explicit_fold = tokio::spawn({
        let maintenance = writer.clone();
        let namespace_b = namespace_b.clone();
        async move {
            maintenance
                .open_namespace(&namespace_b)
                .await
                .expect("open namespace")
                .fold_wal()
                .await
        }
    });
    wait_for_fold_waiters(&writer, 1).await;
    namespace_writer_b
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-b", "docs",
        )))
        .await
        .expect("publish across the fold threshold");

    recording.reset();
    recording.inner().release();
    let folded = explicit_fold
        .await
        .expect("join the explicit fold")
        .expect("fold the namespace tail");
    assert_eq!(folded.outcome, crate::FoldWalOutcome::Published);
    assert_eq!(folded.manifest_head_seq, folded.target_head_seq);
    namespace_writer_a
        .wait_for_fold()
        .await
        .expect("first fold settles");
    namespace_writer_b
        .wait_for_fold()
        .await
        .expect("late fold settles");
    assert_eq!(
        recording.count(OperationSelector::Put),
        1,
        "the late fold must not write a second manifest"
    );
    assert_eq!(counter(&recorder, "loonfs.publisher.wal_folds"), 1);
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a metadata call on a namespace whose session's position
/// shows nothing to fold takes no fold permit, so the call returns while
/// every permit is held.
#[tokio::test]
async fn a_metadata_call_with_nothing_to_fold_takes_no_fold_permit() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("nothing-to-fold").expect("namespace id");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create the namespace");
    let namespace = writer.open_namespace(&namespace_id).await.expect("open");
    namespace
        .put_file("/note", b"body")
        .await
        .expect("put a file");
    let permits = hold_every_fold_permit(&writer).await;
    let maintenance = writer.clone();
    let maintained = bounded(
        Duration::from_secs(10),
        maintenance
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .maintain_metadata(&crate::MaintenanceCancellation::new()),
    )
    .await
    .expect("the call doesn't wait for a fold permit")
    .expect("the metadata call");
    let oldest_commit_at_ms = writer
        .maintenance()
        .diagnostics(&namespace_id)
        .await
        .expect("diagnostics")
        .wal_tail_oldest_commit_at_ms
        .expect("the tail has the commit");
    assert_eq!(
        maintained.outcome,
        crate::MetadataMaintenanceOutcome::DueAt {
            due_at_ms: oldest_commit_at_ms + crate::DEFAULT_FOLD_AGE_MS.get(),
        },
        "the fold comes due on the wall clock when the oldest commit reaches the fold age"
    );
    drop(permits);
    writer.shutdown().await.expect("shutdown");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn successful_delete_waits_for_fold_before_evicting_the_namespace_publisher() {
    let temp_dir = tempdir().expect("tempdir");
    let blocking = Arc::new(blocking_fold_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        "namespaces/".to_owned(),
    ));
    let store = blocking.clone() as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let writer = test_writer(store.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let registry = writer.mode.publisher.clone();
    loonfs_core::test_support::NamespaceFixture::new(
        blocking.inner(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    blocking.block_next();
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "before", "before",
        )))
        .await
        .expect("threshold-crossing commit before delete");
    blocking.wait_until_blocked().await;
    assert_eq!(registry.shared.lock_state().sessions.len(), 1);
    let publisher = namespace.session().publisher.clone();

    let mut delete = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .session()
                .admit()?
                .delete_namespace(
                    &administrator(&namespace.session().publisher),
                    DeleteNamespaceOptions::default(),
                )
                .await
        })
    };
    if let Ok(completed) = bounded(Duration::from_millis(100), &mut delete).await {
        blocking.release();
        panic!("delete completed while its earlier fold was parked: {completed:?}");
    }

    assert!(publisher.live_session().is_ok());
    let manifest = loonfs_core::test_support::namespace_store(blocking.inner(), &namespace_id)
        .load_current_manifest()
        .await
        .expect("manifest during fold");
    assert!(!manifest.payload().status.is_deleted());

    blocking.release();
    settle_delete(delete, "delete waiting for the earlier fold")
        .await
        .expect("delete namespace");
    // The session's fold task, and the compaction that its fold started,
    // can still be ending when the deletion returns. The deletion cancelled
    // the compaction, so the session leaves the table once both end.
    bounded(Duration::from_secs(10), registry.drain())
        .await
        .expect("the deleted session's work ends")
        .expect("drain");
    assert!(
        registry.shared.lock_state().sessions.is_empty(),
        "a deleted session must not stay in the table while its handle is held"
    );
    let fast = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "fast", "fast",
        )))
        .await
        .expect_err("submission through the deleted session");
    assert_eq!(fast.code(), ErrorCode::NamespaceDeleted);

    // A later open finds the durable tombstone instead of the fast
    // in-memory flag, and leaves no session in the table.
    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect_err("an open of the deleted namespace");
    assert_eq!(reopened.code(), ErrorCode::NamespaceDeleted);
    assert!(
        registry.shared.lock_state().sessions.is_empty(),
        "a refused open leaves no session in the table"
    );
    writer.shutdown().await.expect("shut down after delete");
}

/// Checks that a deletion that waits for a fold permit, while another
/// namespace's fold has the only one, doesn't keep a third namespace's
/// commit waiting.
#[tokio::test]
async fn a_deletion_waiting_for_a_fold_permit_leaves_other_namespaces_committing() {
    let temp_dir = tempdir().expect("tempdir");
    let folding = NamespaceId::parse("folding").expect("valid namespace id");
    let a = NamespaceId::parse("a").expect("valid namespace id");
    let b = NamespaceId::parse("b").expect("valid namespace id");
    let blocking = Arc::new(blocking_fold_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        metadata_manifest_prefix(&folding),
    ));
    let writer = crate::LoonFs::builder_with_store(blocking.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .execution_budget(
            ExecutionBudget::builder()
                .max_concurrent_folds(NonZeroUsize::MIN)
                .max_concurrent_publications(NonZeroUsize::MIN)
                .build(),
        )
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace_id in [&folding, &a, &b] {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("bootstrap");
    }
    loonfs_core::test_support::NamespaceFixture::new(
        blocking.as_ref(),
        &folding,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let writer_folding = writer
        .open_namespace(&folding)
        .await
        .expect("open namespace");
    let writer_a = writer.open_namespace(&a).await.expect("open namespace");
    let writer_b = writer.open_namespace(&b).await.expect("open namespace");
    blocking.block_next();
    writer_folding
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross", "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    blocking.wait_until_blocked().await;

    let delete = {
        let writer_a = writer_a.clone();
        tokio::spawn(async move { writer_a.delete().await })
    };
    wait_for_fold_waiters(&writer, 1).await;
    bounded(
        Duration::from_secs(10),
        writer_b.commit_candidate(CommitCandidate::new(create_directory_request(
            "beside-delete",
            "docs",
        ))),
    )
    .await
    .expect("a commit on another namespace must not wait behind the delete")
    .expect("commit beside the waiting delete");
    assert!(
        !delete.is_finished(),
        "the delete waits for the fold permit"
    );

    blocking.release();
    settle_delete(delete, "delete waiting for a fold permit")
        .await
        .expect("delete namespace");
    writer_folding
        .wait_for_fold()
        .await
        .expect("released fold settles");
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test(flavor = "current_thread")]
async fn close_admission_refuses_without_creating_publishers() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let writer = test_writer(store.clone()).await;
    let registry = writer.mode.publisher.clone();

    writer.close_admission();
    let refused = writer
        .open_namespace(&namespace_id)
        .await
        .expect_err("closed registry refuses to open a session");
    assert_eq!(refused.code(), ErrorCode::ShuttingDown);
    assert!(registry.shared.lock_state().sessions.is_empty());
    writer.drain().await.expect("nothing to drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deletion_that_runs_when_admission_closes_publishes_and_is_terminal() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let shared = store.clone() as SharedStore;
    let writer = test_writer(shared.clone()).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    // A publication parks at its WAL put with the engine locked, so the
    // deletion's ordinary fold, which has its fold permit, waits for the
    // engine to load the session's position.
    store.block_next();
    let active = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "active", "active",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;
    let publisher = namespace.session().publisher.clone();
    let delete = {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .session()
                .admit()?
                .delete_namespace(
                    &administrator(&namespace.session().publisher),
                    DeleteNamespaceOptions::default(),
                )
                .await
        })
    };
    bounded(Duration::from_secs(10), async {
        while writer.execution_budget().stats().folds_running != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the deletion takes its fold permit");

    // Admission closes while the deletion runs; releasing the gate lets the
    // commit and then the deletion publish.
    writer.close_admission();
    store.release();

    let response = active
        .await
        .expect("submit task")
        .expect("admitted commit publishes");
    assert_eq!(response.committed_seq, CommitSeq(1));
    let deleted = settle_delete(delete, "delete admitted before close_admission")
        .await
        .expect("a running deletion is published after admission closes");
    assert_eq!(deleted.head_seq, CommitSeq(1));

    assert_matches!(
        publisher.live_session().map(drop),
        Err(CoreError::NamespaceDeleted { .. })
    );
    let late = try_admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("late", "late"),
    )
    .expect_err("submission after the delete is published");
    assert_eq!(late.code(), ErrorCode::NamespaceDeleted);
    writer.drain().await.expect("drain settles the delete");
}

/// Checks that a garbage collection, which publishes no manifest, leaves the
/// writer's position, which reads start from, and the tail that the writer
/// publishes from.
#[tokio::test]
async fn garbage_collection_leaves_the_writer_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(store, MetadataCache::default(), recorder.clone()).await;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let namespaces = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id)).await;
    let replays = counter(&recorder, "loonfs.publisher.tail_replays");

    let maintenance = writer.clone();
    maintenance
        .maintenance()
        .gc(&namespace_id)
        .await
        .expect("gc");
    assert!(writer.core.writer_position(&namespace_id).is_some());
    namespaces[0]
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after", "after",
        )))
        .await
        .expect("publish after the collection");

    assert_eq!(
        counter(&recorder, "loonfs.publisher.tail_replays"),
        replays,
        "a collection publishes no manifest, so the writer keeps the tail it publishes from"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a mutation outside the namespace's writer session, such as a
/// create, a fork or a change to a snapshot, whose result is a stale basis or
/// a fence drops the namespace's cached head, so the next read loads the
/// namespace from the store, and that another error keeps the cached head.
#[tokio::test]
async fn a_mutation_that_finds_a_stale_basis_or_a_fence_drops_the_cached_head() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let writer = test_writer(store).await;
    let fence = CoreError::WriterFenced(crate::WriterFence {
        fenced_epoch: loonfs_types::WriterEpoch(1),
        active_epoch: loonfs_types::WriterEpoch(2),
        active_writer: loonfs_types::format::control::WriterBlock {
            writer_id: loonfs_test_support::ids::writer_id("writer-b"),
            acquired_at_ms: 2_000,
        },
    });
    let cases = [
        (
            "stale-basis",
            CoreError::HeadMoved("a newer manifest".to_owned()),
            true,
        ),
        ("fence", fence, true),
        (
            "other",
            CoreError::PathNotFound("/missing".to_owned()),
            false,
        ),
    ];
    for (name, error, dropped) in cases {
        let namespace_id = NamespaceId::parse(name).expect("valid namespace id");
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let reader = writer.read_only().namespace(&namespace_id);
        reader.stat("/").await.expect("stat the root");
        let cached = || {
            writer
                .core
                .head_and_wal_tail_cache()
                .get_head(&namespace_id)
                .is_some()
        };
        assert!(cached(), "{name}: the read caches the head");
        let code = error.code();
        let finished: crate::Result<()> = writer
            .core
            .finish_namespace_mutation(&namespace_id, Err(error.into()));
        assert_eq!(finished.expect_err("the mutation's error").code(), code);
        assert_eq!(cached(), !dropped, "{name}");
        reader.stat("/").await.expect("the next read");
        assert!(cached(), "{name}: the next read loads the head");
    }
    writer.shutdown().await.expect("shutdown");
}

/// Creates a writer whose store records the WAL requests of `namespace_id`,
/// and whose eventual reads take a head that was confirmed less than the
/// revalidation bound ago, so a read sends no request to confirm it.
async fn wal_recording_writer(
    root: &Path,
    namespace_id: &NamespaceId,
) -> (
    Arc<RecordingStore<LocalFsStore>>,
    crate::LoonFs<crate::Writable>,
) {
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(root).expect("store"),
        KeyPredicate::prefix(wal_prefix(namespace_id)),
    ));
    let writer =
        crate::LoonFs::builder_with_store(store.clone() as SharedStore, crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
            .config(crate::RuntimeConfig {
                min_publish_interval_ms: 0,
                max_staleness_ms: loonfs_core::limits::READ_REVALIDATION_BOUND_MS,
                trace_mode: TraceMode::Remote,
                ..crate::RuntimeConfig::default()
            })
            .store_kind(ConfiguredObjectStoreKind::LocalFs)
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
    (store, writer)
}

/// Checks that a writer session keeps its WAL tail out of the read cache
/// while it publishes, folds, and publishes again, and that a read in the
/// writer's runtime after the fold starts from the position's tail, with no
/// tail lookup by the read and no WAL GET.
#[tokio::test]
async fn a_writer_keeps_its_tail_out_of_the_read_cache() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let (store, writer) = wal_recording_writer(temp_dir.path(), &namespace_id).await;
    let namespaces = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id)).await;
    let commit = |name| {
        namespaces[0].commit_candidate(CommitCandidate::new(create_directory_request(name, name)))
    };
    let heads = writer.metadata_cache().stats();
    assert_eq!(heads.wal_tails.inserts, 0, "{heads:?}");

    commit("before-fold").await.expect("commit before the fold");
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the tail");
    store.reset();
    writer
        .read_only()
        .namespace(&namespace_id)
        .stat("/before-fold")
        .await
        .expect("read after the fold");
    assert_eq!(
        store.count(OperationSelector::Read),
        0,
        "{:?}",
        store.take()
    );
    commit("after-fold").await.expect("commit after the fold");

    let stats = writer.metadata_cache().stats();
    // The fold drops the cached head that the create installed, without a
    // tail lookup.
    assert_eq!(stats.wal_tails.misses, heads.wal_tails.misses, "{stats:?}");
    assert_eq!(stats.wal_tails.inserts, 0, "{stats:?}");
    assert_eq!(stats.wal_tails.evictions, 0, "{stats:?}");
    assert_eq!(
        stats.wal_tails.cached_decoded_bytes, heads.wal_tails.cached_decoded_bytes,
        "the publishes and the fold add nothing to the read cache: {stats:?}"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that the end of a writer session hands the position's head and
/// tail to the read cache, so a read in the same runtime after the session
/// ends starts from the cached head and takes the tail from the cache, with
/// no WAL GET.
#[tokio::test]
async fn a_closed_session_hands_its_head_and_tail_to_the_read_cache() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let (store, writer) = wal_recording_writer(temp_dir.path(), &namespace_id).await;
    let mut namespaces = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id)).await;
    namespaces.pop().expect("one namespace").close().await;
    assert!(
        writer.core.writer_position(&namespace_id).is_none(),
        "the registry forgot the session"
    );

    store.reset();
    let before = writer.metadata_cache().stats();
    writer
        .read_only()
        .namespace(&namespace_id)
        .stat("/docs")
        .await
        .expect("read after the session ends");
    let after = writer.metadata_cache().stats();
    assert_eq!(after.wal_tails.hits, before.wal_tails.hits + 1, "{after:?}");
    assert_eq!(after.wal_tails.misses, before.wal_tails.misses, "{after:?}");
    assert_eq!(
        store.count(OperationSelector::Read),
        0,
        "{:?}",
        store.take()
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a writer that is quiet for an hour, or for an hour and the
/// revalidation bound, commits without replaying its tail.
#[tokio::test]
async fn a_quiet_writer_commits_without_replaying_its_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let timer = Arc::new(ManualClock::new(0));
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .metrics_recorder(recorder.clone())
        .monotonic_timer(timer.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    // The open's claim loaded the session's position, which every commit
    // starts from, so no commit reads the tail from the store.
    let quiet_ms = 60 * 60 * 1000;
    for (commit_id, now_ms, replays) in [
        ("first", 0, 0),
        ("quiet", quiet_ms, 0),
        (
            "quieter",
            quiet_ms + loonfs_core::limits::READ_REVALIDATION_BOUND_MS,
            0,
        ),
    ] {
        timer.set_ms(now_ms);
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(
                commit_id, commit_id,
            )))
            .await
            .expect("commit");
        assert_eq!(
            counter(&recorder, "loonfs.publisher.tail_replays"),
            replays,
            "{commit_id}"
        );
    }

    writer
        .shutdown()
        .await
        .expect("drain settles every publisher");
}

/// Checks that with zero head and WAL-tail limits the read cache keeps
/// nothing, and that each writer session keeps the tail that its open
/// loaded, so no commit of a session reads its tail from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn zero_head_and_wal_tail_limits_cache_nothing_and_sessions_keep_their_tails() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(
        store,
        MetadataCache::builder()
            .max_segment_bytes(0)
            .max_manifest_bytes(0)
            .max_head_bytes(0)
            .max_wal_tail_bytes(0)
            .build(),
        recorder.clone(),
    )
    .await;
    let registry = writer.mode.publisher.clone();
    let namespaces = test_namespaces(3);

    let namespace_writers = publish_once_into_each(&writer, &namespaces).await;
    namespace_writers[0]
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "again", "again",
        )))
        .await
        .expect("commit");

    let stats = writer.metadata_cache().stats();
    assert_eq!(
        (
            stats.heads.cached_decoded_bytes,
            stats.wal_tails.cached_decoded_bytes
        ),
        (0, 0)
    );
    assert_eq!(
        counter(&recorder, "loonfs.publisher.tail_replays"),
        0,
        "each session's open loaded its tail, so no publish reads a tail from the store"
    );
    assert_eq!(
        registry.shared.lock_state().sessions.len(),
        namespaces.len(),
        "sessions and their publishers survive caches being off"
    );

    writer
        .shutdown()
        .await
        .expect("drain settles every publisher");
}

/// Checks that the claim of a new session takes one of the runtime's
/// publication slots. While another namespace's commit keeps the only slot,
/// an open of a namespace without a session waits for the slot, and it
/// claims once the slot is free.
#[tokio::test]
async fn a_new_sessions_claim_waits_for_a_publication_slot() {
    let temp_dir = tempdir().expect("tempdir");
    let a = NamespaceId::parse("a").expect("namespace");
    let b = NamespaceId::parse("b").expect("namespace");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &a));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("one-slot-writer"))
        .execution_budget(
            ExecutionBudget::builder()
                .max_concurrent_publications(NonZeroUsize::MIN)
                .build(),
        )
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace in [&a, &b] {
        writer.create_namespace(namespace).await.expect("bootstrap");
    }
    let writer_a = writer.open_namespace(&a).await.expect("open namespace");
    store.block_next();
    let first = tokio::spawn(async move {
        writer_a
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "first", "first",
            )))
            .await
    });
    store.wait_until_blocked().await;

    let budget = writer.execution_budget().clone();
    let mut opening = Box::pin(writer.open_namespace(&b));
    assert!(futures::poll!(opening.as_mut()).is_pending());
    let stats = budget.stats();
    assert_eq!(
        (stats.publications_running, stats.publications_waiting),
        (1, 1),
        "the claim of b waits for the slot that the commit to a keeps"
    );
    store.release();
    first.await.expect("first task").expect("the commit to a");
    let writer_b = opening.await.expect("the open claims b");
    assert!(writer_b.session().publisher.has_writer_epoch());
    drop(writer_b);
    writer.shutdown().await.expect("drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_shares_admission_and_publication_slots_after_caller_cancellation() {
    let temp_dir = tempdir().expect("tempdir");
    let a = NamespaceId::parse("a").expect("namespace");
    let b = NamespaceId::parse("b").expect("namespace");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &a));
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("bounded-writer"))
        .execution_budget(
            ExecutionBudget::builder()
                .max_admitted_requests(NonZeroUsize::new(2).expect("two requests"))
                .max_concurrent_publications(NonZeroUsize::MIN)
                .build(),
        )
        .config(crate::RuntimeConfig {
            publication: crate::PublicationPolicy {
                max_requests_per_namespace: NonZeroUsize::new(1)
                    .expect("one request per namespace"),
                ..crate::PublicationPolicy::default()
            },
            ..crate::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace in [&a, &b] {
        writer.create_namespace(namespace).await.expect("bootstrap");
    }
    let registry = writer.mode.publisher.clone();
    let writer_a = writer.open_namespace(&a).await.expect("open namespace");
    let writer_b = writer.open_namespace(&b).await.expect("open namespace");
    // The open of `b` claimed `b` and loaded the session's position.
    let opened_position = writer_b
        .session()
        .publisher
        .engine
        .try_lock()
        .expect("nothing else locks the engine of b")
        .writer_position()
        .expect("the open of b loaded its position");
    store.block_next();
    let first = {
        let writer_a = writer_a.clone();
        tokio::spawn(async move {
            writer_a
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "first", "first",
                )))
                .await
        })
    };
    store.wait_until_blocked().await;
    let second = {
        let writer_b = writer_b.clone();
        tokio::spawn(async move {
            writer_b
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    "second", "second",
                )))
                .await
        })
    };
    let publisher = writer_b.session().publisher.clone();
    wait_for_queued_candidates(&publisher, 1).await;
    let budget = writer.execution_budget().clone();
    assert_eq!(budget.stats().publications_running, 1);
    let engine = publisher
        .engine
        .try_lock()
        .expect("waiting for a slot must not lock the other namespace's engine");
    assert_eq!(
        engine.writer_position(),
        Some(opened_position),
        "waiting for a slot must not move the other namespace's position"
    );
    drop(engine);
    first.abort();
    let _ = first.await;
    assert_eq!(
        registry.shared.context.admission.used_requests(),
        2,
        "disconnected work remains charged"
    );
    assert_eq!(budget.stats().admitted_requests, 2);
    store.release();
    second
        .await
        .expect("second task")
        .expect("second publication");
    writer.shutdown().await.expect("drain");
    assert_eq!(registry.shared.context.admission.used_requests(), 0);
    assert_eq!(budget.stats(), crate::ExecutionBudgetStats::default());
}

/// Watches metadata segment writes, keyed by the namespace that owns them.
fn segment_write_watch(root: &Path) -> NamespaceOverlapStore<LocalFsStore> {
    NamespaceOverlapStore::new(LocalFsStore::new(root).expect("store"), |context| {
        let key = context.key();
        (OperationSelector::Put.matches(context.kind()) && key.contains("/segments/"))
            .then(|| key.split('/').nth(1).map(str::to_owned))
            .flatten()
    })
}

/// A store that forwards every call to a local store, and that can hold the
/// answer to a fold's manifest put.
///
/// Once the test arms the store, it holds the answer to the namespace's next
/// fold manifest put until the test releases the answer. The manifest is
/// durable while the answer is held, and the fold hasn't returned.
#[derive(Debug)]
struct HeldFoldAnswer {
    inner: LocalFsStore,
    manifests: String,
    armed: std::sync::atomic::AtomicBool,
    held: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl HeldFoldAnswer {
    fn new(root: &Path, namespace_id: &NamespaceId) -> Self {
        Self {
            inner: LocalFsStore::new(root).expect("store"),
            manifests: metadata_manifest_prefix(namespace_id),
            armed: std::sync::atomic::AtomicBool::new(false),
            held: tokio::sync::Notify::new(),
            release: tokio::sync::Notify::new(),
        }
    }

    fn hold_next(&self) {
        self.armed.store(true, AtomicOrdering::SeqCst);
    }

    async fn wait_until_held(&self) {
        self.held.notified().await;
    }

    fn release(&self) {
        self.release.notify_one();
    }
}

#[async_trait]
impl ObjectStore for HeldFoldAnswer {
    delegate_object_store!(self => self.inner; except put);

    async fn put(
        &self,
        key: &str,
        bytes: Bytes,
        mode: PutMode,
    ) -> Result<ObjectMetadata, ObjectStoreError> {
        let fold = key.starts_with(&self.manifests)
            && matches!(mode, PutMode::CreateIfAbsent)
            && loonfs_types::format::manifest::decode_namespace_manifest_json(&bytes)
                .is_ok_and(|manifest| manifest.payload().folded_wal_no.0 > 0);
        let answer = self.inner.put(key, bytes, mode).await;
        if fold && self.armed.swap(false, AtomicOrdering::SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        answer
    }
}

async fn current_manifest_no(
    store: &dyn ObjectStore,
    namespace_id: &NamespaceId,
) -> loonfs_types::ManifestNo {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest")
        .manifest()
        .manifest_no
}

mod basis_publications;
mod caller_loads;
mod deletion;
mod dropped_extent;
mod fenced_session;
mod head_positions;
mod inline_writer;
mod merges;
mod preparation_panic;
mod publication_clock;
mod replaced_layout_reads;
mod retention_advance;
mod retention_expiry;
mod session_compaction;
mod snapshot_folds;
mod write_stop_wait;
