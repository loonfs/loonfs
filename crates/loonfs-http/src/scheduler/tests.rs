//! Rounds, session steps, and their store request costs.

use super::retries::MaintenanceCall;
use super::{
    CollectionReport, GrepIndexing, Scheduler, SchedulerConfig, SchedulerState, StepRetry,
};
use crate::{HeldNamespace, Namespaces, WriterSessions};
use futures::TryStreamExt as _;
use loonfs::metrics::{DefaultMetricsRecorder, MetricValue, MetricsRecorder};
use loonfs::{LoonFs, Namespace, NamespaceId, SharedObjectStore, Writable};
use loonfs_grep::entry::{grep_extension_name, GrepIndexStatus};
use loonfs_grep::{GrepWorker, GrepWorkerConfig};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{ObjectStore, ObjectStoreError};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::{namespace_id, page_limit};
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, OperationKind, OperationSelector,
    RecordedOperation, RecordingStore,
};
use loonfs_test_support::test_actor;
use loonfs_types::EffectiveLimit;
use std::assert_matches;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::tempdir;

const MINUTE_MS: u64 = 60 * 1_000;

/// Lists the ids of the sessions that `namespaces` holds.
fn held_ids(namespaces: &Namespaces<SchedulerState>) -> Vec<NamespaceId> {
    std::iter::successors(namespaces.next_held_id(None), |after| {
        namespaces.next_held_id(Some(after))
    })
    .collect()
}

/// Reads or updates the held entry of `namespace_id` in `namespaces`.
fn with_held<T>(
    namespaces: &Namespaces<SchedulerState>,
    namespace_id: &NamespaceId,
    with: impl FnOnce(&mut HeldNamespace<SchedulerState>) -> T,
) -> Option<T> {
    namespaces
        .entry(namespace_id)
        .map(|entry| with(&mut super::lock(&entry)))
}
const DAY_MS: u64 = 24 * 60 * MINUTE_MS;

/// A fold age longer than any test's clock runs, for a test whose tail
/// stays unfolded below the fold thresholds.
const LONG_FOLD_AGE_MS: std::num::NonZeroU64 =
    std::num::NonZeroU64::new(loonfs::MAX_TAIL_COMMIT_AGE_MS - 1).unwrap();

/// Returns the fold age, in milliseconds, of the runtime that `config`
/// builds.
fn fold_age_ms(config: &TestConfig) -> u64 {
    config.runtime.fold_age_ms.get()
}

/// A server's runtime and scheduler over `store`, reading `clock`.
struct SchedulerServer {
    clock: Arc<ManualClock>,
    recorder: Arc<DefaultMetricsRecorder>,
    runtime: LoonFs<Writable>,
    maintenance: LoonFs<Writable>,
    grep_worker: Option<GrepWorker<SharedObjectStore>>,
    scheduler: Scheduler,
}

impl SchedulerServer {
    async fn start(store: SharedObjectStore, config: &TestConfig, now_ms: u64) -> Self {
        let clock = Arc::new(ManualClock::new(now_ms));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let runtime = LoonFs::builder_with_store(store, loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("round-server"))
            .config(loonfs::RuntimeConfig {
                min_publish_interval_ms: 0,
                ..config.runtime.clone()
            })
            .wall_clock(clock.clone())
            .monotonic_timer(clock.clone())
            .metrics_recorder(recorder.clone() as Arc<dyn MetricsRecorder>)
            .build()
            .await
            .expect("build the server runtime");
        let maintenance = runtime.clone();
        let grep_worker = config.grep.map(|_| {
            GrepWorker::new(
                runtime.object_store(),
                runtime.read_only(),
                loonfs_grep::GrepStepBudget::default(),
            )
        });
        let grep = grep_worker.clone().zip(config.grep).map(|(worker, grep)| {
            GrepIndexing::new(worker, grep.build_policy().expect("build the grep policy"))
        });
        let scheduler = Scheduler::new(
            config.scheduler,
            Arc::new(Namespaces::new(runtime.clone())),
            grep,
            recorder.as_ref(),
        );
        Self {
            clock,
            recorder,
            runtime,
            maintenance,
            grep_worker,
            scheduler,
        }
    }

    /// Opens `namespace_id`'s writer session in the server's runtime.
    fn session(&self, namespace_id: &NamespaceId) -> Namespace<Writable> {
        self.runtime
            .open_namespace(namespace_id)
            .expect("open the namespace")
    }

    async fn run_steps_after(&self, elapsed_ms: u64) {
        self.clock.advance_ms(elapsed_ms);
        self.scheduler.run_due_steps().await;
    }

    async fn enable_index(&self, namespace_id: &NamespaceId) {
        let handle = self
            .scheduler
            .inner
            .namespaces
            .open(namespace_id)
            .await
            .expect("hold namespace");
        self.grep_worker
            .as_ref()
            .expect("grep worker")
            .enable(&handle)
            .await
            .expect("enable grep");
        self.scheduler
            .inner
            .namespaces
            .mark_index_dirty(namespace_id);
    }

    async fn disable_index(&self, namespace_id: &NamespaceId) {
        let handle = self
            .scheduler
            .inner
            .namespaces
            .open(namespace_id)
            .await
            .expect("hold namespace");
        self.grep_worker
            .as_ref()
            .expect("grep worker")
            .disable(&handle)
            .await
            .expect("disable grep");
        self.scheduler
            .inner
            .namespaces
            .mark_index_dirty(namespace_id);
    }

    fn page_limit(mut self, page_limit: EffectiveLimit) -> Self {
        self.scheduler = self.scheduler.page_limit(page_limit);
        self
    }

    /// Sets whether the scheduler's rounds send operations, for a test that
    /// runs rounds with and without them on one server.
    fn send_operations(&mut self, send_operations: bool) {
        Arc::get_mut(&mut self.scheduler.inner)
            .expect("a test's scheduler has one owner")
            .config
            .send_operations = send_operations;
    }

    async fn wal_tail_objects(&self, namespace_id: &NamespaceId) -> u64 {
        self.maintenance
            .maintenance()
            .diagnostics(namespace_id)
            .await
            .expect("namespace diagnostics")
            .wal_tail_objects
    }

    fn counter(&self, name: &str, labels: &[(&str, &str)]) -> u64 {
        let snapshot = self.recorder.snapshot();
        let Some(entry) = snapshot
            .by_name(name)
            .find(|entry| entry.labels.as_slice() == labels)
        else {
            return 0;
        };
        match entry.value {
            MetricValue::Counter(value) => value,
            ref other => panic!("expected `{name}` to be a counter, found {other:?}"),
        }
    }

    /// Waits until the runtime's open writer sessions number `expected`, and
    /// fails the test if they never do. A session ends once its last admitted
    /// work finishes, which can be just after the call that admitted it
    /// returns.
    async fn wait_for_open_sessions(&self, expected: i64) {
        let open = || {
            let snapshot = self.recorder.snapshot();
            let open = snapshot
                .by_name("loonfs.publisher.sessions_open")
                .find_map(|entry| match entry.value {
                    MetricValue::Gauge(value) => Some(value),
                    _ => None,
                })
                .unwrap_or(0);
            open
        };
        for _ in 0..10_000 {
            if open() == expected {
                return;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(open(), expected, "open writer sessions");
    }

    async fn grep_status(&self, namespace_id: &NamespaceId) -> GrepIndexStatus {
        self.grep_worker
            .as_ref()
            .expect("a grep-maintaining server")
            .lifecycle(namespace_id)
            .await
            .expect("read the grep lifecycle")
    }
}

/// The settings of a test host: those of its runtime and its scheduler,
/// and those of its grep worker when it builds the grep index.
struct TestConfig {
    runtime: loonfs::RuntimeConfig,
    scheduler: SchedulerConfig,
    grep: Option<GrepWorkerConfig>,
}

/// A config with every default, and `grep` maintained when asked. The
/// runtime records remote traces, as the reference server's runtime does.
fn scheduler_config(grep: Option<GrepWorkerConfig>) -> TestConfig {
    TestConfig {
        runtime: loonfs::RuntimeConfig {
            trace_mode: loonfs::TraceMode::Remote,
            ..loonfs::RuntimeConfig::default()
        },
        scheduler: SchedulerConfig {
            max_concurrent_maintenance: crate::DEFAULT_MAX_CONCURRENT_MAINTENANCE,
            maintenance_interval_ms: crate::DEFAULT_MAINTENANCE_INTERVAL_MS,
            metadata_retry_interval_ms: crate::DEFAULT_METADATA_RETRY_INTERVAL_MS,
            round_interval_ms: crate::DEFAULT_ROUND_INTERVAL_MS,
            idle_session_close_after_ms: crate::DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS,
            collection_pass: true,
            send_operations: true,
        },
        grep,
    }
}

/// A writer that ran before the server started, on the real clock.
async fn seed_writer(store: &SharedObjectStore) -> (LoonFs<Writable>, u64) {
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("before-the-server"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("build the seed writer");
    let now_ms = writer.now_ms();
    (writer, now_ms)
}

/// Creates a namespace whose WAL tail holds one unfolded commit.
async fn seed_unfolded_tail(writer: &LoonFs<Writable>, namespace_id: &NamespaceId) {
    writer
        .create_namespace(namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    writer
        .open_namespace(namespace_id)
        .expect("open the namespace")
        .put_file("/tail.txt", b"unfolded", &test_actor())
        .await
        .expect("write the tail");
    writer.drain().await.expect("drain");
}

async fn keys_under(store: &dyn ObjectStore, prefix: &str) -> Vec<String> {
    store
        .list_prefix_stream(prefix)
        .try_collect()
        .await
        .expect("list keys")
}

fn local_store(root: &std::path::Path) -> Arc<LocalFsStore> {
    Arc::new(LocalFsStore::new(root).expect("local store"))
}

#[tokio::test]
async fn a_restart_then_one_round_folds_a_tail_past_the_fold_age_and_collects_garbage() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("aged-tail");
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id).await;
    writer
        .open_namespace(&namespace_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the first commit");
    writer
        .open_namespace(&namespace_id)
        .expect("open the namespace")
        .put_file("/second.txt", b"left unfolded", &test_actor())
        .await
        .expect("write a second commit");
    writer.shutdown().await.expect("stop the writer");
    drop(writer);

    let server = SchedulerServer::start(store.clone(), &scheduler_config(None), now_ms).await;
    let tail = server.wal_tail_objects(&namespace_id).await;
    assert!(tail > 0);
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        tail,
        "a tail younger than the fold age stays unfolded"
    );
    assert_eq!(
        server.counter("loonfs.gc.reclaimed", &[("category", "deleted_manifests")]),
        0,
        "nothing is past its grace yet"
    );

    server.clock.advance_ms(2 * DAY_MS);
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    assert!(
        server.counter("loonfs.gc.reclaimed", &[("category", "deleted_manifests")]) > 0,
        "a superseded manifest past its grace is collected"
    );
    assert_eq!(
        server
            .runtime
            .namespace(&namespace_id)
            .read_file("/second.txt")
            .await
            .expect("read the folded file")
            .bytes,
        b"left unfolded"
    );
}

/// Checks that a round with operations claims only the namespaces with work
/// due. A namespace whose tail reached the fold age gets a `metadata`
/// operation, whose session claims it and folds the tail, and a folded
/// namespace with nothing due gets no operation, so the round puts no
/// manifest and no WAL object of it. The idle namespace's requests are the
/// due report's discovery and the collection's reads, listings and raise of
/// the manifest boundary, and none puts a manifest or a WAL object.
#[tokio::test]
async fn a_round_claims_only_namespaces_with_work_due() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let store = Arc::new(RecordingStore::new(base, KeyPredicate::any()));
    let shared: SharedObjectStore = store.clone();
    let [idle, due] = ["idle", "due"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&shared).await;
    for namespace_id in [&idle, &due] {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer
        .open_namespace(&idle)
        .expect("open the idle namespace")
        .fold_wal()
        .await
        .expect("fold the idle namespace");
    writer.shutdown().await.expect("stop the writer");
    drop(writer);
    let epoch = |namespace_id: &NamespaceId| {
        let namespace = loonfs_core::test_support::namespace_store(&*store, namespace_id);
        async move {
            namespace
                .load_read_state()
                .await
                .expect("the head")
                .writer_epoch
        }
    };
    let (idle_epoch, due_epoch) = (epoch(&idle).await, epoch(&due).await);

    let server = SchedulerServer::start(shared, &scheduler_config(None), now_ms).await;
    store.reset();
    let report = server.round_after(2 * DAY_MS).await;
    assert!(report.complete);
    let operations = store.take();
    let idle_prefix = format!("namespaces/{idle}/");
    let idle_puts: Vec<_> = operations
        .iter()
        .filter(|operation| {
            operation.key().starts_with(&idle_prefix)
                && (operation.key().contains("/manifests/") || operation.key().contains("/wal/"))
                && matches!(
                    operation,
                    loonfs_test_support::stores::RecordedOperation::Put { .. }
                )
        })
        .collect();
    assert!(idle_puts.is_empty(), "{idle_puts:?}");
    assert_eq!(
        epoch(&idle).await,
        idle_epoch,
        "the idle namespace isn't claimed"
    );
    assert_eq!(
        epoch(&due).await.0,
        due_epoch.0 + 1,
        "the due namespace is claimed"
    );
    assert_eq!(
        server.wal_tail_objects(&due).await,
        0,
        "and its tail is folded"
    );
}

/// Checks that a round of a server whose writer sessions don't build sends
/// no operation for a compaction unit or for index work alone, so it opens no
/// session and claims neither namespace, and that it still folds a tail that
/// reached the fold age.
#[tokio::test]
async fn a_round_that_doesnt_build_opens_sessions_only_for_folds() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let [compaction, indexed, due] = ["compaction", "indexed", "due"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&store).await;
    for namespace_id in [&compaction, &indexed] {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    let delta_runs = loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get();
    for index in 0..delta_runs + 2 {
        let namespace = writer.open_namespace(&compaction).expect("open");
        namespace
            .put_file(&format!("/file-{index}"), b"body", &test_actor())
            .await
            .expect("put a file");
        namespace.fold_wal().await.expect("fold the file as a run");
    }
    let namespace = writer.open_namespace(&indexed).expect("open");
    namespace.fold_wal().await.expect("fold the tail");
    GrepWorker::new(
        writer.object_store(),
        writer.read_only(),
        loonfs_grep::GrepStepBudget::default(),
    )
    .enable(&namespace)
    .await
    .expect("enable grep");
    drop(namespace);
    seed_unfolded_tail(&writer, &due).await;
    writer.shutdown().await.expect("stop the writer");
    drop(writer);
    let epoch = |namespace_id: &NamespaceId| {
        let namespace = loonfs_core::test_support::namespace_store(&*store, namespace_id);
        async move {
            namespace
                .load_read_state()
                .await
                .expect("the head")
                .writer_epoch
        }
    };
    let epochs = [epoch(&compaction).await, epoch(&indexed).await];

    let mut config = scheduler_config(Some(GrepWorkerConfig::default()));
    config.runtime.writer_builds = false;
    let server = SchedulerServer::start(store.clone(), &config, now_ms).await;
    server.clock.advance_ms(2 * DAY_MS);
    assert!(
        server
            .maintenance
            .maintenance()
            .due_maintenance(&compaction)
            .await
            .expect("the due report")
            .compaction,
        "the due report shows the compaction unit"
    );
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        [epoch(&compaction).await, epoch(&indexed).await],
        epochs,
        "neither namespace is claimed"
    );
    assert_eq!(
        held_ids(&server.scheduler.inner.namespaces),
        std::slice::from_ref(&due),
        "the round opens a session only for the fold"
    );
    assert_eq!(server.wal_tail_objects(&due).await, 0, "the tail is folded");
    assert_matches!(
        server.grep_status(&indexed).await,
        GrepIndexStatus::Backfilling { .. }
    );
}

/// Checks that, when the runtime's writer sessions don't build, an idle
/// session whose namespace has a compaction unit due closes at the idle time,
/// because its metadata step finds the session's own work caught up.
#[tokio::test]
async fn an_idle_session_that_doesnt_build_closes_with_a_unit_due() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let mut config = scheduler_config(None);
    config.runtime.writer_builds = false;
    let server = SchedulerServer::start(store, &config, 0).await;
    let namespace_id = namespace_id("unit-left-due");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    let delta_runs = loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get();
    for index in 0..delta_runs + 2 {
        held.put_file(&format!("/file-{index}"), b"body", &test_actor())
            .await
            .expect("put a file");
        held.fold_wal().await.expect("fold the file as a run");
    }
    drop(held);
    assert!(
        server
            .maintenance
            .maintenance()
            .due_maintenance(&namespace_id)
            .await
            .expect("the due report")
            .compaction,
        "the due report shows the compaction unit"
    );
    let namespaces = &server.scheduler.inner.namespaces;
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(held_ids(namespaces), std::slice::from_ref(&namespace_id));
    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get())
        .await;
    assert!(
        held_ids(namespaces).is_empty(),
        "the session closes at the idle time with the unit still due"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks rounds over a namespace that a live writer in another runtime
/// writes. While nothing is due, a round sends no claim and the writer keeps
/// committing. Once the writer's tail reaches the fold age on the round's
/// server's clock, a round without operations still collects the namespace
/// and opens no session, so the writer's epoch stays and it keeps
/// committing, and a round with operations claims the namespace and folds
/// the tail, after which the writer's next commit returns `writer_fenced`.
#[tokio::test]
async fn a_round_claims_a_live_writers_namespace_only_with_operations_and_work_due() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("live");
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id).await;
    let session = writer
        .open_namespace(&namespace_id)
        .expect("the writer's session");
    session.fold_wal().await.expect("the writer folds its tail");
    let epoch = |store: SharedObjectStore| {
        let namespace_id = namespace_id.clone();
        async move {
            loonfs_core::test_support::namespace_store(store, &namespace_id)
                .load_read_state()
                .await
                .expect("the head")
                .writer_epoch
                .0
        }
    };
    let writer_epoch = epoch(store.clone()).await;

    let mut server = SchedulerServer::start(store.clone(), &scheduler_config(None), now_ms).await;
    assert!(server.round_after(0).await.complete);
    assert_eq!(
        epoch(store.clone()).await,
        writer_epoch,
        "nothing is due, so the round claims nothing"
    );
    session
        .put_file("/next.txt", b"next", &test_actor())
        .await
        .expect("the writer keeps committing");

    server.send_operations(false);
    assert!(server.round_after(2 * DAY_MS).await.complete);
    assert_eq!(
        epoch(store.clone()).await,
        writer_epoch,
        "the collection pass claims nothing"
    );
    assert!(held_ids(&server.scheduler.inner.namespaces).is_empty());
    assert!(server.wal_tail_objects(&namespace_id).await > 0);
    session
        .put_file("/still.txt", b"still", &test_actor())
        .await
        .expect("the writer keeps committing");

    server.send_operations(true);
    assert!(server.round_after(0).await.complete);
    assert_eq!(
        epoch(store.clone()).await,
        writer_epoch + 1,
        "the tail is past the fold age, so the round's operation claims"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    let fenced = session
        .put_file("/after.txt", b"after", &test_actor())
        .await
        .expect_err("the operation's claim fences the writer");
    assert_eq!(fenced.code(), loonfs::ErrorCode::WriterFenced);
    writer.shutdown().await.expect("stop the writer");
}

/// Checks that a round collects a deleted namespace and its pool, and
/// retires the namespace once the grace window passes, and that the
/// namespace's due report, which finds it deleted, ends its operations
/// without a failure, so the round opens no session for it.
#[tokio::test]
async fn a_round_retires_a_deleted_namespace_after_its_grace_and_sends_it_no_operation() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("deleted");
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id).await;
    writer
        .open_namespace(&namespace_id)
        .expect("open the namespace")
        .delete()
        .await
        .expect("delete the namespace");
    writer.shutdown().await.expect("stop the writer");
    let pool_id = loonfs_core::test_support::load_pool_id(&store, &namespace_id).await;
    let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    assert!(!keys_under(store.as_ref(), &content_prefix).await.is_empty());
    // A pool with content and no member entry is collected like any pool
    // without members: its content is deleted once it's older than the grace
    // window.
    let unlisted_member = loonfs_objectstore::keys::content_blob(
        &loonfs_types::PoolId::generate(),
        &loonfs_types::ContentId::generate(),
    );
    store
        .put_if_absent(&unlisted_member, bytes::Bytes::from_static(b"content"))
        .await
        .expect("an object of a pool without a member entry");

    let server = SchedulerServer::start(store.clone(), &scheduler_config(None), now_ms).await;
    assert!(server.scheduler.run_round().await.complete);
    assert!(
        held_ids(&server.scheduler.inner.namespaces).is_empty(),
        "the round opens no session for a deleted namespace"
    );
    assert!(
        !keys_under(store.as_ref(), &content_prefix).await.is_empty(),
        "content outlives the deletion until the grace window passes"
    );
    assert!(store.head(&unlisted_member).await.expect("head").is_some());

    server
        .clock
        .advance_ms(loonfs::GC_GRACE_WINDOW_MS + MINUTE_MS);
    let report = server.scheduler.run_round().await;
    assert_eq!(report.namespaces, 1, "a deleted namespace is still listed");
    assert!(report.complete);
    assert_eq!(
        keys_under(store.as_ref(), &content_prefix).await,
        Vec::<String>::new()
    );
    assert!(
        server.counter(
            "loonfs.gc.reclaimed",
            &[("category", "deleted_content_objects")]
        ) > 0,
        "the round's collection of the pool deletes the content"
    );
    assert_eq!(
        server.counter("loonfs.maintenance.call_failures", &[("call", "pool_gc")]),
        0,
        "a pool without a member entry is not a failed call"
    );
    assert!(store.head(&unlisted_member).await.expect("head").is_none());
    for call in MaintenanceCall::ALL {
        assert_eq!(
            server.call_failures(call),
            0,
            "a deleted namespace is not a failed `{}` call",
            call.as_str()
        );
    }
    assert!(held_ids(&server.scheduler.inner.namespaces).is_empty());
}

#[tokio::test]
async fn grep_gc_runs_in_a_round() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("grep-collected");
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id).await;
    writer.shutdown().await.expect("stop the writer");
    let server = SchedulerServer::start(
        store.clone(),
        &scheduler_config(Some(GrepWorkerConfig::default())),
        now_ms,
    )
    .await;
    let worker = server.grep_worker.as_ref().expect("grep worker");
    worker
        .enable(&server.session(&namespace_id))
        .await
        .expect("enable grep");
    assert!(server.scheduler.run_round().await.complete);
    server.scheduler.run_due_steps().await;
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Active { .. }
    );
    worker
        .disable(&server.session(&namespace_id))
        .await
        .expect("disable grep");
    let segments_prefix =
        loonfs_objectstore::keys::extension_segment_prefix(&namespace_id, &grep_extension_name());
    assert!(!keys_under(store.as_ref(), &segments_prefix)
        .await
        .is_empty());

    assert!(server.scheduler.run_round().await.complete);
    assert!(
        !keys_under(store.as_ref(), &segments_prefix)
            .await
            .is_empty(),
        "a disabled index keeps its segments until the grace passes"
    );
    server.clock.advance_ms(2 * DAY_MS);
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        keys_under(store.as_ref(), &segments_prefix).await,
        Vec::<String>::new()
    );
}

/// Checks that a round that finds index work due opens the namespace's
/// session and marks its index, so the session stays open without a
/// published seq or an indexed seq, and that the session's index steps then
/// build the backfill to active.
#[tokio::test]
async fn a_round_opens_a_session_whose_index_steps_drive_a_grep_backfill_to_active() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("backfilled");
    let (writer, now_ms) = seed_writer(&store).await;
    writer
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let session = writer
        .open_namespace(&namespace_id)
        .expect("open the namespace");
    let files = super::MAX_GREP_STEPS_PER_INDEX_STEP + 4;
    for index in 0..files {
        session
            .put_file(
                &format!("/file-{index}.txt"),
                format!("needle {index}\n").as_bytes(),
                &test_actor(),
            )
            .await
            .expect("write a file");
    }
    writer.shutdown().await.expect("stop the writer");
    let server = SchedulerServer::start(
        store,
        &scheduler_config(Some(GrepWorkerConfig {
            max_files_per_step: 1,
            ..GrepWorkerConfig::default()
        })),
        now_ms,
    )
    .await;
    server
        .grep_worker
        .as_ref()
        .expect("grep worker")
        .enable(&server.session(&namespace_id))
        .await
        .expect("enable grep");

    assert!(server.scheduler.run_round().await.complete);
    let namespaces = &server.scheduler.inner.namespaces;
    assert_eq!(
        with_held(namespaces, &namespace_id, |held| (
            held.index_dirty,
            held.handle.last_published_seq(),
            held.host_state.indexed_seq
        )),
        Some((true, None, None)),
        "the round's session stays open with its index marked"
    );
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Backfilling { .. },
        "the round builds nothing itself"
    );
    server.scheduler.run_due_steps().await;
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Backfilling { .. },
        "one index step runs at most {} build steps",
        super::MAX_GREP_STEPS_PER_INDEX_STEP
    );
    server.scheduler.run_due_steps().await;
    let status = server.grep_status(&namespace_id).await;
    let watermark = status
        .active_watermark()
        .unwrap_or_else(|| panic!("the next index step finishes the backfill, found {status:?}"));
    assert_eq!(
        watermark.built_through_seq(),
        loonfs::CommitSeq(u64::try_from(files).expect("file count fits"))
    );
}

/// Checks that a round reads a namespace's index item on its own. A grep
/// entry that this build can't read fails the index check, which counts as a
/// failed `grep_index` call, and the namespace still gets the `metadata`
/// operation that folds its tail past the fold age. The grep entry lives in
/// the namespace's manifest, which every core read loads too, so the test
/// publishes an entry of a newer version than this build reads instead of
/// failing a store key.
#[tokio::test]
async fn a_failing_index_check_leaves_the_round_to_send_the_fold() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let namespace_id = namespace_id("unreadable-index");
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .expect("open the namespace");
    let basis = namespace
        .load_extension_basis()
        .await
        .expect("load the basis");
    let published = namespace
        .install(loonfs::Build::Extension(
            loonfs::engine::ExtensionBuild::new(
                &basis,
                grep_extension_name(),
                loonfs_types::format::manifest::ExtensionEntry::new(
                    3,
                    Vec::new(),
                    serde_json::Map::new(),
                ),
            ),
        ))
        .await
        .expect("publish an entry of a newer version");
    assert_matches!(published, loonfs::InstallOutcome::Installed { .. });
    // A commit after the entry's publication leaves a tail for the round's
    // fold, and a writer that stops without its shutdown's close leaves the
    // tail as a process that dies does.
    namespace
        .put_file("/after.txt", b"unfolded", &test_actor())
        .await
        .expect("write the tail");
    writer.drain().await.expect("drain");
    drop((namespace, writer));

    let server = SchedulerServer::start(
        store,
        &scheduler_config(Some(GrepWorkerConfig::default())),
        now_ms + 20 * MINUTE_MS,
    )
    .await;
    assert!(server.wal_tail_objects(&namespace_id).await > 0);
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        0,
        "the failed index check doesn't stop the fold"
    );
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    assert_eq!(server.call_failures(MaintenanceCall::Metadata), 0);
}

#[tokio::test]
async fn a_round_survives_a_failing_namespace() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let names = ["alpha", "beta", "gamma"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in &names {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer.shutdown().await.expect("stop the writer");
    let failing_prefix = loonfs_objectstore::keys::namespace_prefix(&names[1]);
    let store = Arc::new(FailStore::matching(
        LocalFsStore::new(directory.path()).expect("local store"),
        move |operation| operation.key().starts_with(&failing_prefix),
        InjectedError::Transport("injected for one namespace".to_owned()),
    ));
    store.fail_all();
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, now_ms + 20 * MINUTE_MS).await;

    let report = server.scheduler.run_round().await;
    assert_eq!(report.namespaces, 3);
    assert!(
        !report.complete,
        "the failing namespace has no collection result"
    );
    store.clear();
    assert_eq!(server.wal_tail_objects(&names[0]).await, 0);
    assert!(server.wal_tail_objects(&names[1]).await > 0);
    assert_eq!(server.wal_tail_objects(&names[2]).await, 0);
    assert_eq!(
        server.counter("loonfs.maintenance.call_failures", &[("call", "metadata")]),
        1
    );

    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        server.wal_tail_objects(&names[1]).await,
        0,
        "a round's operation keeps no retry state, so the next round sends it again"
    );
}

/// Checks that a round reports the sum and the minimum of what its
/// collections return, and that a failed collection or a failed listing
/// leaves the report not complete.
#[tokio::test]
async fn a_round_reports_what_its_collections_listed_and_whether_it_covered_the_store() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let names = ["alpha", "beta"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in &names {
        seed_unfolded_tail(&writer, namespace_id).await;
        // The pool's collection reports when it can reclaim the open upload.
        writer
            .open_namespace(namespace_id)
            .expect("open the namespace")
            .create_upload(&test_actor())
            .await
            .expect("create an upload");
    }
    writer.shutdown().await.expect("stop the writer");
    // The key whose listing fails. An empty key matches no listing.
    let failing_listing = Arc::new(Mutex::new(String::new()));
    let store = Arc::new(FailStore::matching(
        LocalFsStore::new(directory.path()).expect("local store"),
        {
            let failing_listing = failing_listing.clone();
            move |operation| {
                matches!(operation.kind(), OperationKind::List)
                    && operation.key() == *super::lock(&failing_listing)
            }
        },
        InjectedError::Transport("injected listing failure".to_owned()),
    ));
    store.fail_all();
    let server =
        SchedulerServer::start(store, &scheduler_config(None), now_ms + 20 * MINUTE_MS).await;
    // The first round folds the tails and collects what the writer left
    // behind. The clock doesn't move after it, so the calls below and the
    // next round delete nothing and list the same objects.
    assert!(server.scheduler.run_round().await.complete);

    let mut namespace_results = Vec::new();
    let mut pool_results = Vec::new();
    for namespace_id in &names {
        let response = server
            .maintenance
            .maintenance()
            .gc(namespace_id)
            .await
            .expect("collect");
        namespace_results.push((response.listed_bytes, response.next_reclamation_at_ms));
        let pool_id = loonfs_core::test_support::load_pool_id(base.as_ref(), namespace_id).await;
        let response = server
            .maintenance
            .maintenance()
            .gc_pool(&pool_id)
            .await
            .expect("collect");
        pool_results.push((response.listed_bytes, response.next_reclamation_at_ms));
    }
    let report =
        |namespaces: usize, pools: usize, results: Vec<(u64, Option<u64>)>| CollectionReport {
            namespaces,
            pools,
            listed_bytes: results.iter().map(|(bytes, _)| bytes).sum(),
            complete: false,
            next_reclamation_at_ms: results.iter().filter_map(|(_, at_ms)| *at_ms).min(),
        };
    let every_result = [namespace_results.clone(), pool_results.clone()].concat();
    assert!(every_result.iter().all(|(bytes, _)| *bytes > 0));
    assert!(every_result.iter().any(|(_, at_ms)| at_ms.is_some()));
    assert_eq!(
        server.scheduler.run_round().await,
        CollectionReport {
            complete: true,
            ..report(2, 2, every_result.clone())
        }
    );

    // Only the second namespace's collection lists that namespace's
    // extensions prefix.
    *super::lock(&failing_listing) = loonfs_objectstore::keys::extensions_prefix(&names[1]);
    let mut others = every_result.clone();
    others.remove(1);
    assert_eq!(server.scheduler.run_round().await, report(2, 2, others));
    for (call, failures) in [
        (MaintenanceCall::Metadata, 0),
        (MaintenanceCall::Gc, 1),
        (MaintenanceCall::PoolGc, 0),
    ] {
        assert_eq!(server.call_failures(call), failures, "{call:?}");
    }

    *super::lock(&failing_listing) = "pools/".to_owned();
    assert_eq!(
        server.scheduler.run_round().await,
        report(2, 0, namespace_results)
    );

    *super::lock(&failing_listing) = "namespaces/".to_owned();
    assert_eq!(server.scheduler.run_round().await, report(0, 0, Vec::new()));
}

/// Forwards every call to a local store, and panics on a read of one
/// namespace's manifest boundary while armed.
#[derive(Debug)]
struct PanicOnBoundaryRead {
    inner: LocalFsStore,
    boundary_key: String,
    armed: AtomicBool,
}

#[async_trait::async_trait]
impl ObjectStore for PanicOnBoundaryRead {
    loonfs_test_support::delegate_object_store!(self => self.inner;
        head,
        checksum_algorithm,
        identity,
        create_multipart_upload,
        complete_multipart_upload,
        abort_multipart_upload,
        get,
        put,
        put_streamed,
        put_immutable_verified,
        assemble,
        delete,
        list_entries_from_stream,
        list_child_prefixes,
    );

    async fn get_with_metadata(
        &self,
        key: &str,
    ) -> Result<Option<loonfs_objectstore::ObjectBody>, ObjectStoreError> {
        if self.armed.load(Ordering::SeqCst) && key == self.boundary_key {
            panic!("injected panic reading `{key}`");
        }
        self.inner.get_with_metadata(key).await
    }
}

/// Checks that a panic in the operations of one namespace, at the read of
/// its due report, is a failed call that leaves the round to send the other
/// namespaces their operations, and that it changes no retry state of the
/// namespace's open session, so the next round sends the operations again.
#[tokio::test]
async fn a_panic_in_one_namespaces_operations_leaves_the_round_to_finish_the_others() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let names = ["alpha", "beta", "gamma"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in &names {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer.shutdown().await.expect("stop the writer");
    let store = Arc::new(PanicOnBoundaryRead {
        inner: LocalFsStore::new(directory.path()).expect("local store"),
        boundary_key: loonfs_objectstore::keys::boundary(&names[1]),
        armed: AtomicBool::new(false),
    });
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, now_ms + 20 * MINUTE_MS).await;
    let _held = server
        .scheduler
        .inner
        .namespaces
        .open(&names[1])
        .await
        .expect("hold the namespace that panics");
    store.armed.store(true, Ordering::SeqCst);

    assert!(!server.round_after(0).await.complete);
    store.armed.store(false, Ordering::SeqCst);
    assert_eq!(server.wal_tail_objects(&names[0]).await, 0);
    assert!(server.wal_tail_objects(&names[1]).await > 0);
    assert_eq!(
        server.wal_tail_objects(&names[2]).await,
        0,
        "the panic doesn't stop the operations of other namespaces"
    );
    // The read of the due report panics, which counts as a failed metadata
    // call and ends the namespace's operations. The collections of the
    // namespace and its pool read the same manifest boundary, so they panic
    // too.
    assert_eq!(server.counter("loonfs.maintenance.call_panics", &[]), 3);
    for (call, failures) in [
        (MaintenanceCall::Metadata, 1),
        (MaintenanceCall::Retention, 0),
        (MaintenanceCall::Gc, 1),
        (MaintenanceCall::PoolGc, 1),
    ] {
        assert_eq!(server.call_failures(call), failures, "{call:?}");
    }
    assert_eq!(
        server.retry(&names[1], MaintenanceCall::Metadata),
        StepRetry::default(),
        "an operation's failure changes no retry state of the session's steps"
    );

    assert!(server.round_after(0).await.complete);
    assert_eq!(
        server.wal_tail_objects(&names[1]).await,
        0,
        "the next round sends the operation again"
    );
}

/// A server over a store whose `failing` calls fail once armed, holding a
/// session whose WAL tail has one commit. The returned handle keeps the
/// session from closing while a test holds it.
async fn held_failing_server(
    directory: &std::path::Path,
    config: &TestConfig,
    failing: OperationSelector,
) -> (
    Arc<FailStore<LocalFsStore>>,
    SchedulerServer,
    NamespaceId,
    Namespace<Writable>,
) {
    let store = Arc::new(FailStore::new(
        LocalFsStore::new(directory).expect("local store"),
        KeyPredicate::any(),
        failing,
        InjectedError::PermissionDenied("expired credentials".to_owned()),
    ));
    let server = SchedulerServer::start(store.clone(), config, 0).await;
    let namespace_id = namespace_id("held-failing");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("hold the session");
    held.put_file("/tail.txt", b"unfolded", &test_actor())
        .await
        .expect("write the tail");
    (store, server, namespace_id, held)
}

impl SchedulerServer {
    fn call_failures(&self, call: MaintenanceCall) -> u64 {
        self.counter(
            "loonfs.maintenance.call_failures",
            &[("call", call.as_str())],
        )
    }

    fn retry(&self, namespace_id: &NamespaceId, call: MaintenanceCall) -> StepRetry {
        with_held(&self.scheduler.inner.namespaces, namespace_id, |held| {
            call.retry(&held.host_state)
        })
        .expect("a held session")
        .expect("a call that keeps retry state")
    }

    /// When the held session's last metadata step said its tail reaches the
    /// fold age.
    fn fold_due_at_ms(&self, namespace_id: &NamespaceId) -> Option<u64> {
        with_held(&self.scheduler.inner.namespaces, namespace_id, |held| {
            held.host_state.fold_due_at_ms
        })
        .expect("a held session")
    }

    /// Whether the held session's last metadata step left work due, so the
    /// scheduler waits for the metadata retry time before the next step.
    fn metadata_left_due(&self, namespace_id: &NamespaceId) -> bool {
        self.retry(namespace_id, MaintenanceCall::Metadata)
            .retry_at_ms
            > self.scheduler.inner.timer.monotonic_now_ms()
    }

    /// Makes the metadata call that a session's metadata step makes, and
    /// returns whether it finds the namespace's metadata caught up.
    async fn metadata_caught_up(&self, namespace_id: &NamespaceId) -> bool {
        self.maintenance
            .open_namespace(namespace_id)
            .expect("open namespace")
            .maintain_metadata_while_due(&loonfs::MaintenanceCancellation::new())
            .await
            .expect("the metadata call")
            .outcome
            == loonfs::MetadataMaintenanceOutcome::CaughtUp
    }

    async fn round_after(&self, elapsed_ms: u64) -> CollectionReport {
        self.clock.advance_ms(elapsed_ms);
        self.scheduler.run_round().await
    }

    /// Checks that the session steps make a held session's failing `call` again exactly
    /// when each wait in `wait_seconds` ends, from the call's first failure.
    async fn run_steps_through_retries(
        &self,
        namespace_id: &NamespaceId,
        call: MaintenanceCall,
        wait_seconds: &[u64],
    ) {
        for (attempts, wait_s) in (1..).zip(wait_seconds) {
            assert_eq!(self.retry(namespace_id, call).attempts, attempts);
            let failures = self.call_failures(call);
            self.run_steps_after(wait_s * 1_000 - 1).await;
            assert_eq!(
                self.call_failures(call),
                failures,
                "failure {attempts} waits {wait_s} s"
            );
            self.run_steps_after(1).await;
            assert_eq!(
                self.call_failures(call),
                failures + 1,
                "failure {attempts} is retried after {wait_s} s"
            );
        }
    }
}

/// Checks a failing metadata step's schedule with the default 5-second
/// maintenance interval and 5-minute metadata retry interval: the later of
/// the retry interval and a backoff that starts at one maintenance interval.
#[tokio::test]
async fn a_failing_metadata_step_waits_its_interval() {
    const WAIT_SECONDS: [u64; 3] = [300, 300, 300];
    let directory = tempdir().expect("tempdir");
    let mut config = scheduler_config(None);
    assert_eq!(
        (
            config.scheduler.maintenance_interval_ms.get(),
            config.scheduler.metadata_retry_interval_ms.get()
        ),
        (5_000, 5 * MINUTE_MS)
    );
    // The tail is due from the first run, so each metadata step folds it
    // and reaches the failing store.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    let (store, server, namespace_id, held) =
        held_failing_server(directory.path(), &config, OperationSelector::Any).await;
    store.fail_all();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    server
        .run_steps_through_retries(&namespace_id, MaintenanceCall::Metadata, &WAIT_SECONDS)
        .await;
    store.clear();
    server
        .run_steps_after(WAIT_SECONDS[WAIT_SECONDS.len() - 1] * 1_000)
        .await;
    assert_eq!(
        server
            .retry(&namespace_id, MaintenanceCall::Metadata)
            .attempts,
        0,
        "the step's success clears the backoff"
    );
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        0,
        "a permission failure is retried, not skipped for good"
    );
    held.put_file("/again.txt", b"unfolded", &test_actor())
        .await
        .expect("write another tail");
    store.fail_all();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(
        server
            .retry(&namespace_id, MaintenanceCall::Metadata)
            .attempts,
        1,
        "a failure after a success starts a new backoff"
    );
}

/// Returns a server whose held session has a folded tail and its grep index
/// enabled and dirty, over a store whose every call fails once armed, as
/// [`held_failing_server`] does. The session's metadata step then finds its
/// metadata caught up from its position and sends no request, so the index
/// step is the only call that reaches the store.
async fn held_failing_index_server(
    directory: &std::path::Path,
) -> (
    TestConfig,
    Arc<FailStore<LocalFsStore>>,
    SchedulerServer,
    NamespaceId,
    Namespace<Writable>,
) {
    let mut config = scheduler_config(Some(GrepWorkerConfig::default()));
    config.runtime.fold_age_ms = LONG_FOLD_AGE_MS;
    let (store, server, namespace_id, held) =
        held_failing_server(directory, &config, OperationSelector::Any).await;
    held.fold_wal().await.expect("fold the tail");
    server.enable_index(&namespace_id).await;
    (config, store, server, namespace_id, held)
}

/// Checks a failing index step's schedule with the default 5-second
/// maintenance interval: a backoff that starts at one interval and doubles up
/// to an hour.
#[tokio::test]
async fn a_failing_index_step_backs_off_from_one_interval_to_an_hour() {
    const WAIT_SECONDS: [u64; 12] = [5, 10, 20, 40, 80, 160, 320, 640, 1_280, 2_560, 3_600, 3_600];
    let directory = tempdir().expect("tempdir");
    let (config, store, server, namespace_id, _held) =
        held_failing_index_server(directory.path()).await;
    store.fail_all();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    server
        .run_steps_through_retries(&namespace_id, MaintenanceCall::GrepIndex, &WAIT_SECONDS)
        .await;
    assert_eq!(server.call_failures(MaintenanceCall::Metadata), 0);
}

/// Checks that a failing call keeps an idle session open, so the scheduler
/// retries the call on its backoff, until the backoff reaches the cap, and
/// that the session then closes.
#[tokio::test]
async fn an_idle_session_with_a_failing_call_closes_once_its_backoff_reaches_the_cap() {
    let directory = tempdir().expect("tempdir");
    let (config, store, server, namespace_id, held) =
        held_failing_index_server(directory.path()).await;
    let namespaces = &server.scheduler.inner.namespaces;
    drop(held);
    store.fail_all();

    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get())
        .await;
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    assert_eq!(
        held_ids(namespaces),
        std::slice::from_ref(&namespace_id),
        "a transient failure keeps the idle session held"
    );

    let attempts = || {
        server
            .retry(&namespace_id, MaintenanceCall::GrepIndex)
            .attempts
    };
    while super::retries::backoff_ms(config.scheduler.maintenance_interval_ms.get(), attempts())
        < super::MAX_STEP_BACKOFF_MS
    {
        let failures = server.call_failures(MaintenanceCall::GrepIndex);
        server.run_steps_after(super::MAX_STEP_BACKOFF_MS).await;
        assert_eq!(
            server.call_failures(MaintenanceCall::GrepIndex),
            failures + 1,
            "the scheduler retries the call on its backoff"
        );
        assert!(!held_ids(namespaces).is_empty());
    }
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert!(
        held_ids(namespaces).is_empty(),
        "a call whose backoff reached the cap doesn't keep an idle session open"
    );
}

#[tokio::test]
async fn a_parked_namespace_does_not_hold_up_later_pages() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let parked = namespace_id("a-parked");
    let later = ["b-later", "c-later", "d-later", "e-later", "f-later"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in std::iter::once(&parked).chain(&later) {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer.shutdown().await.expect("stop the writer");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&parked)),
        OperationSelector::Any,
    ));
    let mut config = scheduler_config(None);
    config.scheduler.max_concurrent_maintenance = const { std::num::NonZeroUsize::new(2).unwrap() };
    let server = SchedulerServer::start(store.clone(), &config, now_ms + 20 * MINUTE_MS)
        .await
        .page_limit(page_limit(2));

    store.block_next();
    let round = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_round().await }
    });
    loonfs_test_support::clock::bounded(Duration::from_secs(10), async {
        store.wait_until_blocked().await;
        for namespace_id in &later {
            while server.wal_tail_objects(namespace_id).await > 0 {
                tokio::task::yield_now().await;
            }
        }
    })
    .await
    .expect(
        "every namespace on the later pages gets its operations while the first namespace is parked",
    );
    assert!(
        !round.is_finished(),
        "the round waits for the parked namespace"
    );

    store.release();
    let report = round.await.expect("join the round");
    assert_eq!(report.namespaces, 1 + later.len());
    assert!(report.complete);
    assert_eq!(server.wal_tail_objects(&parked).await, 0);
}

#[tokio::test]
async fn a_listing_failure_on_a_later_page_lets_started_namespaces_finish_and_fails_the_round() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let [parked, started, unlisted] = ["a-parked", "b-started", "c-unlisted"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in [&parked, &started, &unlisted] {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer.shutdown().await.expect("stop the writer");
    let listings = AtomicUsize::new(0);
    let failing = FailStore::matching(
        LocalFsStore::new(directory.path()).expect("local store"),
        move |operation| {
            matches!(operation.kind(), OperationKind::List)
                && operation.key() == "namespaces/"
                && listings.fetch_add(1, Ordering::SeqCst) == 2
        },
        InjectedError::Transport("injected for the third page".to_owned()),
    );
    failing.fail_all();
    let store = Arc::new(BlockingStore::new(
        failing,
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&parked)),
        OperationSelector::Any,
    ));
    let mut config = scheduler_config(None);
    config.scheduler.max_concurrent_maintenance = const { std::num::NonZeroUsize::new(2).unwrap() };
    let server = SchedulerServer::start(store.clone(), &config, now_ms + 20 * MINUTE_MS)
        .await
        .page_limit(page_limit(1));

    store.block_next();
    let round = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_round().await }
    });
    loonfs_test_support::clock::bounded(Duration::from_secs(10), async {
        store.wait_until_blocked().await;
        while store.inner().attempts() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the third listing fails while the first namespace is parked");
    assert!(
        !round.is_finished(),
        "the round waits for the namespace it started"
    );

    store.release();
    let report = round.await.expect("join the round");
    assert_eq!(
        (report.namespaces, report.pools, report.complete),
        (2, 0, false),
        "the round counts the two namespaces listed before the failure, and collects no pool"
    );
    assert_eq!(
        server.wal_tail_objects(&parked).await,
        0,
        "the parked namespace finishes before the round returns"
    );
    assert_eq!(server.wal_tail_objects(&started).await, 0);
    assert!(
        server.wal_tail_objects(&unlisted).await > 0,
        "no namespace starts its operations after the failed listing"
    );
    assert_eq!(
        server.counter("loonfs.maintenance.rounds", &[("result", "error")]),
        1
    );
}

/// Checks that a round after the scheduler's stop lists nothing and isn't
/// complete.
#[tokio::test]
async fn a_round_after_the_stop_is_not_complete() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = local_store(directory.path());
    let (writer, now_ms) = seed_writer(&store).await;
    seed_unfolded_tail(&writer, &namespace_id("alpha")).await;
    writer.shutdown().await.expect("stop the writer");
    let server =
        SchedulerServer::start(store, &scheduler_config(None), now_ms + 20 * MINUTE_MS).await;
    assert!(server.scheduler.run_round().await.complete);

    server.scheduler.inner.stop.cancel();
    assert_eq!(
        server.scheduler.run_round().await,
        CollectionReport {
            namespaces: 0,
            pools: 0,
            listed_bytes: 0,
            complete: false,
            next_reclamation_at_ms: None,
        }
    );
}

/// Checks that a stop between two pages of the namespace listing leaves the
/// second page unlisted and the round not complete, though each namespace of
/// the first page has a collection result. The test blocks the first
/// namespace's collection while it lists the namespace's extensions prefix,
/// and stops the scheduler then. The round's namespace listing never reads
/// that prefix, and a running collection doesn't check the stop.
#[tokio::test]
async fn a_stop_between_two_pages_leaves_the_round_not_complete() {
    let directory = tempdir().expect("tempdir");
    let base: SharedObjectStore = local_store(directory.path());
    let [parked, unlisted] = ["a-parked", "b-unlisted"].map(namespace_id);
    let (writer, now_ms) = seed_writer(&base).await;
    for namespace_id in [&parked, &unlisted] {
        seed_unfolded_tail(&writer, namespace_id).await;
    }
    writer.shutdown().await.expect("stop the writer");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::extensions_prefix(&parked)),
        OperationSelector::Any,
    ));
    let mut config = scheduler_config(None);
    config.scheduler.max_concurrent_maintenance = const { std::num::NonZeroUsize::new(1).unwrap() };
    let server = SchedulerServer::start(store.clone(), &config, now_ms + 20 * MINUTE_MS)
        .await
        .page_limit(page_limit(1));

    store.block_next();
    let round = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_round().await }
    });
    loonfs_test_support::clock::bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the first namespace's collection blocks");
    server.scheduler.inner.stop.cancel();
    store.release();
    let report = round.await.expect("join the round");
    assert_eq!(
        (report.namespaces, report.pools, report.complete),
        (1, 0, false),
        "the round counts the namespace of the first page and lists no later page"
    );
    assert!(report.listed_bytes > 0, "the first namespace was collected");
    assert_eq!(server.wal_tail_objects(&parked).await, 0);
    assert!(
        server.wal_tail_objects(&unlisted).await > 0,
        "no namespace starts its operations after the stop"
    );
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Grep {
    NotMaintained,
    Maintained,
    Enabled,
}

/// Requests one idle namespace costs in a round, with and without the
/// round's operations, and how many of them are lists. The round includes
/// the collection of the namespace's pool. Each call finds the namespace's
/// newest manifest with a read of the manifest boundary, a listing of the
/// manifests, and a second read of the boundary. An earlier round loaded the
/// newest manifest into the segment cache, so no call sends a GET for it.
/// The pool's collection then checks the manifest with a GET of the WAL
/// number after it, a HEAD of the manifest number after it, and a read of
/// the boundary, so it sends 6 requests before its own listings. The
/// namespace's collection takes its roots from the manifest that its find
/// returns, so it sends the 3 requests of the find and then 5 listings. The
/// pool's collection lists the upload sessions and the member entries before
/// it reads the member, and then lists the member's snapshots and the
/// content, so the two collections cost 8 and 10, which is 18 requests for
/// the collection pass whether or not the host builds the grep index.
///
/// The operations add the due report, which finds and checks the manifest as
/// the pool's collection does (6). Nothing is due, so the round opens no
/// session and sends no operation. On a grep index host, the report adds a
/// check of whether index work is due, which finds the newest manifest (3).
///
/// An enabled index was published by a session that claimed the namespace,
/// and the claim's fence stays in the WAL tail with no commit, so no fold is
/// due for it. The pool's collection reads the member's roots from a
/// discovery of the head, which reads every WAL object above the manifest,
/// the fence and the two WAL numbers after it, to find the tip (12), so the
/// collection pass costs 20. The first round's operation opened each
/// namespace's session for its index work, and the session's index step
/// built the index, so the session stays open. The due report reads the tail
/// from the store all the same, so it costs 8, and the grep check finds the
/// newest manifest and checks it with a HEAD of the next manifest number and
/// a read of the boundary (5). The docs quote these numbers.
const IDLE_ROUND_REQUESTS: [(Grep, Operations, usize, usize); 6] = [
    (Grep::NotMaintained, Operations::Off, 18, 11),
    (Grep::NotMaintained, Operations::On, 24, 12),
    (Grep::Maintained, Operations::Off, 18, 11),
    (Grep::Maintained, Operations::On, 27, 13),
    (Grep::Enabled, Operations::Off, 20, 11),
    (Grep::Enabled, Operations::On, 33, 13),
];

/// Whether a test's rounds send operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operations {
    Off,
    On,
}

#[tokio::test(start_paused = true)]
async fn an_idle_round_costs_one_listing_per_page_and_a_fixed_number_of_requests_per_namespace() {
    for (grep, sends, per_namespace, lists_per_namespace) in IDLE_ROUND_REQUESTS {
        let directory = tempdir().expect("tempdir");
        let base: SharedObjectStore = local_store(directory.path());
        let names = ["first", "second", "third"].map(namespace_id);
        let (writer, now_ms) = seed_writer(&base).await;
        let seed_maintenance = writer.clone();
        for namespace_id in &names {
            seed_unfolded_tail(&writer, namespace_id).await;
            seed_maintenance
                .open_namespace(namespace_id)
                .expect("open namespace")
                .fold_wal()
                .await
                .expect("fold the tail");
        }
        writer.shutdown().await.expect("stop the writer");
        // The server's clock starts two days after the seed's, and an
        // install refuses a grep segment whose provider timestamp is more
        // than the age bound behind the writer's clock. So the store dates
        // grep's segments two days later too, as a provider's clock would
        // follow the writer's.
        let store = Arc::new(RecordingStore::new(
            loonfs_test_support::stores::MetadataMapStore::new(
                LocalFsStore::new(directory.path()).expect("local store"),
                KeyPredicate::family(
                    loonfs_objectstore::layout::DurableObjectFamily::ExtensionSegment,
                ),
                |mut metadata| {
                    metadata.last_modified_at_ms =
                        metadata.last_modified_at_ms.map(|at_ms| at_ms + 2 * DAY_MS);
                    metadata
                },
            ),
            KeyPredicate::any(),
        ));
        let mut config =
            scheduler_config((grep != Grep::NotMaintained).then(GrepWorkerConfig::default));
        config.scheduler.send_operations = sends == Operations::On;
        let server = SchedulerServer::start(store.clone(), &config, now_ms + 2 * DAY_MS).await;
        if grep == Grep::Enabled {
            for namespace_id in &names {
                server
                    .grep_worker
                    .as_ref()
                    .expect("grep worker")
                    .enable(&server.session(namespace_id))
                    .await
                    .expect("enable grep");
                // The enable's session claimed the namespace, which leaves
                // the claim's fence in the WAL tail and no commit, so no fold
                // is due.
                let maintenance = server.maintenance.maintenance();
                let diagnostics = maintenance
                    .diagnostics(namespace_id)
                    .await
                    .expect("diagnostics");
                assert_eq!(diagnostics.wal_tail_objects, 1, "the claim's fence");
                assert_eq!(diagnostics.wal_tail_oldest_commit_at_ms, None, "no commit");
                assert!(
                    !maintenance
                        .due_maintenance(namespace_id)
                        .await
                        .expect("the due check")
                        .any(),
                    "nothing is due"
                );
            }
        }
        let scheduler = server.scheduler.page_limit(page_limit(2));
        // The first round collects what the seed left behind, so the rounds
        // below find nothing to collect and nothing inside its grace. With
        // operations, it opens the session of each namespace whose enabled
        // index has work, and the session's index step builds the index.
        assert!(scheduler.run_round().await.complete);
        scheduler.run_due_steps().await;
        // An index's publication drops the runtime's cached head, so this
        // round loads each head again, and the round below finds it cached,
        // as an idle namespace's rounds do.
        assert!(scheduler.run_round().await.complete);

        let mut pool_prefixes = Vec::new();
        for namespace_id in &names {
            let pool_id =
                loonfs_core::test_support::load_pool_id(base.as_ref(), namespace_id).await;
            pool_prefixes.push(loonfs_objectstore::keys::pool_prefix(&pool_id));
        }
        store.reset();
        assert!(scheduler.run_round().await.complete);
        let operations = store.take();
        let listings = operations
            .iter()
            .filter(|operation| {
                matches!(operation, RecordedOperation::List { .. })
                    && operation.key() == "namespaces/"
            })
            .count();
        assert_eq!(listings, 2, "three namespaces at two per page");
        let pool_listings = operations
            .iter()
            .filter(|operation| {
                matches!(operation, RecordedOperation::List { .. }) && operation.key() == "pools/"
            })
            .count();
        assert_eq!(pool_listings, 2, "three pools at two per page");
        for (namespace_id, pool) in names.iter().zip(&pool_prefixes) {
            let prefix = loonfs_objectstore::keys::namespace_prefix(namespace_id);
            let namespace_requests: Vec<_> = operations
                .iter()
                .filter(|operation| {
                    operation.key().starts_with(&prefix) || operation.key().starts_with(pool)
                })
                .collect();
            let lists = namespace_requests
                .iter()
                .filter(|operation| matches!(operation, RecordedOperation::List { .. }))
                .count();
            assert_eq!(
                (namespace_requests.len(), lists),
                (per_namespace, lists_per_namespace),
                "requests and lists for `{namespace_id}`, grep {grep:?}, operations {sends:?}"
            );
        }
        assert_eq!(
            operations.len(),
            listings + pool_listings + names.len() * per_namespace
        );
    }
}

/// Requests that one retired namespace whose prefix stores its boundary and
/// its fences costs in a round, under the namespace's prefix, with and
/// without the round's operations, and how many of them are lists. The
/// namespace's collection reads the boundary and lists the namespace's
/// prefix (2). With the operations, the due report reads the boundary too
/// and stops at the retired boundary (1), and its error ends the operations,
/// so the round makes no grep index call and no retention advance for the
/// namespace, and a maintained grep index adds nothing. The namespace's
/// retirement deleted its member entry, so the pool's collection doesn't
/// read the namespace. A retired namespace can't enable grep, so the enabled
/// case is left out.
const RETIRED_ROUND_REQUESTS: [(Operations, usize, usize); 2] =
    [(Operations::Off, 2, 1), (Operations::On, 3, 1)];

#[tokio::test(start_paused = true)]
#[allow(
    clippy::disallowed_methods,
    reason = "drives paused Tokio timers during scheduler round test"
)]
async fn a_retired_namespace_costs_a_round_a_fixed_number_of_requests_and_no_failure() {
    for (grep, (operations, requests, lists_per_round)) in [Grep::NotMaintained, Grep::Maintained]
        .into_iter()
        .flat_map(|grep| RETIRED_ROUND_REQUESTS.map(|counts| (grep, counts)))
    {
        let directory = tempdir().expect("tempdir");
        let base: SharedObjectStore = local_store(directory.path());
        let retired = namespace_id("retired");
        let (writer, now_ms) = seed_writer(&base).await;
        seed_unfolded_tail(&writer, &retired).await;
        writer
            .open_namespace(&retired)
            .expect("open the namespace")
            .delete()
            .await
            .expect("delete the namespace");
        writer.shutdown().await.expect("stop the writer");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("local store"),
            KeyPredicate::any(),
        ));
        let mut config =
            scheduler_config((grep != Grep::NotMaintained).then(GrepWorkerConfig::default));
        config.scheduler.send_operations = operations == Operations::On;
        let server = SchedulerServer::start(store.clone(), &config, now_ms + 2 * DAY_MS).await;
        // The first round's collection retires the deleted namespace, and the
        // second round's collection leaves the boundary and the two fences.
        assert!(server.scheduler.run_round().await.complete);
        assert!(server.scheduler.run_round().await.complete);
        let prefix = loonfs_objectstore::keys::namespace_prefix(&retired);
        let kept = vec![
            loonfs_objectstore::keys::boundary(&retired),
            loonfs_objectstore::keys::wal_object(&retired, &loonfs_types::WalNo(1)),
            loonfs_objectstore::keys::wal_object(&retired, &loonfs_types::WalNo(3)),
        ];
        assert_eq!(keys_under(base.as_ref(), &prefix).await, kept);

        store.reset();
        assert!(server.scheduler.run_round().await.complete);
        let operations = store.take();
        let namespace_requests: Vec<_> = operations
            .iter()
            .filter(|operation| operation.key().starts_with(&prefix))
            .collect();
        let lists = namespace_requests
            .iter()
            .filter(|operation| matches!(operation, RecordedOperation::List { .. }))
            .count();
        assert_eq!(
            (namespace_requests.len(), lists),
            (requests, lists_per_round),
            "requests and lists for the retired namespace, grep {grep:?}, operations \
             {operations:?}: {namespace_requests:?}"
        );
        assert!(
            !operations.iter().any(|operation| matches!(
                operation,
                RecordedOperation::Put { .. }
                    | RecordedOperation::PutStreamed { .. }
                    | RecordedOperation::Assemble { .. }
                    | RecordedOperation::Delete { .. }
            )),
            "{operations:?}"
        );
        for call in ["metadata", "grep_index", "retention", "gc", "pool_gc"] {
            assert_eq!(
                server.counter("loonfs.maintenance.call_failures", &[("call", call)]),
                0,
                "a retired namespace is not a `{call}` failure"
            );
        }
        assert_eq!(keys_under(base.as_ref(), &prefix).await, kept);
    }
}

/// Requests that a round with operations costs for a namespace with an open,
/// idle session, whose own fold left nothing due. The due report reads the
/// namespace's newest manifest and tail from the store, as it does for a
/// namespace without a session, and nothing is due, so the round sends no
/// operation, and the collections cost what they cost for any idle
/// namespace that has a pool of its own.
const OPEN_IDLE_ROUND_REQUESTS: usize = 24;

#[tokio::test(start_paused = true)]
async fn a_round_over_an_open_idle_session_costs_the_due_report_and_the_collections() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
    ));
    let (writer, now_ms) = seed_writer(&(store.clone() as SharedObjectStore)).await;
    let namespace_id = namespace_id("open-idle");
    writer
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    writer.shutdown().await.expect("stop the writer");
    let server =
        SchedulerServer::start(store.clone(), &scheduler_config(None), now_ms + 2 * DAY_MS).await;
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open the session");
    held.put_file("/note.txt", b"note", &test_actor())
        .await
        .expect("claim and commit");
    held.fold_wal().await.expect("the session folds its tail");
    // The first round collects what the seed and the claim left behind, so
    // the round below finds nothing to collect and nothing inside its grace.
    assert!(server.scheduler.run_round().await.complete);
    assert!(server.scheduler.run_round().await.complete);
    let epoch = || async {
        loonfs_core::test_support::namespace_store(&*store, &namespace_id)
            .load_read_state()
            .await
            .expect("the head")
            .writer_epoch
    };
    let epoch_before = epoch().await;
    let pool_id = loonfs_core::test_support::load_pool_id(store.as_ref(), &namespace_id).await;
    let prefixes = [
        loonfs_objectstore::keys::namespace_prefix(&namespace_id),
        loonfs_objectstore::keys::pool_prefix(&pool_id),
    ];

    store.reset();
    assert!(server.scheduler.run_round().await.complete);
    let operations = store.take();
    let requests: Vec<_> = operations
        .iter()
        .filter(|operation| {
            prefixes
                .iter()
                .any(|prefix| operation.key().starts_with(prefix.as_str()))
        })
        .collect();
    assert_eq!(requests.len(), OPEN_IDLE_ROUND_REQUESTS, "{requests:#?}");
    assert!(
        requests.iter().all(|operation| matches!(
            operation,
            RecordedOperation::Get { .. }
                | RecordedOperation::GetWithMetadata { .. }
                | RecordedOperation::Head { .. }
                | RecordedOperation::List { .. }
        )),
        "an idle round writes nothing: {requests:#?}"
    );
    assert_eq!(epoch().await, epoch_before, "the round claims nothing");
    drop(held);
}

#[tokio::test]
async fn a_stray_child_of_the_namespace_prefix_is_not_a_failed_call() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
    ));
    for stray in ["namespaces/Not-An-Id/hint.json", "namespaces/stray/orphan"] {
        store
            .put_if_absent(stray, bytes::Bytes::from_static(b"stray"))
            .await
            .expect("write a stray key");
    }
    let server = SchedulerServer::start(
        store.clone(),
        &scheduler_config(Some(GrepWorkerConfig::default())),
        0,
    )
    .await;
    store.reset();

    let report = server.scheduler.run_round().await;
    assert_eq!(
        report.namespaces, 1,
        "a child whose name is not a namespace id is skipped"
    );
    assert!(report.complete);
    let operations = store.take();
    assert!(!operations
        .iter()
        .any(|operation| operation.key().starts_with("namespaces/Not-An-Id/")));
    let stray: Vec<_> = operations
        .iter()
        .filter(|operation| operation.key().starts_with("namespaces/stray/"))
        .collect();
    // The due report finds no namespace, so the round sends no operation. The
    // due report and the collection each look for the newest manifest: a
    // read of the manifest boundary, a listing of the manifests, and a second
    // read of the boundary.
    assert_eq!(stray.len(), 6, "{stray:?}");
    for call in ["metadata", "grep_index", "retention", "gc"] {
        assert_eq!(
            server.counter("loonfs.maintenance.call_failures", &[("call", call)]),
            0,
            "a namespace id with no namespace behind it is not a `{call}` failure"
        );
    }
}

mod indexing;
mod retention;
mod sessions;

mod concurrency;
