//! The retention advance that sweeps make under each namespace's
//! retention window.

use super::{
    fold_age_ms, local_store, scheduler_config, seed_writer, SchedulerServer, TestConfig, DAY_MS,
};
use crate::scheduler::lock;
use crate::scheduler::retries::MaintenanceCall;
use crate::state::HeldSession;
use crate::WriterSessions as _;
use loonfs::{
    CommitSeq, CreateNamespaceOptions, NamespaceDiagnostics, NamespaceId, RetentionWindow,
    SharedObjectStore,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore as _;
use loonfs_test_support::clock::{bounded, ManualClock};
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, MetadataMapStore, OperationSelector,
    RecordedOperation, RecordingStore,
};
use loonfs_test_support::test_actor;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// When the server's clock starts, so every commit a test makes through the
/// server's runtime is stamped at a known time.
pub(super) const START_MS: u64 = 100 * DAY_MS;

/// The 30-day window from the design note.
pub(super) const WINDOW_MS: u64 = 30 * DAY_MS;

/// A namespace's own window, shorter than the server's.
const NAMESPACE_WINDOW_MS: u64 = 15 * DAY_MS;

/// Returns the retention window of `window_ms` milliseconds.
fn window(window_ms: u64) -> RetentionWindow {
    RetentionWindow::new(window_ms).expect("a window at least the grace window")
}

/// A config with every default, and `window_ms` as its retention window.
pub(super) fn retention_config(window_ms: Option<u64>) -> TestConfig {
    let mut config = scheduler_config(None);
    config.runtime.default_retention_window_ms = window_ms.map(window);
    config
}

impl SchedulerServer {
    pub(super) async fn diagnostics(&self, namespace_id: &NamespaceId) -> NamespaceDiagnostics {
        self.maintenance
            .maintenance()
            .diagnostics(namespace_id)
            .await
            .expect("namespace diagnostics")
    }

    fn retention_failures(&self) -> u64 {
        self.call_failures(MaintenanceCall::Retention)
    }

    /// Creates a namespace with `window_ms` as its own retention window.
    async fn create_with_window(&self, namespace_id: &NamespaceId, window_ms: Option<u64>) {
        self.runtime
            .create_namespace_with_options(
                namespace_id,
                &test_actor(),
                &CreateNamespaceOptions {
                    retention_window_ms: window_ms.map(window),
                    ..CreateNamespaceOptions::default()
                },
            )
            .await
            .expect("create the namespace");
    }

    async fn retention_floor(&self, namespace_id: &NamespaceId) -> CommitSeq {
        self.diagnostics(namespace_id).await.retention_floor_seq
    }

    /// Writes one file on the server's clock, and returns its commit's
    /// sequence.
    pub(super) async fn commit(&self, namespace_id: &NamespaceId, path: &str) -> CommitSeq {
        self.runtime
            .open_namespace(namespace_id)
            .expect("open the namespace")
            .put_file(path, b"history", &test_actor())
            .await
            .expect("write a file")
            .committed_seq
    }
}

/// Namespaces whose history spans the retention window, beside a deleted
/// namespace that the sweep also lists.
struct History {
    /// A namespace with two commits older than the window and one inside it.
    aged: NamespaceId,
    /// The newest commit of `aged` that is older than the window.
    aged_cutoff_seq: CommitSeq,
    /// A namespace whose every commit is inside the window.
    recent: NamespaceId,
}

/// Commits and folds the history on the server's clock, which then reads
/// 40 days after `START_MS`. With a 30-day window, the cutoff is 10 days
/// after `START_MS`.
async fn seed_history(server: &SchedulerServer) -> History {
    let [aged, recent, deleted] = ["aged", "recent", "deleted"].map(namespace_id);
    for namespace_id in [&aged, &deleted] {
        server
            .runtime
            .create_namespace(namespace_id, &test_actor())
            .await
            .expect("create the namespace");
    }
    server.commit(&aged, "/oldest.txt").await;
    let aged_cutoff_seq = server.commit(&aged, "/old.txt").await;
    server
        .runtime
        .open_namespace(&deleted)
        .expect("open the namespace")
        .delete()
        .await
        .expect("delete the namespace");
    server.clock.advance_ms(20 * DAY_MS);
    server.commit(&aged, "/new.txt").await;
    server
        .runtime
        .create_namespace(&recent, &test_actor())
        .await
        .expect("create the namespace");
    server.commit(&recent, "/recent.txt").await;
    for namespace_id in [&aged, &recent] {
        server
            .maintenance
            .open_namespace(namespace_id)
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the history");
    }
    server.clock.advance_ms(20 * DAY_MS);
    History {
        aged,
        aged_cutoff_seq,
        recent,
    }
}

#[tokio::test]
async fn a_sweep_advances_each_floor_to_the_last_commit_before_the_window() {
    for window_ms in [None, Some(WINDOW_MS)] {
        let directory = tempdir().expect("tempdir");
        let server = SchedulerServer::start(
            local_store(directory.path()),
            &retention_config(window_ms),
            START_MS,
        )
        .await;
        let history = seed_history(&server).await;
        let aged = server.diagnostics(&history.aged).await;
        let recent = server.diagnostics(&history.recent).await;
        assert!(aged.retention_floor_seq < history.aged_cutoff_seq);
        assert!(history.aged_cutoff_seq < aged.head_seq);

        assert!(server.scheduler.run_sweep().await.complete);
        let expected_floor = match window_ms {
            Some(_) => history.aged_cutoff_seq,
            None => aged.retention_floor_seq,
        };
        assert_eq!(
            server.diagnostics(&history.aged).await.retention_floor_seq,
            expected_floor,
            "window {window_ms:?}: the floor moves to the newest commit older than the window, \
             and only with a window"
        );
        let after = server.diagnostics(&history.recent).await;
        assert_eq!(
            (after.retention_floor_seq, after.current_manifest_no),
            (recent.retention_floor_seq, recent.current_manifest_no),
            "window {window_ms:?}: a namespace with no commit older than the window keeps its \
             floor and publishes nothing"
        );
        assert_eq!(
            server.retention_failures(),
            0,
            "window {window_ms:?}: a deleted namespace is skipped, not failed"
        );
    }
}

/// Commits to each namespace at `START_MS` and 20 days later, folds the
/// commits, and returns each namespace's two sequences. The server's clock
/// then reads 40 days after `START_MS`, so a 30-day window passes the first
/// commit, and a 15-day window passes both.
async fn seed_two_commits(
    server: &SchedulerServer,
    namespaces: &[&NamespaceId],
) -> Vec<[CommitSeq; 2]> {
    let mut first = Vec::new();
    for namespace_id in namespaces {
        first.push(server.commit(namespace_id, "/old.txt").await);
    }
    server.clock.advance_ms(20 * DAY_MS);
    let mut seqs = Vec::new();
    for (namespace_id, first) in namespaces.iter().zip(first) {
        let second = server.commit(namespace_id, "/new.txt").await;
        server
            .maintenance
            .open_namespace(namespace_id)
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the history");
        seqs.push([first, second]);
    }
    server.clock.advance_ms(20 * DAY_MS);
    seqs
}

#[tokio::test]
async fn a_sweep_advances_a_namespace_by_its_own_window_and_a_sibling_by_the_servers_default() {
    for server_window_ms in [None, Some(WINDOW_MS)] {
        let directory = tempdir().expect("tempdir");
        let server = SchedulerServer::start(
            local_store(directory.path()),
            &retention_config(server_window_ms),
            START_MS,
        )
        .await;
        let [windowed, sibling] = ["windowed", "sibling"].map(namespace_id);
        server
            .create_with_window(&windowed, Some(NAMESPACE_WINDOW_MS))
            .await;
        server.create_with_window(&sibling, None).await;
        let seqs = seed_two_commits(&server, &[&windowed, &sibling]).await;

        assert!(server.scheduler.run_sweep().await.complete);
        assert_eq!(
            server.retention_floor(&windowed).await,
            seqs[0][1],
            "server window {server_window_ms:?}: the namespace's own window applies, with or \
             without the server's"
        );
        let sibling_floor = match server_window_ms {
            Some(_) => seqs[1][0],
            None => CommitSeq(0),
        };
        assert_eq!(
            server.retention_floor(&sibling).await,
            sibling_floor,
            "server window {server_window_ms:?}: a namespace created without a window has the \
             server's, and keeps its floor when the server has none"
        );
    }
}

#[tokio::test]
async fn each_sweep_uses_the_window_that_the_namespace_has_when_the_sweep_runs() {
    let directory = tempdir().expect("tempdir");
    let server = SchedulerServer::start(
        local_store(directory.path()),
        &retention_config(Some(WINDOW_MS)),
        START_MS,
    )
    .await;
    let namespace_id = namespace_id("changing");
    server.create_with_window(&namespace_id, None).await;
    let [_, second] = seed_two_commits(&server, &[&namespace_id]).await[0];

    // A 50-day window passes neither commit, a cleared window keeps the
    // floor although the server's 30-day default would pass the first, and a
    // 15-day window passes both.
    for (window_ms, expected_floor) in [
        (Some(50 * DAY_MS), CommitSeq(0)),
        (None, CommitSeq(0)),
        (Some(NAMESPACE_WINDOW_MS), second),
    ] {
        server
            .maintenance
            .open_namespace(&namespace_id)
            .expect("open namespace")
            .set_retention_window(window_ms.map(window))
            .await
            .expect("set the namespace's window");
        assert!(server.scheduler.run_sweep().await.complete);
        assert_eq!(
            server.retention_floor(&namespace_id).await,
            expected_floor,
            "namespace window {window_ms:?}"
        );
    }
}

#[tokio::test]
async fn session_steps_never_advance_the_floor_and_the_next_sweep_does() {
    let directory = tempdir().expect("tempdir");
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(local_store(directory.path()), &config, START_MS).await;
    let namespace_id = namespace_id("held");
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
    let seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    let floor = server.diagnostics(&namespace_id).await.retention_floor_seq;

    server.run_steps_after(fold_age_ms(&config)).await;
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        0,
        "a metadata step folded the tail"
    );
    server.run_steps_after(2 * WINDOW_MS).await;
    for _ in 0..3 {
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
    }
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        floor,
        "no session step advances the floor"
    );

    assert!(server.scheduler.run_sweep().await.complete);
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the sweep advances it"
    );
    drop(held);
}

/// Checks that a sweep that finds a namespace's session steps running
/// leaves its retention advance to those steps, which make it after they
/// finish, and still collects the namespace itself, deleting the folded WAL
/// object and the replaced manifests that are past the grace window.
///
/// The collection compares the server's clock with the provider's
/// timestamps, so the server's clock starts at the real time, and an object
/// written after the clock jumps ahead gets the clock's lead added to its
/// timestamp. Each object's age is then the age on the server's clock, and
/// the segments that the running fold writes are young.
#[tokio::test]
async fn a_sweep_that_finds_session_steps_running_leaves_its_advance_to_those_steps() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("busy");
    let lead_from_ms = Arc::new(AtomicU64::new(u64::MAX));
    let lead_ms = Arc::new(AtomicU64::new(0));
    let timestamps = MetadataMapStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
        {
            let (lead_from_ms, lead_ms) = (Arc::clone(&lead_from_ms), Arc::clone(&lead_ms));
            move |mut metadata| {
                metadata.last_modified_at_ms = metadata.last_modified_at_ms.map(|at_ms| {
                    if at_ms >= lead_from_ms.load(Ordering::Relaxed) {
                        at_ms + lead_ms.load(Ordering::Relaxed)
                    } else {
                        at_ms
                    }
                });
                metadata
            }
        },
    );
    let store = Arc::new(BlockingStore::new(
        timestamps,
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
        OperationSelector::Any,
    ));
    let config = retention_config(Some(WINDOW_MS));
    let (seed, now_ms) = seed_writer(&(store.clone() as SharedObjectStore)).await;
    let server = SchedulerServer::start(store.clone(), &config, now_ms).await;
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
    let seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    let floor = server.diagnostics(&namespace_id).await.retention_floor_seq;
    server.run_steps_after(fold_age_ms(&config)).await;
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    // A file's timestamp comes from the kernel's coarse clock, which can lag
    // the runtime's clock by a tick, so the lead starts just after the
    // newest object written so far, and the test waits until the runtime's
    // clock is well past it before it writes again.
    let mut newest_ms = 0;
    for key in super::keys_under(&*store, "").await {
        let metadata = store
            .head(&key)
            .await
            .expect("head")
            .expect("a listed object");
        newest_ms = newest_ms.max(metadata.last_modified_at_ms.expect("a timestamp"));
    }
    lead_from_ms.store(newest_ms + 1, Ordering::Relaxed);
    bounded(Duration::from_secs(10), async {
        while seed.now_ms() < newest_ms + 100 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the runtime's clock passes the newest timestamp");
    lead_ms.store(2 * WINDOW_MS + fold_age_ms(&config) + 1, Ordering::Relaxed);
    server.clock.advance_ms(2 * WINDOW_MS);
    held.put_file("/new.txt", b"recent", &test_actor())
        .await
        .expect("write a file");
    server.clock.advance_ms(fold_age_ms(&config) + 1);

    // The metadata step's fold of the new commit parks on its first
    // request, so the session steps have the namespace for the whole sweep.
    store.block_next();
    let steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    store.wait_until_blocked().await;
    let sweep_counts = || {
        (
            server.counter("loonfs.maintenance.sweeps", &[("result", "ok")]),
            server.retention_failures(),
        )
    };
    let wal_prefix = loonfs_objectstore::keys::wal_prefix(&namespace_id);
    let manifest_prefix = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let wal_before = super::keys_under(&*store, &wal_prefix).await;
    let manifests_before = super::keys_under(&*store, &manifest_prefix).await;
    let report = server.scheduler.run_sweep().await;
    assert_eq!(
        report.namespaces, 1,
        "the sweep lists the namespace that the session steps have"
    );
    assert!(
        report.complete,
        "the sweep collects the namespace whose steps are running"
    );
    let wal_after = super::keys_under(&*store, &wal_prefix).await;
    let manifests_after = super::keys_under(&*store, &manifest_prefix).await;
    assert!(
        wal_after.len() < wal_before.len() && manifests_after.len() < manifests_before.len(),
        "the collection deletes the folded WAL object and the replaced manifests that are past \
         the grace window: {wal_before:?} to {wal_after:?}, {manifests_before:?} to \
         {manifests_after:?}"
    );
    assert_eq!(sweep_counts(), (1, 0));
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        floor,
        "the sweep doesn't wait for the session steps"
    );

    store.release();
    steps.await.expect("finish the session steps");
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the session steps make the advance that the sweep left to them"
    );
    assert_eq!(sweep_counts(), (1, 0), "the sweep's counts don't change");
    drop(held);
}

/// Checks that a sweep doesn't claim a namespace back after another runtime
/// claimed it, and still collects the namespace. When the held session
/// already shows the fence, also while the session steps' close of it runs,
/// the sweep makes no writer call on the namespace. When the session finds
/// the fence during the sweep's advance, the sweep records that one failure.
/// Either way it opens no session and puts no manifest or WAL object. After
/// the session steps close the fenced session, the next sweep treats the
/// namespace as one without a session, so it claims the namespace and
/// advances its floor.
#[tokio::test]
async fn a_sweep_leaves_a_namespace_alone_after_another_runtime_claims_it() {
    for (fence_found, close_started) in [(false, false), (true, false), (true, true)] {
        let directory = tempdir().expect("tempdir");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("local store"),
            KeyPredicate::any(),
        ));
        let config = retention_config(Some(WINDOW_MS));
        let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
        let namespace_id = namespace_id("claimed-elsewhere");
        server
            .runtime
            .create_namespace(&namespace_id, &test_actor())
            .await
            .expect("create the namespace");
        let namespaces = &server.scheduler.inner.namespaces;
        let held = namespaces.open(&namespace_id).await.expect("hold");
        let seq = held
            .put_file("/old.txt", b"history", &test_actor())
            .await
            .expect("write a file")
            .committed_seq;
        held.fold_wal().await.expect("fold the history");
        let floor = server.retention_floor(&namespace_id).await;
        assert_ne!(seq, floor);
        server.clock.advance_ms(2 * WINDOW_MS);

        // Another runtime commits once, which claims the namespace.
        let other_clock = Arc::new(ManualClock::new(START_MS + 2 * WINDOW_MS));
        let other = loonfs::LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
            .writer_id(writer_id("other"))
            .wall_clock(other_clock.clone())
            .monotonic_timer(other_clock)
            .build()
            .await
            .expect("other runtime");
        other
            .open_namespace(&namespace_id)
            .expect("open")
            .put_file("/theirs.txt", b"theirs", &test_actor())
            .await
            .expect("the other runtime claims and commits");
        other.shutdown().await.expect("shutdown other");
        if fence_found {
            let error = held
                .put_file("/refused.txt", b"refused", &test_actor())
                .await
                .expect_err("the held session finds the claim");
            assert_eq!(error.code(), loonfs::ErrorCode::WriterFenced, "{error:?}");
        }

        store.reset();
        let complete = if close_started {
            // The session steps' close of the fenced session starts, and its
            // task hasn't run yet when the sweep reaches the namespace.
            let expected_seq = held.last_published_seq();
            drop(held);
            let mut close =
                Box::pin(namespaces.close_if_idle(&namespace_id, expected_seq, 0, |_| true));
            assert!(
                futures::poll!(close.as_mut()).is_pending(),
                "the close starts"
            );
            let collected = server
                .scheduler
                .sweep_namespace(&server.scheduler.inner.maintenance, namespace_id.clone())
                .await;
            assert_no_open_session(namespaces, &namespace_id);
            close
                .await
                .expect("the close")
                .expect("the steps close the fenced session");
            collected.is_some()
        } else {
            let report = server.scheduler.run_sweep().await;
            assert_no_open_session(namespaces, &namespace_id);
            drop(held);
            server
                .run_steps_after(config.scheduler.maintenance_interval_ms.get())
                .await;
            report.complete
        };
        assert!(complete, "the sweep collects the namespace");
        let manifest_or_wal_puts: Vec<_> = store
            .take()
            .into_iter()
            .filter(|operation| {
                (operation.key().contains("/manifests/") || operation.key().contains("/wal/"))
                    && matches!(operation, RecordedOperation::Put { .. })
            })
            .collect();
        assert!(manifest_or_wal_puts.is_empty(), "{manifest_or_wal_puts:?}");
        let failures = MaintenanceCall::ALL.map(|call| server.call_failures(call));
        if fence_found {
            assert_eq!(failures, [0; 6], "the sweep makes no writer call");
        } else {
            assert_eq!(
                server.retention_failures(),
                1,
                "the advance meets the fence"
            );
            assert_eq!(failures.iter().sum::<u64>(), 1, "and nothing else fails");
        }
        assert_eq!(server.retention_floor(&namespace_id).await, floor);
        assert!(super::held_ids(namespaces).is_empty(), "the steps close it");
        assert!(
            server
                .sweep_after(config.scheduler.sweep_interval_ms.get())
                .await
                .complete
        );
        assert_eq!(
            server.retention_floor(&namespace_id).await,
            seq,
            "the next sweep claims the namespace and advances its floor"
        );
    }
}

/// Checks that the table holds no open session of `namespace_id`, only the
/// fenced one or none, so no open replaced the fenced session.
fn assert_no_open_session(
    namespaces: &crate::Namespaces<crate::scheduler::SchedulerState>,
    namespace_id: &NamespaceId,
) {
    let open = namespaces
        .entry(namespace_id)
        .is_some_and(|entry| matches!(lock(&entry).session(), HeldSession::Open(_)));
    assert!(!open, "the sweep opens no session");
}

/// Commits `/old.txt` through a held session of `namespace_id` and returns
/// the commit's seq and the session's handle, after the session steps fold
/// the commit and the clock passes the window.
async fn hold_an_expired_folded_commit(
    server: &SchedulerServer,
    config: &TestConfig,
    namespace_id: &NamespaceId,
) -> (CommitSeq, loonfs::Namespace<loonfs::Writable>) {
    server
        .runtime
        .create_namespace(namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(namespace_id)
        .await
        .expect("hold the session");
    let seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    server.run_steps_after(fold_age_ms(config)).await;
    assert_eq!(server.wal_tail_objects(namespace_id).await, 0);
    server.clock.advance_ms(2 * WINDOW_MS);
    (seq, held)
}

/// Checks that a sweep that reaches a namespace while the session steps
/// fold the namespace's expired commit leaves the advance to those steps,
/// which make it after their fold publishes, so the floor reaches the
/// commit that the fold makes visible to the advance.
#[tokio::test]
async fn an_advance_left_to_steps_that_fold_an_expired_commit_reaches_that_commit() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("expired-in-the-tail");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
        OperationSelector::Any,
    ));
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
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
    let seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    drop(held);
    let floor = server.retention_floor(&namespace_id).await;
    assert_ne!(seq, floor);
    // The commit is past the window and its tail past the fold age, but no
    // fold has published it yet.
    server.clock.advance_ms(2 * WINDOW_MS);

    // The metadata step's fold parks on its first request.
    store.block_next();
    let steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    bounded(Duration::from_secs(60), store.wait_until_blocked())
        .await
        .expect("the steps' fold parks");
    let sweep = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_sweep().await }
    });
    let returned = bounded(Duration::from_secs(5), async {
        while !sweep.is_finished() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    store.release();
    steps.await.expect("finish the session steps");
    let report = sweep.await.expect("finish the sweep");
    assert_eq!(
        server.retention_floor(&namespace_id).await,
        seq,
        "the steps advance the floor after their fold publishes the commit"
    );
    assert!(returned, "the sweep doesn't wait for the running steps");
    assert!(
        report.complete,
        "the sweep collects the namespace whose steps are running"
    );
    assert_eq!(server.retention_failures(), 0);
}

/// Checks that a sweep that reaches a namespace whose steps wait for the
/// only slot starts no retention work for that namespace, that its
/// collections wait for the slot too, and that the steps make the advance
/// once the slot is free.
#[tokio::test]
async fn a_busy_namespace_gets_no_retention_work_until_its_steps_have_a_slot() {
    let directory = tempdir().expect("tempdir");
    let [parked, waiting] = ["a-parked", "b-waiting"].map(namespace_id);
    let parked_prefix = loonfs_objectstore::keys::namespace_prefix(&parked);
    let store = Arc::new(BlockingStore::new(
        RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("local store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::prefix(parked_prefix.clone()),
        OperationSelector::Any,
    ));
    let mut config = retention_config(Some(WINDOW_MS));
    config.scheduler.max_concurrent_maintenance = std::num::NonZeroUsize::MIN;
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let (_, held) = hold_an_expired_folded_commit(&server, &config, &parked).await;
    held.put_file("/new.txt", b"recent", &test_actor())
        .await
        .expect("write a file");
    drop(held);
    server.clock.advance_ms(fold_age_ms(&config) + 1);
    // The steps of the parked namespace take the only slot, and the
    // metadata step's fold of the new commit parks on its first request.
    store.block_next();
    let parked_steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    bounded(Duration::from_secs(60), store.wait_until_blocked())
        .await
        .expect("the parked namespace's fold parks");

    // The waiting namespace's steps claim it and wait for the slot.
    server
        .runtime
        .create_namespace(&waiting, &test_actor())
        .await
        .expect("create the namespace");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&waiting)
        .await
        .expect("hold the session");
    let seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    held.fold_wal().await.expect("fold the history");
    drop(held);
    let floor = server.retention_floor(&waiting).await;
    assert_ne!(seq, floor);
    server.clock.advance_ms(2 * WINDOW_MS);
    let waiting_steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    bounded(Duration::from_secs(60), async {
        while !lock(&server.scheduler.inner.claims).contains_key(&waiting) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the waiting namespace's steps claim it");

    // The recording store is inside the gate, so the parked fold's request
    // isn't recorded until the gate opens.
    store.inner().reset();
    let sweep = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_sweep().await }
    });
    // The sweep marks the parked namespace's advance as left to its steps
    // after its listing returns and before its collection asks for a slot.
    bounded(Duration::from_secs(60), async {
        while lock(&server.scheduler.inner.claims).get(&parked)
            != Some(&crate::scheduler::calls::Claim::RetentionAdvanceLeft)
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the sweep reaches the parked namespace");
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
    let before_release = store.inner().take();
    assert!(
        before_release
            .iter()
            .any(|operation| operation.key() == "namespaces/"),
        "the sweep listed the namespaces: {before_release:?}"
    );
    assert!(
        !before_release
            .iter()
            .any(|operation| operation.key().starts_with(parked_prefix.as_str())),
        "the sweep's collection of the parked namespace waits for the slot: {before_release:?}"
    );
    assert_eq!(
        server.retention_floor(&waiting).await,
        floor,
        "the sweep makes no advance while the steps wait for the slot"
    );

    store.release();
    parked_steps.await.expect("finish the parked steps");
    waiting_steps.await.expect("finish the waiting steps");
    let report = bounded(Duration::from_secs(60), sweep)
        .await
        .expect("the sweep finishes once the slot is free")
        .expect("join the sweep");
    assert!(report.complete);
    let wal_prefix = loonfs_objectstore::keys::wal_prefix(&parked);
    assert!(
        store.inner().take().iter().any(|operation| {
            matches!(operation, RecordedOperation::List { .. })
                && operation.key().starts_with(wal_prefix.as_str())
        }),
        "the sweep collects the parked namespace once the slot is free"
    );
    assert_eq!(
        server.retention_floor(&waiting).await,
        seq,
        "the waiting namespace's steps make the advance once they have the slot"
    );
}

/// Checks that steps that end a session another runtime fenced skip the
/// advance that a sweep left to them, even when the session's close removed
/// the entry first, so the worker doesn't claim the namespace back. The next
/// sweep treats the namespace as one without a session.
#[tokio::test]
async fn steps_that_end_a_fenced_session_skip_the_advance_that_a_sweep_left() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
    ));
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let namespace_id = namespace_id("fenced-during-steps");
    let (seq, held) = hold_an_expired_folded_commit(&server, &config, &namespace_id).await;
    let floor = server.retention_floor(&namespace_id).await;
    assert_ne!(seq, floor);
    let other_clock = Arc::new(ManualClock::new(START_MS + 2 * WINDOW_MS));
    let other = loonfs::LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("other"))
        .wall_clock(other_clock.clone())
        .monotonic_timer(other_clock)
        .build()
        .await
        .expect("other runtime");
    other
        .open_namespace(&namespace_id)
        .expect("open")
        .put_file("/theirs.txt", b"theirs", &test_actor())
        .await
        .expect("the other runtime claims and commits");
    other.shutdown().await.expect("shutdown other");
    let error = held
        .put_file("/refused.txt", b"refused", &test_actor())
        .await
        .expect_err("the held session finds the claim");
    assert_eq!(error.code(), loonfs::ErrorCode::WriterFenced, "{error:?}");
    drop(held);

    // One poll takes the claim and starts the steps' close of the fenced
    // session, whose task removes the entry while the sweep runs.
    let mut steps = Box::pin(server.scheduler.run_due_steps());
    assert!(futures::poll!(steps.as_mut()).is_pending());
    assert!(lock(&server.scheduler.inner.claims).contains_key(&namespace_id));
    store.reset();
    let report = bounded(Duration::from_secs(60), server.scheduler.run_sweep())
        .await
        .expect("the sweep leaves the namespace's writer calls to the steps");
    assert!(report.complete, "the sweep still collects the namespace");
    bounded(Duration::from_secs(60), async {
        while !super::held_ids(&server.scheduler.inner.namespaces).is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the close removes the entry before the steps finish");
    bounded(Duration::from_secs(60), steps)
        .await
        .expect("finish the session steps");
    assert!(
        super::held_ids(&server.scheduler.inner.namespaces).is_empty(),
        "the steps open no session"
    );
    assert_eq!(
        manifest_and_wal_puts(&store.take(), &namespace_id),
        (0, 0),
        "nothing is put for the namespace"
    );
    assert_eq!(server.retention_floor(&namespace_id).await, floor);
    assert_eq!(server.retention_failures(), 0);

    assert!(
        server
            .sweep_after(config.scheduler.sweep_interval_ms.get())
            .await
            .complete
    );
    assert_eq!(
        server.retention_floor(&namespace_id).await,
        seq,
        "the next sweep claims the namespace and advances its floor"
    );
}

/// Checks that an advance that a sweep left to the session steps is made
/// although those steps close the session as idle: the steps make it in a
/// new session, as a sweep would for a namespace without a session.
#[tokio::test]
async fn an_advance_left_to_steps_that_close_the_session_as_idle_is_made() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("closing");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
        OperationSelector::Any,
    ));
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let (seq, held) = hold_an_expired_folded_commit(&server, &config, &namespace_id).await;
    let floor = server.retention_floor(&namespace_id).await;
    assert_ne!(seq, floor);
    // The caller lets go of the handle after one more commit, as a request
    // handler does, and the session's last open stays old enough for an
    // idle close.
    held.put_file("/new.txt", b"recent", &test_actor())
        .await
        .expect("write a file");
    drop(held);
    server.clock.advance_ms(fold_age_ms(&config) + 1);

    // The metadata step's fold parks on its first request, so the steps are
    // still running when the sweep reaches the namespace.
    store.block_next();
    let steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    bounded(Duration::from_secs(60), store.wait_until_blocked())
        .await
        .expect("the steps' fold parks");
    let report = bounded(Duration::from_secs(60), server.scheduler.run_sweep())
        .await
        .expect("the sweep doesn't wait for the steps");
    assert!(
        report.complete,
        "the sweep collects the namespace whose steps are running"
    );
    store.release();
    steps.await.expect("finish the session steps");
    assert_eq!(
        server.retention_floor(&namespace_id).await,
        seq,
        "the advance left to the steps is made"
    );
    assert_eq!(server.retention_failures(), 0);
}

#[tokio::test]
async fn a_failing_advance_fails_once_per_sweep_until_it_succeeds() {
    let directory = tempdir().expect("tempdir");
    // The advance sends a HEAD request for each segment before it publishes,
    // and no other call in a sweep that doesn't collect sends one.
    let store = Arc::new(FailStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Head,
        InjectedError::PermissionDenied("expired credentials".to_owned()),
    ));
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let namespace_id = namespace_id("failing");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let seq = server.commit(&namespace_id, "/old.txt").await;
    server
        .maintenance
        .open_namespace(&namespace_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the history");
    let floor = server.diagnostics(&namespace_id).await.retention_floor_seq;
    server.clock.advance_ms(2 * WINDOW_MS);
    store.fail_all();

    for sweeps in 1..=3 {
        server
            .sweep_after(config.scheduler.sweep_interval_ms.get())
            .await;
        assert_eq!(
            server.retention_failures(),
            sweeps,
            "each sweep makes the advance once, so it records and logs one failure"
        );
        assert_eq!(
            server.diagnostics(&namespace_id).await.retention_floor_seq,
            floor
        );
    }
    assert_eq!(
        server.call_failures(MaintenanceCall::Metadata),
        0,
        "only the advance failed"
    );

    store.clear();
    server
        .sweep_after(config.scheduler.sweep_interval_ms.get())
        .await;
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the next sweep retries the advance"
    );
    assert_eq!(server.retention_failures(), 3);
}

#[tokio::test]
async fn an_idle_sweep_costs_the_same_requests_whichever_window_applies() {
    let mut sweeps = Vec::new();
    for (server_window_ms, namespace_window_ms) in [
        (None, None),
        (Some(WINDOW_MS), None),
        (None, Some(WINDOW_MS)),
    ] {
        let directory = tempdir().expect("tempdir");
        let base: SharedObjectStore = local_store(directory.path());
        let namespace_id = namespace_id("idle");
        let prefix = loonfs_objectstore::keys::namespace_prefix(&namespace_id);
        let (writer, now_ms) = seed_writer(&base).await;
        writer
            .create_namespace_with_options(
                &namespace_id,
                &test_actor(),
                &CreateNamespaceOptions {
                    retention_window_ms: namespace_window_ms.map(window),
                    ..CreateNamespaceOptions::default()
                },
            )
            .await
            .expect("create the namespace");
        writer
            .open_namespace(&namespace_id)
            .expect("open the namespace")
            .put_file("/old.txt", b"history", &test_actor())
            .await
            .expect("write a file");
        writer.drain().await.expect("drain");
        writer
            .open_namespace(&namespace_id)
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the history");
        writer.shutdown().await.expect("stop the writer");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("local store"),
            KeyPredicate::any(),
        ));
        let config = retention_config(server_window_ms);
        let server = SchedulerServer::start(store.clone(), &config, now_ms + 2 * WINDOW_MS).await;
        // The first sweep moves the floor to the head when a window applies,
        // which claims the namespace and publishes the floor in a manifest, and
        // it collects what the seed left behind. Each sweep collects the
        // manifests that the previous sweep replaced. The session that the
        // first sweep opened then closes once it's idle, so the measured
        // sweep finds the namespace without a session in every case.
        for _ in 0..3 {
            assert!(server.scheduler.run_sweep().await.complete);
        }
        server.run_steps_after(1).await;
        server
            .run_steps_after(config.scheduler.idle_session_close_after_ms.get())
            .await;
        server.wait_for_open_sessions(0).await;
        let windows = format!("server {server_window_ms:?}, namespace {namespace_window_ms:?}");

        store.reset();
        assert!(server.scheduler.run_sweep().await.complete);
        let sweep: Vec<_> = store
            .take()
            .into_iter()
            .filter(|operation| operation.key().starts_with(&prefix))
            .collect();
        assert!(
            sweep.iter().all(|operation| matches!(
                operation,
                RecordedOperation::Get { .. }
                    | RecordedOperation::GetWithMetadata { .. }
                    | RecordedOperation::Head { .. }
                    | RecordedOperation::List { .. }
            )),
            "{windows}: an idle sweep writes nothing: {sweep:?}"
        );

        sweeps.push(sweep.len());
    }
    assert!(
        sweeps.windows(2).all(|pair| pair[0] == pair[1]),
        "an idle sweep costs the same, whichever window applies: {sweeps:?}"
    );
}

/// The writes of one namespace in `operations`: the manifests and the WAL
/// objects that they put.
fn manifest_and_wal_puts(
    operations: &[RecordedOperation],
    namespace_id: &NamespaceId,
) -> (usize, usize) {
    let puts = |prefix: String| {
        operations
            .iter()
            .filter(|operation| {
                matches!(
                    operation,
                    RecordedOperation::Put { .. } | RecordedOperation::PutStreamed { .. }
                ) && operation.key().starts_with(&prefix)
            })
            .count()
    };
    (
        puts(loonfs_objectstore::keys::metadata_manifest_prefix(
            namespace_id,
        )),
        puts(loonfs_objectstore::keys::wal_prefix(namespace_id)),
    )
}

/// The writer epoch of the namespace's current manifest.
async fn writer_epoch(
    store: &dyn loonfs_objectstore::ObjectStore,
    namespace_id: &NamespaceId,
) -> u64 {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest")
        .payload()
        .writer_epoch
        .0
}

/// Checks the three ways a sweep's advance runs. A namespace with a live
/// session gets the manifest that records its floor from that session with
/// no new writer epoch, a namespace with no session gets it from a session
/// that the sweep opens, which claims the namespace first, and neither gets
/// a WAL object for the floor. A namespace whose floor would not move gets
/// no write.
#[tokio::test]
async fn a_sweeps_advance_publishes_its_floor_as_the_namespaces_writer() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
    ));
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let [held_id, idle_id, recent_id] = ["held", "idle", "recent"].map(namespace_id);
    for namespace_id in [&held_id, &idle_id, &recent_id] {
        server
            .runtime
            .create_namespace(namespace_id, &test_actor())
            .await
            .expect("create the namespace");
    }
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&held_id)
        .await
        .expect("hold the session");
    let held_seq = held
        .put_file("/old.txt", b"history", &test_actor())
        .await
        .expect("write a file")
        .committed_seq;
    let idle_seq = server.commit(&idle_id, "/old.txt").await;
    for namespace_id in [&held_id, &idle_id] {
        server
            .maintenance
            .open_namespace(namespace_id)
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the history");
    }
    server.clock.advance_ms(2 * WINDOW_MS);
    server.commit(&recent_id, "/recent.txt").await;
    server
        .maintenance
        .open_namespace(&recent_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the history");
    let epochs_before = [
        writer_epoch(store.as_ref(), &held_id).await,
        writer_epoch(store.as_ref(), &idle_id).await,
    ];
    let recent_floor = server.retention_floor(&recent_id).await;
    // Only the held namespace has a session.
    server.wait_for_open_sessions(1).await;

    store.reset();
    assert!(server.scheduler.run_sweep().await.complete);
    let operations = store.take();

    assert_eq!(server.retention_floor(&held_id).await, held_seq);
    assert_eq!(
        writer_epoch(store.as_ref(), &held_id).await,
        epochs_before[0],
        "the held session keeps its epoch"
    );
    assert_eq!(
        manifest_and_wal_puts(&operations, &held_id),
        (1, 0),
        "the advance's manifest, after an ordinary fold with nothing to fold"
    );

    assert_eq!(server.retention_floor(&idle_id).await, idle_seq);
    assert_eq!(
        writer_epoch(store.as_ref(), &idle_id).await,
        epochs_before[1] + 1,
        "the sweep claims the idle namespace to advance its floor as its writer"
    );
    assert_eq!(
        manifest_and_wal_puts(&operations, &idle_id),
        (3, 1),
        "the claim's fence and manifest, the ordinary fold of the fence, and the advance's manifest"
    );

    assert_eq!(server.retention_floor(&recent_id).await, recent_floor);
    assert_eq!(
        manifest_and_wal_puts(&operations, &recent_id),
        (0, 0),
        "a floor that would not move writes nothing"
    );
    // The sweep holds the session that it opened for the idle namespace,
    // as any writer session, until the session is idle.
    server.wait_for_open_sessions(2).await;
    drop(held);
}

/// A namespace whose history a server committed and folded, with no session
/// open for it.
struct FoldedHistory {
    directory: tempfile::TempDir,
    config: TestConfig,
    namespace_id: NamespaceId,
}

/// Builds a [`FoldedHistory`]: a server commits and folds an old file and
/// shuts down.
async fn folded_history(name: &str) -> FoldedHistory {
    let directory = tempdir().expect("tempdir");
    let config = retention_config(Some(WINDOW_MS));
    let namespace_id = namespace_id(name);
    let seeding = SchedulerServer::start(local_store(directory.path()), &config, START_MS).await;
    seeding
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    seeding.commit(&namespace_id, "/old.txt").await;
    seeding
        .maintenance
        .open_namespace(&namespace_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the history");
    seeding.runtime.shutdown().await.expect("shutdown");
    FoldedHistory {
        directory,
        config,
        namespace_id,
    }
}

impl FoldedHistory {
    /// Starts a server on the namespace's store, with no session for the
    /// namespace.
    async fn server(&self) -> SchedulerServer {
        SchedulerServer::start(
            local_store(self.directory.path()),
            &self.config,
            START_MS + 2 * WINDOW_MS,
        )
        .await
    }

    /// Returns the namespace's current manifest.
    async fn manifest(&self, server: &SchedulerServer) -> loonfs_core::control::LoadedManifest {
        loonfs_core::test_support::namespace_store(
            server.runtime.object_store(),
            &self.namespace_id,
        )
        .load_current_manifest()
        .await
        .expect("the current manifest")
    }
}

/// Checks that a snapshot of a session without a position doesn't fold a
/// tail of only fences: the snapshot is taken at the current manifest and
/// claims nothing.
#[tokio::test]
async fn a_snapshot_of_a_tail_of_only_fences_neither_folds_nor_claims() {
    let history = folded_history("snapshot-fences").await;
    let seeded = history.server().await;
    let folded = history.manifest(&seeded).await;
    seeded.runtime.shutdown().await.expect("shutdown");

    // A window change of another server claims the namespace and leaves its
    // fence, which no manifest folds, as the only object of the tail.
    let claiming = history.server().await;
    claiming
        .maintenance
        .open_namespace(&history.namespace_id)
        .expect("open namespace")
        .set_retention_window(Some(window(2 * WINDOW_MS)))
        .await
        .expect("the window change claims");
    claiming.runtime.shutdown().await.expect("shutdown");
    let fenced = history.server().await;
    let before = history.manifest(&fenced).await;
    assert_eq!(
        before.payload().folded_wal_no,
        folded.payload().folded_wal_no,
        "the window change folds nothing, so its claim's fence stays in the tail"
    );
    fenced
        .maintenance
        .open_namespace(&history.namespace_id)
        .expect("open namespace")
        .create_snapshot()
        .await
        .expect("a snapshot at the current manifest");
    assert_eq!(
        history.manifest(&fenced).await.manifest().manifest_no,
        before.manifest().manifest_no,
        "a tail of only fences is empty, so the snapshot neither folds nor claims"
    );
    fenced.runtime.shutdown().await.expect("shutdown");
}
