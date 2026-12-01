//! The retention advance that a round's operations make under each
//! namespace's retention window.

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
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{
    FailStore, InjectedError, KeyPredicate, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_test_support::test_actor;
use std::assert_matches;
use std::sync::Arc;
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
/// namespace that the round also lists.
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
async fn a_round_advances_each_floor_to_the_last_commit_before_the_window() {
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

        assert!(server.scheduler.run_round().await.complete);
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
async fn a_round_advances_a_namespace_by_its_own_window_and_a_sibling_by_the_servers_default() {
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

        assert!(server.scheduler.run_round().await.complete);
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
async fn each_round_uses_the_window_that_the_namespace_has_when_the_round_runs() {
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
        assert!(server.scheduler.run_round().await.complete);
        assert_eq!(
            server.retention_floor(&namespace_id).await,
            expected_floor,
            "namespace window {window_ms:?}"
        );
    }
}

#[tokio::test]
async fn session_steps_never_advance_the_floor_and_the_next_round_does() {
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

    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the round's operation advances it"
    );
    drop(held);
}

/// Checks that an operation whose session another writer fenced fails with
/// `writer_fenced`, as a request does, and that the host doesn't claim the
/// namespace back. Another runtime claims a namespace whose open session has
/// a folded commit older than the window. Whether or not the open session has
/// seen the claim, the round's operations are refused: the floor stays, the
/// writer epoch stays the other runtime's, the round records a failed call,
/// and the fenced session stays in the table.
#[tokio::test]
async fn a_fenced_operation_fails_and_the_host_claims_nothing() {
    for fence_found in [false, true] {
        let directory = tempdir().expect("tempdir");
        let store: SharedObjectStore = local_store(directory.path());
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
        assert_ne!(seq, server.retention_floor(&namespace_id).await);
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
        let other_epoch = writer_epoch(store.as_ref(), &namespace_id).await;
        if fence_found {
            let error = held
                .put_file("/refused.txt", b"refused", &test_actor())
                .await
                .expect_err("the held session finds the claim");
            assert_eq!(error.code(), loonfs::ErrorCode::WriterFenced, "{error:?}");
        }
        drop(held);

        let floor = server.retention_floor(&namespace_id).await;
        server.scheduler.run_round().await;
        assert_eq!(
            server.retention_floor(&namespace_id).await,
            floor,
            "fence found {fence_found}: the floor stays"
        );
        assert_eq!(
            writer_epoch(store.as_ref(), &namespace_id).await,
            other_epoch,
            "fence found {fence_found}: the host claims nothing"
        );
        let failures: u64 = MaintenanceCall::ALL
            .into_iter()
            .map(|call| server.call_failures(call))
            .sum();
        assert!(
            failures > 0,
            "fence found {fence_found}: the round records the refused operation"
        );
        let fenced = namespaces
            .entry(&namespace_id)
            .is_some_and(|entry| matches!(lock(&entry).session(), HeldSession::Fenced));
        assert!(
            fenced,
            "fence found {fence_found}: the fenced session stays in the table"
        );
    }
}

/// Checks that a round sends a namespace whose only commit older than the
/// window is still in the WAL tail its `metadata` operation and then its
/// advance, so the fold publishes the commit and the advance moves the floor
/// to it in one round. The due report shows the advance due at a time that
/// has passed, because the advance reads only folded commits.
#[tokio::test]
async fn a_round_folds_an_expired_commit_in_the_tail_and_advances_the_floor_to_it() {
    let directory = tempdir().expect("tempdir");
    let config = retention_config(Some(WINDOW_MS));
    let server = SchedulerServer::start(local_store(directory.path()), &config, START_MS).await;
    let namespace_id = namespace_id("expired-in-the-tail");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    let seq = server.commit(&namespace_id, "/old.txt").await;
    server.runtime.drain().await.expect("drain");
    let floor = server.retention_floor(&namespace_id).await;
    assert_ne!(seq, floor);
    server.clock.advance_ms(2 * WINDOW_MS);
    let due = server
        .maintenance
        .maintenance()
        .due_maintenance(&namespace_id)
        .await
        .expect("the due report");
    assert_eq!(due.fold, loonfs::FoldDue::Now);
    assert_matches!(
        due.retention_advance,
        loonfs::RetentionAdvanceDue::At { due_at_ms } if due_at_ms <= server.runtime.now_ms(),
        "the expired commit is in the tail, so the advance is due at a time that has passed"
    );

    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    assert_eq!(
        server.retention_floor(&namespace_id).await,
        seq,
        "the metadata operation folds the commit, and the advance moves the floor to it"
    );
    for call in MaintenanceCall::ALL {
        assert_eq!(server.call_failures(call), 0, "{call:?}");
    }
}

/// Checks that a round without operations moves no floor, opens no session
/// and puts no manifest or WAL object, though a namespace has a folded commit
/// older than the window and a tail past the fold age, and that it still
/// collects the namespace.
#[tokio::test]
async fn a_round_without_operations_moves_no_floor_and_opens_no_session() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::any(),
    ));
    let mut config = retention_config(Some(WINDOW_MS));
    config.scheduler.send_operations = false;
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    let namespace_id = namespace_id("left-alone");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create the namespace");
    server.commit(&namespace_id, "/old.txt").await;
    server
        .maintenance
        .open_namespace(&namespace_id)
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the history");
    server.commit(&namespace_id, "/tail.txt").await;
    server.runtime.drain().await.expect("drain");
    server.wait_for_open_sessions(0).await;
    let floor = server.retention_floor(&namespace_id).await;
    let epoch = writer_epoch(store.as_ref(), &namespace_id).await;
    server.clock.advance_ms(2 * WINDOW_MS);

    store.reset();
    let report = server.scheduler.run_round().await;
    assert!(
        report.complete,
        "the round collects the namespace and its pool"
    );
    assert_eq!(
        manifest_and_wal_puts(&store.take(), &namespace_id),
        (0, 0),
        "the round writes nothing to the namespace"
    );
    assert_eq!(server.retention_floor(&namespace_id).await, floor);
    assert!(server.wal_tail_objects(&namespace_id).await > 0);
    assert_eq!(writer_epoch(store.as_ref(), &namespace_id).await, epoch);
    assert!(super::held_ids(&server.scheduler.inner.namespaces).is_empty());
    server.wait_for_open_sessions(0).await;
}

#[tokio::test]
async fn a_failing_advance_fails_once_per_round_until_it_succeeds() {
    let directory = tempdir().expect("tempdir");
    // The advance sends a HEAD request for each segment before it publishes,
    // and no other call of a round sends one.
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

    for rounds in 1..=3 {
        server
            .round_after(config.scheduler.round_interval_ms.get())
            .await;
        assert_eq!(
            server.retention_failures(),
            rounds,
            "each round sends the advance once, so it records and logs one failure"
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
        .round_after(config.scheduler.round_interval_ms.get())
        .await;
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the next round sends the advance again"
    );
    assert_eq!(server.retention_failures(), 3);
}

#[tokio::test]
async fn an_idle_round_costs_the_same_requests_whichever_window_applies() {
    let mut rounds = Vec::new();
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
        // The first round moves the floor to the head when a window applies,
        // which claims the namespace and publishes the floor in a manifest, and
        // it collects what the seed left behind. Each round collects the
        // manifests that the previous round replaced. The session that the
        // first round opened then closes once it's idle, so the measured
        // round finds the namespace without a session in every case.
        for _ in 0..3 {
            assert!(server.scheduler.run_round().await.complete);
        }
        server.run_steps_after(1).await;
        server
            .run_steps_after(config.scheduler.idle_session_close_after_ms.get())
            .await;
        server.wait_for_open_sessions(0).await;
        let windows = format!("server {server_window_ms:?}, namespace {namespace_window_ms:?}");

        store.reset();
        assert!(server.scheduler.run_round().await.complete);
        let round: Vec<_> = store
            .take()
            .into_iter()
            .filter(|operation| operation.key().starts_with(&prefix))
            .collect();
        assert!(
            round.iter().all(|operation| matches!(
                operation,
                RecordedOperation::Get { .. }
                    | RecordedOperation::GetWithMetadata { .. }
                    | RecordedOperation::Head { .. }
                    | RecordedOperation::List { .. }
            )),
            "{windows}: an idle round writes nothing: {round:?}"
        );

        rounds.push(round.len());
    }
    assert!(
        rounds.windows(2).all(|pair| pair[0] == pair[1]),
        "an idle round costs the same, whichever window applies: {rounds:?}"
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

/// Checks the three ways a round's advance runs. A namespace with a live
/// session gets the manifest that records its floor from that session with
/// no new writer epoch, a namespace with no session gets it from a session
/// that the advance opens, which claims the namespace first, and neither gets
/// a WAL object for the floor. A namespace whose floor would not move gets
/// no write.
#[tokio::test]
async fn a_rounds_advance_publishes_its_floor_as_the_namespaces_writer() {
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
    assert!(server.scheduler.run_round().await.complete);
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
        "the advance claims the idle namespace to advance its floor as its writer"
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
    // The table keeps the session that the advance opened for the idle namespace,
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
