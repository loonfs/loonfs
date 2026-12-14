//! A request that a newer writer fenced, and the host's session after it.

use super::fixtures::test_app_with_sessions;
use super::namespaces::{
    create_directory, create_namespace, host, send, wait_until_held, writer_epoch,
};
use super::*;
use axum::http::Method;
use loonfs::ClosedSession;
use loonfs_objectstore::keys::wal_prefix;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, OperationSelector,
};
use std::time::Duration;

/// Returns the namespace's head, read from the store.
async fn head(
    state: &HttpState,
    namespace_id: &NamespaceId,
) -> loonfs_core::control::NamespaceReadState {
    loonfs_core::test_support::namespace_store(state.runtime.object_store().as_ref(), namespace_id)
        .load_read_state()
        .await
        .expect("read head")
}

/// Returns the writer block of the namespace's current manifest.
async fn newest_writer(
    state: &HttpState,
    namespace_id: &NamespaceId,
) -> loonfs_types::format::control::WriterBlock {
    loonfs_core::test_support::namespace_store(state.runtime.object_store().as_ref(), namespace_id)
        .load_current_manifest()
        .await
        .expect("read the current manifest")
        .payload()
        .writer
        .clone()
        .expect("the newest writer block")
}

/// Returns the WAL number of the namespace's newest WAL object.
async fn wal_tip(state: &HttpState, namespace_id: &NamespaceId) -> u64 {
    head(state, namespace_id).await.wal_no.0
}

/// Returns the sequence number of the namespace's newest commit.
async fn head_seq(state: &HttpState, namespace_id: &NamespaceId) -> u64 {
    head(state, namespace_id).await.seq.0
}

/// Returns the response's error body.
fn error_body(bytes: &Bytes) -> loonfs_types::ErrorResponse {
    serde_json::from_slice(bytes).expect("error body")
}

/// Checks that a commit whose session another host fenced returns
/// `writer_fenced` with the newer writer's block and writes nothing, that
/// the host doesn't claim the namespace back for a later write, and that
/// the same commit sent to the newer writer replays its receipt.
#[tokio::test]
async fn a_fenced_commit_returns_writer_fenced_and_the_host_stays_fenced() {
    let (directory, router, state, namespaces) = host("first-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("fenced");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;

    // The commit is committed through the other host, which claims the
    // namespace, and its reply is lost, so the client sends it to this host.
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let body = serde_json::json!({
        "commit_id": "sent-twice",
        "operations": [{"kind": "create_directory", "path": "/sent-twice"}],
    })
    .to_string();
    let (status, bytes) = send(&other_router, Method::POST, &uri, body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let committed: loonfs_types::Commit = serde_json::from_slice(&bytes).expect("commit");
    let winning_epoch = writer_epoch(&state, &namespace_id).await;
    let tip = wal_tip(&state, &namespace_id).await;

    // The held session finds the newer writer, and every later write through
    // the session returns the same refusal.
    let later = serde_json::json!({
        "commit_id": "later",
        "operations": [{"kind": "create_directory", "path": "/later"}],
    })
    .to_string();
    for refused in [body.clone(), later] {
        let (status, bytes) = send(&router, Method::POST, &uri, refused).await;
        assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
        let error = error_body(&bytes);
        assert_eq!(error.code, ErrorCode::WriterFenced.as_str());
        let details = error.details.expect("fence details");
        let newest = head(&state, &namespace_id).await;
        let newest_writer = newest_writer(&state, &namespace_id).await;
        assert_eq!(details.active_writer_epoch, Some(newest.writer_epoch));
        assert_eq!(
            details.fenced_writer_epoch,
            Some(WriterEpoch::from(newest.writer_epoch.0 - 1))
        );
        let active_writer = details.active_writer.expect("the newer writer");
        assert_eq!(active_writer.active_writer_id, newest_writer.writer_id);
        assert_eq!(newest_writer.writer_id.as_str(), "winning-host");
    }
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
    assert_eq!(wal_tip(&state, &namespace_id).await, tip);
    assert_eq!(
        namespaces.held_ids(),
        std::slice::from_ref(&namespace_id),
        "the fenced session stays in the table"
    );

    let (status, bytes) = send(&other_router, Method::POST, &uri, body).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let replayed: loonfs_types::Commit = serde_json::from_slice(&bytes).expect("replay");
    assert_eq!(replayed.committed_seq, committed.committed_seq);
}

/// Checks that a fenced host still names the namespace's writer once its
/// shutdown has begun. The table reads the session's fence, so a write
/// returns `writer_fenced` with the other host's writer block, where a
/// write through a session that isn't fenced returns `shutting_down`. A
/// close of the fenced session during the shutdown returns `shutting_down`
/// and leaves the session in the table.
#[tokio::test]
async fn a_fenced_host_returns_writer_fenced_while_it_shuts_down() {
    let (directory, router, state, namespaces) = host("leaving-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("fenced-at-shutdown");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    create_directory(&other_router, &namespace_id, "/winner").await;

    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    for shutting_down in [false, true] {
        if shutting_down {
            state.runtime.close_admission();
        }
        let body = serde_json::json!({
            "commit_id": format!("refused-{shutting_down}"),
            "operations": [{"kind": "create_directory", "path": "/refused"}],
        })
        .to_string();
        let (status, bytes) = send(&router, Method::POST, &uri, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
        let error = error_body(&bytes);
        assert_eq!(
            error.code,
            ErrorCode::WriterFenced.as_str(),
            "shutting down {shutting_down}"
        );
        let active_writer = error
            .details
            .expect("fence details")
            .active_writer
            .expect("the newer writer");
        assert_eq!(active_writer.active_writer_id.as_str(), "winning-host");
    }

    let close = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
    let (status, bytes) = send(&router, Method::POST, &close, String::new()).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::ShuttingDown.as_str());
    assert_eq!(namespaces.held_ids(), std::slice::from_ref(&namespace_id));
}

/// Checks that a close drops a fenced session and reports that the host
/// wasn't the writer, and that the host's next write opens a new session,
/// which claims the namespace.
#[tokio::test]
async fn a_close_lets_a_fenced_host_claim_the_namespace_again() {
    let (directory, router, state, namespaces) = host("released-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("released");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    create_directory(&other_router, &namespace_id, "/winner").await;
    let winning_epoch = writer_epoch(&state, &namespace_id).await;

    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let body = serde_json::json!({
        "commit_id": "refused",
        "operations": [{"kind": "create_directory", "path": "/refused"}],
    })
    .to_string();
    let (status, bytes) = send(&router, Method::POST, &uri, body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());

    let close = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
    let (status, bytes) = send(&router, Method::POST, &close, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let closed: serde_json::Value = serde_json::from_slice(&bytes).expect("release");
    assert_eq!(closed["outcome"], "not_open", "{closed}");
    assert!(namespaces.held_ids().is_empty());
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);

    create_directory(&router, &namespace_id, "/after").await;
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch + 1);
}

/// Checks that a fork and a merge that have to fold a namespace whose
/// session on this host another host fenced return `writer_fenced`, and that
/// neither claims the namespace back, so the other host still writes it.
///
/// A fork of the head folds its source first when this host's session of
/// the source has a commit in its position, so the fork finds the other
/// host's claim through that position, with no refused write before it. A
/// merge folds its fork first when the fork's tail has a commit older than
/// `MAX_TAIL_COMMIT_AGE_MS`. The fold runs as a writer session of that
/// namespace in the host's runtime, which keeps the fenced session while the
/// host's table has its handle.
#[tokio::test]
async fn a_fork_and_a_merge_that_fold_a_fenced_namespace_return_writer_fenced() {
    let directory = tempdir().expect("tempdir");
    let clock = Arc::new(loonfs_test_support::clock::ManualClock::at_system_time());
    let app = |writer_id| {
        test_app_with_sessions(
            test_options(directory.path(), writer_id),
            TestAppOptions {
                wall_clock: Some(clock.clone()),
                ..TestAppOptions::default()
            },
        )
    };
    let (router, state, namespaces) = app("first-host").await.expect("app");
    let (other_router, _, _) = app("winning-host").await.expect("other host");
    let main = namespace_id("main");
    create_namespace(&state, &main).await;
    create_directory(&router, &main, "/first").await;
    let forks = |source: &NamespaceId| format!("/v0/namespaces/{source}/forks");
    let (status, bytes) = send(&router, Method::POST, &forks(&main), String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let fork = serde_json::from_slice::<loonfs_types::NamespaceMetadata>(&bytes)
        .expect("the fork")
        .namespace_id;

    // Both hosts write the fork, so the other host's claim fences this
    // host's session, which still remembers its own commit.
    create_directory(&router, &fork, "/ours").await;
    create_directory(&other_router, &fork, "/theirs").await;
    let winning_epoch = writer_epoch(&state, &fork).await;

    let merge = format!(r#"{{"source_namespace_id":"{fork}","commit_id":"merge"}}"#);
    let merges = format!("/v0/namespaces/{main}/merges");
    for (uri, body) in [(forks(&fork), String::new()), (merges, merge)] {
        if uri.ends_with("/merges") {
            clock.advance_ms(loonfs_core::limits::MAX_TAIL_COMMIT_AGE_MS + 1);
        }
        let (status, bytes) = send(&router, Method::POST, &uri, body).await;
        assert_eq!(status, StatusCode::CONFLICT, "{uri}: {bytes:?}");
        assert_eq!(
            error_body(&bytes).code,
            ErrorCode::WriterFenced.as_str(),
            "{uri}"
        );
        assert_eq!(writer_epoch(&state, &fork).await, winning_epoch, "{uri}");
    }
    assert!(namespaces.held_ids().contains(&fork));
    create_directory(&other_router, &fork, "/still-theirs").await;
    assert_eq!(writer_epoch(&state, &fork).await, winning_epoch);
}

/// Checks that a commit whose precondition would fail, and a deletion whose
/// expected head wouldn't match, in a held session that another host
/// displaced and that hasn't put since, return `writer_fenced` and not a
/// refusal computed from the position that the other host replaced.
///
/// In each namespace the other host commits, so the held session's position
/// is behind. Each refusal from that position sends no put, so the session's
/// check confirms the position before the session returns the refusal. The
/// check settles the position, which finds the other host's claim.
#[tokio::test]
async fn a_refusal_from_a_displaced_sessions_position_returns_writer_fenced() {
    let (directory, router, state, _) = host("refusing-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let [committed, deleted] = ["refused-commit", "refused-deletion"].map(namespace_id);
    for namespace_id in [&committed, &deleted] {
        create_namespace(&state, namespace_id).await;
        create_directory(&router, namespace_id, "/first").await;
    }
    let held_head = head_seq(&state, &deleted).await;
    for namespace_id in [&committed, &deleted] {
        create_directory(&other_router, namespace_id, "/winner").await;
    }

    // The held position already has `/first`, so the commit would be refused
    // as a name that exists.
    let uri = format!("/v0/namespaces/{committed}/commits");
    let body = serde_json::json!({
        "commit_id": "first-again",
        "operations": [{"kind": "create_directory", "path": "/first"}],
    })
    .to_string();
    let (status, bytes) = send(&router, Method::POST, &uri, body).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());

    // The held position's head isn't the expected head, so the deletion
    // would be refused as a stale head.
    let uri = format!(
        "/v0/namespaces/{deleted}?expected_head_seq={}",
        held_head + 5
    );
    let (status, bytes) = send(&router, Method::DELETE, &uri, String::new()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());
}

/// A host's own call through its table of sessions, with the runtime's
/// error, takes the same path as a route. The other host claims the
/// namespace, so the call runs once in the held session and returns
/// `writer_fenced`, and the host doesn't claim the namespace back.
#[tokio::test]
async fn a_call_through_the_table_of_sessions_returns_writer_fenced() {
    let (directory, router, state, namespaces) = host("table-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("table-call");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    let held = state.namespaces.open(&namespace_id).await.expect("open");
    create_directory(&other_router, &namespace_id, "/winner").await;
    let winning_epoch = writer_epoch(&state, &namespace_id).await;

    let sessions: Arc<dyn crate::WriterSessions> = namespaces;
    let refused: loonfs::Result<()> = bounded(
        Duration::from_secs(10),
        crate::state::run_as_writer(
            &sessions,
            &namespace_id,
            loonfs_types::Context::Service,
            |namespace| async move {
                namespace
                    .create_directory("/through-the-table")
                    .await
                    .map(|_| ())
            },
        ),
    )
    .await
    .expect("the call returns within the bound");
    assert_eq!(
        refused.expect_err("the held session is fenced").code(),
        ErrorCode::WriterFenced
    );
    assert!(matches!(
        held.session_status().end(),
        Some(loonfs::SessionEnd::Fenced(_))
    ));
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
}

/// A host whose writer session a put with an unknown outcome ended while a
/// retention window change was parked at its manifest put, after which the
/// other host claimed the namespace. A request has reached the host, and
/// its open has started the close of the ended session, which waits for the
/// parked put.
struct LateFence {
    _directory: tempfile::TempDir,
    router: axum::Router,
    other_router: axum::Router,
    state: HttpState,
    namespaces: Arc<crate::Namespaces<()>>,
    store: Arc<FailStore<BlockingStore<LocalFsStore>>>,
    namespace_id: NamespaceId,
    winning_epoch: u64,
    change: tokio::task::JoinHandle<loonfs::Result<()>>,
    commit: tokio::task::JoinHandle<loonfs::Result<()>>,
    request: tokio::task::JoinHandle<(StatusCode, Bytes)>,
}

/// Returns the body of a commit that creates the directory `/{commit_id}`.
fn write(commit_id: &str) -> String {
    serde_json::json!({
        "commit_id": commit_id,
        "operations": [{"kind": "create_directory", "path": format!("/{commit_id}")}],
    })
    .to_string()
}

impl LateFence {
    /// Builds the history up to the close that waits for the parked put. A
    /// commit's WAL put fails with a transport error, whose unknown outcome
    /// ends the session.
    async fn start(name: &str) -> Self {
        let directory = tempdir().expect("tempdir");
        let namespace_id = namespace_id(name);
        let store = Arc::new(FailStore::new(
            BlockingStore::new(
                LocalFsStore::with_key_prefix(directory.path(), Some("http-tests")).expect("store"),
                KeyPredicate::manifest(&namespace_id),
                OperationSelector::PutCreateIfAbsent,
            ),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost WAL acknowledgment".to_owned()),
        ));
        let (router, state, namespaces) = test_app_with_sessions(
            test_options(directory.path(), "fenced-host"),
            options_with_store(store.clone()),
        )
        .await
        .expect("app");
        let (other_router, _, _) = test_app_with_sessions(
            test_options(directory.path(), "winning-host"),
            TestAppOptions::default(),
        )
        .await
        .expect("other host");
        create_namespace(&state, &namespace_id).await;
        create_directory(&router, &namespace_id, "/first").await;

        let held = state.namespaces.open(&namespace_id).await.expect("open");
        store.inner().block_next();
        let changing = held.clone();
        let change = tokio::spawn(async move {
            let window = loonfs::RetentionWindow::new(2 * loonfs::GC_GRACE_WINDOW_MS)
                .expect("a window longer than the grace window");
            changing
                .set_retention_window(Some(window))
                .await
                .map(|_| ())
        });
        bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
            .await
            .expect("the window change reaches its manifest put");
        store.fail_next(1);
        let committing = held.clone();
        let commit =
            tokio::spawn(async move { committing.create_directory("/lost").await.map(|_| ()) });
        bounded(Duration::from_secs(10), async {
            while !matches!(
                held.session_status().end(),
                Some(loonfs::SessionEnd::OutcomeUnknown)
            ) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the WAL put's unknown outcome ends the session");
        drop(held);

        create_directory(&other_router, &namespace_id, "/winner").await;
        let winning_epoch = writer_epoch(&state, &namespace_id).await;
        let request = tokio::spawn({
            let router = router.clone();
            let uri = format!("/v0/namespaces/{namespace_id}/commits");
            async move { send(&router, Method::POST, &uri, write("during-close")).await }
        });
        bounded(Duration::from_secs(10), async {
            while !namespaces.close_runs(&namespace_id) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the request's open closes the ended session");
        Self {
            _directory: directory,
            router,
            other_router,
            state,
            namespaces,
            store,
            namespace_id,
            winning_epoch,
            change,
            commit,
            request,
        }
    }

    /// Releases the parked put, which loses to the other host's claim, and
    /// returns the response to the request that waited for the close.
    async fn release(&mut self) -> (StatusCode, Bytes) {
        self.store.inner().release();
        let changed = bounded(Duration::from_secs(10), &mut self.change)
            .await
            .expect("the window change settles")
            .expect("join the window change");
        assert_eq!(
            changed.expect_err("the put loses to the claim").code(),
            ErrorCode::WriterFenced
        );
        let committed = bounded(Duration::from_secs(10), &mut self.commit)
            .await
            .expect("the commit settles")
            .expect("join the commit");
        assert_eq!(
            committed.expect_err("the WAL put fails").code(),
            ErrorCode::OutcomeUnknown
        );
        bounded(Duration::from_secs(10), &mut self.request)
            .await
            .expect("the request settles")
            .expect("join the request")
    }
}

/// Checks that when the close that a request's open starts for an ended
/// session finds the session fenced, the table keeps the session, so the
/// request and every later write return `writer_fenced` and the host
/// doesn't claim the namespace back. An explicit close then drops the
/// session and returns `not_open`.
///
/// The close waits for the parked window change, whose put loses to the
/// other host's claim (see [`LateFence`]).
#[tokio::test]
async fn a_fence_found_while_an_ended_session_closes_keeps_the_session() {
    let mut history = LateFence::start("late-fence").await;
    let during = history.release().await;
    let LateFence {
        router,
        other_router,
        state,
        namespaces,
        namespace_id,
        winning_epoch,
        ..
    } = &history;
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let after = send(router, Method::POST, &uri, write("after-close")).await;
    for (status, bytes) in [during, after] {
        assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
        assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());
    }
    assert_eq!(writer_epoch(state, namespace_id).await, *winning_epoch);
    create_directory(other_router, namespace_id, "/winner-again").await;
    assert_eq!(writer_epoch(state, namespace_id).await, *winning_epoch);

    let close = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
    let (status, bytes) = send(router, Method::POST, &close, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let closed: serde_json::Value = serde_json::from_slice(&bytes).expect("close response");
    assert_eq!(closed["outcome"], "not_open", "{closed}");
    assert!(
        namespaces.held_ids().is_empty(),
        "the explicit close drops the session"
    );
}

/// Checks that an explicit close that joins the close a request's open
/// started drops the session when the close finds it fenced. The explicit
/// close returns `not_open`, and the request that waited for the close
/// returns `writer_fenced`, so the host doesn't claim the namespace back
/// (see [`LateFence`] for the history).
#[tokio::test]
async fn an_explicit_close_that_joins_an_open_s_close_drops_the_fenced_session() {
    let mut history = LateFence::start("joined-late-fence").await;
    let close = tokio::spawn({
        let router = history.router.clone();
        let namespace_id = &history.namespace_id;
        let uri = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
        async move { send(&router, Method::POST, &uri, String::new()).await }
    });
    bounded(Duration::from_secs(10), async {
        while !history.namespaces.closes_explicitly(&history.namespace_id) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the explicit close joins the close");
    let (status, bytes) = history.release().await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());

    let (status, bytes) = bounded(Duration::from_secs(10), close)
        .await
        .expect("the explicit close settles")
        .expect("join the explicit close");
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let closed: serde_json::Value = serde_json::from_slice(&bytes).expect("close response");
    assert_eq!(closed["outcome"], "not_open", "{closed}");
    let LateFence {
        state,
        namespaces,
        namespace_id,
        winning_epoch,
        ..
    } = &history;
    assert_eq!(writer_epoch(state, namespace_id).await, *winning_epoch);
    assert!(namespaces.held_ids().is_empty());
}

/// Checks that an open that waited for a close that found the session
/// fenced returns `writer_fenced` with the other writer's details, and
/// keeps no handle of the session. An explicit close drops the kept session
/// before the open resumes, and then a fork of the head, which folds the
/// other writer's tail on this host, claims the namespace instead of
/// finding the old session (see [`LateFence`] for the history).
#[tokio::test]
async fn an_open_that_waited_for_a_close_that_found_a_fence_returns_writer_fenced() {
    let mut history = LateFence::start("waited-late-fence").await;
    let sessions = Arc::clone(&history.state.namespaces);
    let namespace_id = history.namespace_id.clone();
    let mut waiting = Box::pin(sessions.open(&namespace_id));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    let (status, bytes) = history.release().await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    let error = error_body(&bytes);
    assert_eq!(error.code, ErrorCode::WriterFenced.as_str());
    let details = error.details.expect("fence details");
    assert_eq!(
        details.active_writer_epoch.map(|epoch| epoch.0),
        Some(history.winning_epoch)
    );
    let active_writer = details.active_writer.expect("the newer writer");
    assert_eq!(active_writer.active_writer_id.as_str(), "winning-host");
    assert_eq!(
        history.namespaces.held_ids(),
        std::slice::from_ref(&namespace_id),
        "the close keeps the fenced session"
    );

    let close = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
    let (status, bytes) = send(&history.router, Method::POST, &close, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert!(history.namespaces.held_ids().is_empty());
    let forks = format!("/v0/namespaces/{namespace_id}/forks");
    let (status, bytes) = send(&history.router, Method::POST, &forks, String::new()).await;
    assert_eq!(status, StatusCode::OK, "the fork claims: {bytes:?}");
    assert_eq!(
        writer_epoch(&history.state, &namespace_id).await,
        history.winning_epoch + 1
    );

    let error = match waiting.await {
        Ok(_) => panic!("the open that waited returns a session"),
        Err(error) => error,
    };
    assert_eq!(error.code(), ErrorCode::WriterFenced);
    let details = error.details().expect("fence details");
    assert_eq!(
        details.active_writer_epoch.map(|epoch| epoch.0),
        Some(history.winning_epoch)
    );
    assert!(history.namespaces.held_ids().is_empty());
}

/// Checks that a request that waited for a shared open and resumes after an
/// explicit close dropped the open's fenced session leaves the table without
/// an entry. The resumed request's write returns `writer_fenced`, and a later
/// request opens a new session, which claims the namespace.
#[tokio::test]
async fn a_request_that_resumes_after_an_explicit_close_keeps_the_table_empty() {
    let (directory, router, state, namespaces) = host("resumed-open-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("resumed-open");
    create_namespace(&state, &namespace_id).await;

    let mut first = Box::pin(state.namespaces.open(&namespace_id));
    assert!(futures::poll!(first.as_mut()).is_pending());
    let mut second = Box::pin(state.namespaces.open(&namespace_id));
    assert!(futures::poll!(second.as_mut()).is_pending());
    let first = first.await.expect("open");
    first.create_directory("/first").await.expect("commit");

    create_directory(&other_router, &namespace_id, "/winner").await;
    let winning_epoch = writer_epoch(&state, &namespace_id).await;
    let refused = first.create_directory("/refused").await;
    assert_eq!(
        refused.expect_err("the session is fenced").code(),
        ErrorCode::WriterFenced
    );
    drop(first);
    let close = format!("/v0/maintenance/namespaces/{namespace_id}/writer_session/close");
    let (status, bytes) = send(&router, Method::POST, &close, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert!(namespaces.held_ids().is_empty());

    let second = second.await.expect("the joined open");
    assert!(
        namespaces.held_ids().is_empty(),
        "the resumed request puts nothing in the table"
    );
    let refused = second.create_directory("/late").await;
    assert_eq!(
        refused.expect_err("the session is fenced").code(),
        ErrorCode::WriterFenced
    );
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let (status, bytes) = send(&router, Method::POST, &uri, write("after-close")).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch + 1);
}

/// Checks that an explicit close whose own fold finds the session fenced
/// drops the session, alone or with a second explicit close that joined
/// it, and whether its callers wait or are dropped before the fold ends. A
/// joining caller returns the close's report, and a write after the close
/// opens a new session that no caller closes.
///
/// The close's fold parks at its manifest put, and the other host claims
/// the namespace, so the put loses to the claim.
#[tokio::test]
async fn an_explicit_close_drops_a_session_that_its_fold_finds_fenced() {
    for (joins, dropped) in [(true, false), (true, true), (false, false), (false, true)] {
        let directory = tempdir().expect("tempdir");
        let namespace_id = namespace_id("fenced-close");
        let store = Arc::new(BlockingStore::new(
            LocalFsStore::with_key_prefix(directory.path(), Some("http-tests")).expect("store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ));
        let (router, state, namespaces) = test_app_with_sessions(
            test_options(directory.path(), "closing-host"),
            options_with_store(store.clone()),
        )
        .await
        .expect("app");
        let (other_router, _, _) = test_app_with_sessions(
            test_options(directory.path(), "winning-host"),
            TestAppOptions::default(),
        )
        .await
        .expect("other host");
        create_namespace(&state, &namespace_id).await;
        create_directory(&router, &namespace_id, "/first").await;

        store.block_next();
        let mut first = Box::pin(state.namespaces.close(&namespace_id));
        assert!(futures::poll!(first.as_mut()).is_pending());
        bounded(Duration::from_secs(10), store.wait_until_blocked())
            .await
            .expect("the close's fold reaches its manifest put");
        let joining = if joins {
            let mut joining = Box::pin(state.namespaces.close(&namespace_id));
            assert!(futures::poll!(joining.as_mut()).is_pending());
            Some(joining)
        } else {
            None
        };
        create_directory(&other_router, &namespace_id, "/winner").await;
        let winning_epoch = writer_epoch(&state, &namespace_id).await;
        let callers = if dropped {
            drop((first, joining));
            None
        } else {
            Some((first, joining))
        };
        store.release();

        let report = match callers {
            None => {
                wait_until_held(&namespaces, &[]).await;
                None
            }
            Some((first, joining)) => {
                let report = first.await.expect("the first close");
                assert!(namespaces.held_ids().is_empty());
                Some((report, joining))
            }
        };
        assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
        create_directory(&router, &namespace_id, "/after").await;
        assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch + 1);
        let replacement = namespaces.entry(&namespace_id).expect("the new session");
        if let Some((report, joining)) = report {
            let found = report.as_ref().expect("the close's report");
            assert_eq!(
                found.closed,
                Some(ClosedSession {
                    drained_commits: 0,
                    tail_folded: false,
                })
            );
            let fence = found.fenced.as_ref().expect("the close finds the fence");
            assert_eq!(fence.active_epoch.0, winning_epoch);
            if let Some(joining) = joining {
                assert_eq!(joining.await.expect("the joining close"), report);
            }
        }
        let held = namespaces.entry(&namespace_id).expect("the new session");
        assert!(Arc::ptr_eq(&held, &replacement), "no close replaced it");
        let end = held.lock().expect("a held namespace lock").session_end();
        assert_eq!(end, None, "the new session is open");
        assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch + 1);
    }
}

/// Checks that a second explicit close joins a first explicit close, whose
/// drain a newer writer's fence interrupts, and returns the first close's
/// report once the drain ends, instead of dropping the session at once. A
/// write during the host's shutdown returns `writer_fenced`, not
/// `shutting_down`, while the close runs.
///
/// A retention window change parks at its manifest put and a commit parks
/// at its WAL put. The first close waits for the commit. The other host
/// claims the namespace, and the window change's put loses to the claim,
/// which fences the session while the commit's put is still parked.
#[tokio::test]
async fn an_explicit_close_during_the_drain_of_a_fenced_session_waits_for_the_drain() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("fenced-drain");
    let store = Arc::new(BlockingStore::new(
        BlockingStore::new(
            LocalFsStore::with_key_prefix(directory.path(), Some("http-tests")).expect("store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    ));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "draining-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;

    let held = state.namespaces.open(&namespace_id).await.expect("open");
    store.inner().block_next();
    let changing = held.clone();
    let change = tokio::spawn(async move {
        let window = loonfs::RetentionWindow::new(2 * loonfs::GC_GRACE_WINDOW_MS)
            .expect("a window longer than the grace window");
        changing.set_retention_window(Some(window)).await
    });
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the window change reaches its manifest put");
    store.block_next();
    let committing = held.clone();
    let commit = tokio::spawn(async move { committing.create_directory("/parked").await });
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the commit reaches its WAL put");
    let mut first = Box::pin(state.namespaces.close(&namespace_id));
    assert!(futures::poll!(first.as_mut()).is_pending());

    create_directory(&other_router, &namespace_id, "/winner").await;
    store.inner().release();
    let changed = bounded(Duration::from_secs(10), change)
        .await
        .expect("the window change settles")
        .expect("join the window change");
    assert_eq!(
        changed.expect_err("the put loses to the claim").code(),
        ErrorCode::WriterFenced
    );
    assert_matches!(
        held.session_status().end(),
        Some(loonfs::SessionEnd::Fenced(_))
    );
    drop(held);

    let mut second = Box::pin(state.namespaces.close(&namespace_id));
    assert!(
        futures::poll!(second.as_mut()).is_pending(),
        "the second close waits for the first close's drain"
    );
    // Once shutdown begins, a write returns the session's fence, which
    // comes before both the shutdown and the close that runs.
    state.runtime.close_admission();
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let (status, bytes) = send(&router, Method::POST, &uri, write("during-shutdown")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());
    store.release();
    let committed = bounded(Duration::from_secs(10), commit)
        .await
        .expect("the commit settles")
        .expect("join the commit");
    assert_eq!(
        committed
            .expect_err("the put loses to the claim's fence")
            .code(),
        ErrorCode::WriterFenced
    );
    let report = first.await.expect("the first close");
    assert!(
        report
            .as_ref()
            .is_some_and(|report| report.fenced.is_some()),
        "{report:?}"
    );
    assert_eq!(second.await.expect("the second close"), report);
    assert!(namespaces.held_ids().is_empty());
}
