//! A request that a newer writer fenced, and the host's session after it.

use super::fixtures::test_app_with_sessions;
use super::namespaces::{create_directory, create_namespace, host, send, writer_epoch};
use super::*;
use axum::http::Method;
use loonfs_objectstore::layout::wal_no_of;
use loonfs_test_support::clock::bounded;
use loonfs_types::WalNo;
use std::sync::Mutex;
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

/// Matches the create-if-absent put of the WAL object whose number is in
/// `target`. Each test that uses it writes one namespace.
fn wal_put_at(target: &Mutex<Option<WalNo>>, operation: &OperationContext<'_>) -> bool {
    OperationSelector::PutCreateIfAbsent.matches(operation.kind())
        && wal_no_of(operation.key()).is_some_and(|wal_no| {
            *target
                .lock()
                .expect("the target lock should not be poisoned")
                == Some(wal_no)
        })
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

/// Checks that a release drops a fenced session and reports that the host
/// wasn't the writer, and that the host's next write opens a new session,
/// whose first publication claims the namespace.
#[tokio::test]
async fn a_release_lets_a_fenced_host_claim_the_namespace_again() {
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

    let release = format!("/v0/maintenance/namespaces/{namespace_id}/release");
    let (status, bytes) = send(&router, Method::POST, &release, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let released: serde_json::Value = serde_json::from_slice(&bytes).expect("release");
    assert_eq!(released["outcome"], "not_writer", "{released}");
    assert!(namespaces.held_ids().is_empty());
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);

    create_directory(&router, &namespace_id, "/after").await;
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch + 1);
}

/// Checks that a fork and a merge that have to fold a namespace whose
/// session on this host another host fenced return `writer_fenced`, and that
/// neither claims the namespace back, so the other host still writes it.
///
/// A fork of the head folds its source first, and a merge folds its fork
/// first, when the namespace's tail has a commit older than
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
    // host's session, and this host's next write finds the fence.
    create_directory(&router, &fork, "/ours").await;
    create_directory(&other_router, &fork, "/theirs").await;
    let commits = format!("/v0/namespaces/{fork}/commits");
    let refused = serde_json::json!({
        "commit_id": "refused",
        "operations": [{"kind": "create_directory", "path": "/refused"}],
    })
    .to_string();
    let (status, bytes) = send(&router, Method::POST, &commits, refused).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(error_body(&bytes).code, ErrorCode::WriterFenced.as_str());
    let winning_epoch = writer_epoch(&state, &fork).await;

    clock.advance_ms(loonfs_core::limits::MAX_TAIL_COMMIT_AGE_MS + 1);
    let merge = format!(r#"{{"source_namespace_id":"{fork}","commit_id":"merge"}}"#);
    let merges = format!("/v0/namespaces/{main}/merges");
    for (uri, body) in [(forks(&fork), String::new()), (merges, merge)] {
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
                    .create_directory("/through-the-table", &loonfs_test_support::test_actor())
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
    assert_eq!(
        held.session_status(),
        loonfs::NamespaceSessionStatus::Fenced
    );
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
}

#[tokio::test]
async fn a_request_whose_unknown_outcome_is_followed_by_a_fence_returns_outcome_unknown_once() {
    let directory = tempdir().expect("tempdir");
    let target = Arc::new(Mutex::new(None));
    let predicate = |target: &Arc<Mutex<Option<WalNo>>>| {
        let target = Arc::clone(target);
        move |operation: &OperationContext<'_>| wal_put_at(&target, operation)
    };
    // The outer store fails the commit's put without an answer, and the
    // inner store keeps the next put at that number, the fence of the
    // session's new claim, waiting.
    let blocking = BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        predicate(&target),
    );
    let failing = Arc::new(FailStore::matching(
        blocking,
        predicate(&target),
        InjectedError::Transport("the response was lost".to_owned()),
    ));
    let (router, state, _) = test_app_with_sessions(
        test_options(directory.path(), "unknown-host"),
        options_with_store(failing.clone()),
    )
    .await
    .expect("host");
    let (_, other, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        options_with_store(Arc::new(
            LocalFsStore::new(directory.path()).expect("store"),
        )),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("unknown-then-fenced");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    let epoch_before = writer_epoch(&state, &namespace_id).await;

    let put_no = wal_tip(&state, &namespace_id).await + 1;
    *target.lock().expect("target lock") = Some(WalNo(put_no));
    failing.fail_next(1);
    failing.inner().block_next();
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let body = serde_json::json!({
        "commit_id": "unknown-then-fenced",
        "operations": [{"kind": "create_directory", "path": "/unknown"}],
    })
    .to_string();
    let request = tokio::spawn({
        let router = router.clone();
        async move { send(&router, Method::POST, &uri, body).await }
    });
    bounded(
        Duration::from_secs(10),
        failing.inner().wait_until_blocked(),
    )
    .await
    .expect("the new claim's fence put waits");
    other
        .namespaces
        .open(&namespace_id)
        .await
        .expect("winner")
        .create_directory("/winner", &loonfs_test_support::test_actor())
        .await
        .expect("claim while the fence waits");
    failing.inner().release();

    let (_, bytes) = request.await.expect("join the request");
    let error = error_body(&bytes);
    assert_eq!(
        error.code,
        ErrorCode::OutcomeUnknown.as_str(),
        "{}",
        error.message
    );
    // The session's new claim and the winner's claim raised the epoch once
    // each, and the host didn't claim again.
    assert_eq!(writer_epoch(&state, &namespace_id).await, epoch_before + 2);
    assert_eq!(
        newest_writer(&state, &namespace_id)
            .await
            .writer_id
            .as_str(),
        "winning-host"
    );
}
