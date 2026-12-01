//! A request that a newer writer fenced, and the host's session after it.

use super::fixtures::test_app_with_sessions;
use super::namespaces::{create_directory, create_namespace, host, send, writer_epoch};
use super::*;
use axum::http::Method;
use loonfs_test_support::clock::bounded;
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
