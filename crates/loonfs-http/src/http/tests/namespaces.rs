//! The writable namespace handles the host holds across requests.

use super::fixtures::{self, test_app_with_sessions};
use super::*;
use crate::http::error::ApiResponseError;
use crate::{Namespaces, WriterSessions};
use axum::http::Method;
use axum::response::IntoResponse;
use loonfs::NamespaceSessionStatus;
use loonfs::{CloseNamespaceReport, ClosedSession};
use loonfs_test_support::stores::BlockingStore;
use std::assert_matches;
use std::num::NonZeroU64;

pub(super) async fn send(
    router: &axum::Router,
    method: Method,
    uri: &str,
    body: String,
) -> (StatusCode, Bytes) {
    let actor = [("Loonfs-Actor", "namespace-writers")];
    let request = fixtures::request(method.as_str(), uri, Some(&body), &actor);
    let (status, _, body) = fixtures::send(router, request).await;
    (status, body)
}

pub(super) async fn create_directory(
    router: &axum::Router,
    namespace_id: &NamespaceId,
    path: &str,
) {
    let body = serde_json::json!({
        "commit_id": format!("create{}", path.replace('/', "-")),
        "operations": [{"kind": "create_directory", "path": path}],
    });
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    assert_eq!(
        send(router, Method::POST, &uri, body.to_string()).await.0,
        StatusCode::OK
    );
}

async fn create_direct_put_upload(
    router: &axum::Router,
    namespace_id: &NamespaceId,
) -> (StatusCode, String) {
    let uri = format!("/v0/namespaces/{namespace_id}/uploads");
    let body = serde_json::json!({"mode": "direct_put", "size_bytes": 5});
    let (status, body) = send(router, Method::POST, &uri, body.to_string()).await;
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&body).expect("error body");
    (status, error.code)
}

pub(super) async fn host(
    writer_id: &str,
) -> (
    tempfile::TempDir,
    axum::Router,
    HttpState,
    Arc<Namespaces<()>>,
) {
    let directory = tempdir().expect("tempdir");
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), writer_id),
        TestAppOptions::default(),
    )
    .await
    .expect("app");
    (directory, router, state, namespaces)
}

/// Waits until the host's table contains exactly `expected`, because the close
/// that a request's end starts runs in its own task.
pub(super) async fn wait_until_held(namespaces: &Namespaces<()>, expected: &[NamespaceId]) {
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while namespaces.held_ids() != expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the table contains {:?}", namespaces.held_ids()));
}

pub(super) async fn create_namespace(state: &HttpState, namespace_id: &NamespaceId) {
    state
        .runtime
        .create_namespace(namespace_id)
        .await
        .expect("create namespace");
}

pub(super) async fn writer_epoch(state: &HttpState, namespace_id: &NamespaceId) -> u64 {
    loonfs_core::test_support::namespace_store(state.runtime.object_store().as_ref(), namespace_id)
        .load_read_state()
        .await
        .expect("read head")
        .writer_epoch
        .0
}

#[tokio::test]
async fn two_commits_to_one_namespace_use_one_writer_epoch() {
    let (_directory, router, state, _) = host("one-epoch-host").await;
    let namespace_id = namespace_id("one-epoch");
    create_namespace(&state, &namespace_id).await;
    let created = writer_epoch(&state, &namespace_id).await;

    create_directory(&router, &namespace_id, "/first").await;
    create_directory(&router, &namespace_id, "/second").await;

    assert_eq!(writer_epoch(&state, &namespace_id).await, created + 1);
}

/// Checks that the requests for a namespace that the table has no entry for
/// share one open, which runs in its own task: a second open joins the
/// first and returns the same session, and the table keeps it.
#[tokio::test]
async fn opens_of_one_namespace_share_one_open() {
    let (_directory, _router, state, namespaces) = host("shared-open-host").await;
    let namespace_id = namespace_id("shared-open");
    create_namespace(&state, &namespace_id).await;

    let mut began = Box::pin(state.namespaces.open(&namespace_id));
    assert!(
        futures::poll!(began.as_mut()).is_pending(),
        "the open runs in its own task"
    );
    let mut joined = Box::pin(state.namespaces.open(&namespace_id));
    assert!(futures::poll!(joined.as_mut()).is_pending());
    assert!(namespaces.held_ids().is_empty());

    let (first, second) = tokio::join!(began, joined);
    let (first, second) = (first.expect("open"), second.expect("the joined open"));
    assert_eq!(namespaces.held_ids(), std::slice::from_ref(&namespace_id));
    first.create_directory("/first").await.expect("commit");
    assert!(first.last_published_seq().is_some());
    assert_eq!(
        second.last_published_seq(),
        first.last_published_seq(),
        "both handles are of one session"
    );
}

/// Checks that an open whose only caller is dropped while the open is under
/// way leaves no session in the table, for a namespace that doesn't exist.
#[tokio::test]
async fn an_open_that_its_caller_leaves_keeps_no_session() {
    let (_directory, _router, state, namespaces) = host("left-open-host").await;
    let missing = namespace_id("never-created");

    let mut left = Box::pin(state.namespaces.open(&missing));
    assert!(futures::poll!(left.as_mut()).is_pending());
    drop(left);
    // The open's task runs to its end without its caller.
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while namespaces.opens_under_way() > 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the open ends");
    assert!(namespaces.held_ids().is_empty());
    assert_eq!(
        namespaces.close(&missing).await.expect("close"),
        None,
        "the host kept a handle"
    );
}

#[tokio::test]
async fn all_optional_post_routes_accept_an_empty_body() {
    let (_directory, router, _state, _) = host("empty-body-host").await;
    let (status, body) = send(&router, Method::POST, "/v0/namespaces", String::new()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let created: loonfs_types::NamespaceMetadata =
        serde_json::from_slice(&body).expect("created namespace");

    let fork_uri = format!("/v0/namespaces/{}/forks", created.namespace_id);
    let (status, body) = send(&router, Method::POST, &fork_uri, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    let snapshot_uri = format!("/v0/namespaces/{}/snapshots", created.namespace_id);
    let (status, body) = send(&router, Method::POST, &snapshot_uri, String::new()).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
}

#[tokio::test]
async fn a_deleted_namespace_leaves_no_writer_handle_in_the_host() {
    let (_directory, router, state, namespaces) = host("delete-host").await;
    let deleted = namespace_id("deleted");
    let kept = namespace_id("kept");
    for namespace_id in [&deleted, &kept] {
        create_namespace(&state, namespace_id).await;
        create_directory(&router, namespace_id, "/written").await;
    }

    let uri = format!("/v0/namespaces/{deleted}");
    assert_eq!(
        send(&router, Method::DELETE, &uri, String::new()).await.0,
        StatusCode::OK
    );

    assert_eq!(
        namespaces.close(&deleted).await.expect("close"),
        None,
        "the host kept a handle"
    );
    assert_matches!(
        namespaces.close(&kept).await.expect("close"),
        Some(_),
        "the host holds the written namespace"
    );
}

/// Checks that a deletion of an initializing namespace whose tombstone
/// loses its manifest number to the namespace's activation deletes the
/// active namespace through its writer session, and returns the deletion.
#[tokio::test]
async fn a_deletion_that_loses_to_the_activation_deletes_the_active_namespace() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("activated");
    // The gate holds the tombstone's put, and the store under it refuses
    // the create's member entry once, which leaves the namespace
    // initializing.
    let store = Arc::new(BlockingStore::new(
        FailStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::new(|key| key.starts_with("pools/") && key.contains("/members/")),
            OperationSelector::Put,
            InjectedError::Transport("member entry".into()),
        ),
        KeyPredicate::prefix(loonfs_objectstore::keys::metadata_manifest_prefix(
            &namespace_id,
        )),
        OperationSelector::PutCreateIfAbsent,
    ));
    let (router, state, _) = test_app_with_sessions(
        test_options(directory.path(), "activation-race-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    store.inner().fail_all();
    state
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect_err("the member entry write fails");
    store.inner().clear();

    let uri = format!("/v0/namespaces/{namespace_id}");
    store.block_next();
    let deleting = tokio::spawn({
        let (router, uri) = (router.clone(), uri.clone());
        async move { send(&router, Method::DELETE, &uri, String::new()).await }
    });
    store.wait_until_blocked().await;
    create_namespace(&state, &namespace_id).await;
    store.release();

    let (status, bytes) = deleting.await.expect("join the deletion");
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert_eq!(
        send(&router, Method::GET, &uri, String::new()).await.0,
        StatusCode::GONE
    );
}

/// Checks that a deletion of an active namespace lists no manifests. The
/// search for an initializing manifest runs only when the namespace's
/// session reports the namespace missing.
#[tokio::test]
async fn a_deletion_of_an_active_namespace_lists_no_manifests() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(loonfs_test_support::stores::RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (router, state, _) = test_app_with_sessions(
        test_options(directory.path(), "active-delete-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    let deleted = namespace_id("deleted");
    create_namespace(&state, &deleted).await;
    create_directory(&router, &deleted, "/written").await;

    store.reset();
    let uri = format!("/v0/namespaces/{deleted}");
    assert_eq!(
        send(&router, Method::DELETE, &uri, String::new()).await.0,
        StatusCode::OK
    );
    let requests = store.snapshot();
    assert!(
        !requests.iter().any(|request| matches!(
            request,
            loonfs_test_support::stores::RecordedOperation::List { .. }
        )),
        "{requests:#?}"
    );
}

/// Checks that a request whose claim finds another writer's tombstone
/// returns `namespace_deleted` and ends the held session, that the session
/// stays in the table while another caller has its handle, and that once
/// no other caller has it, the next request, whose new session finds the
/// tombstone too, leaves no session in the table.
#[tokio::test]
async fn a_request_that_finds_its_namespace_deleted_leaves_no_session_in_the_host() {
    let (directory, router, state, namespaces) = host("holding-host").await;
    let (other_router, _, _) = test_app_with_sessions(
        test_options(directory.path(), "deleting-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let deleted = namespace_id("deleted");
    create_namespace(&state, &deleted).await;
    let held = state.namespaces.open(&deleted).await.expect("held session");
    let uri = format!("/v0/namespaces/{deleted}");
    assert_eq!(
        send(&other_router, Method::DELETE, &uri, String::new())
            .await
            .0,
        StatusCode::OK
    );

    let commits = format!("{uri}/commits");
    let body = serde_json::json!({
        "commit_id": "after-delete",
        "operations": [{"kind": "create_directory", "path": "/late"}],
    })
    .to_string();
    let (_, bytes) = send(&router, Method::POST, &commits, body.clone()).await;
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&bytes).expect("error");
    assert_eq!(error.code, ErrorCode::NamespaceDeleted.as_str());
    assert_eq!(held.session_status(), NamespaceSessionStatus::Closed);
    assert_eq!(
        namespaces.held_ids(),
        std::slice::from_ref(&deleted),
        "the test's handle keeps the session"
    );
    drop(held);
    let (_, bytes) = send(&router, Method::POST, &commits, body).await;
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&bytes).expect("error");
    assert_eq!(error.code, ErrorCode::NamespaceDeleted.as_str());
    wait_until_held(&namespaces, &[]).await;
}

#[tokio::test]
async fn a_create_request_with_a_naming_field_is_rejected_and_leaves_no_writer_handle() {
    let (_directory, router, _, namespaces) = host("naming-field-host").await;
    let named = namespace_id("named");
    // Every namespace compares sibling names by the same rule, so the create
    // request has no `naming` field.
    let body = serde_json::json!({"namespace_id": "named", "naming": "case_insensitive"});
    let (status, body) = send(&router, Method::POST, "/v0/namespaces", body.to_string()).await;

    assert_eq!(status, StatusCode::BAD_REQUEST);
    let error: loonfs_types::ErrorResponse = serde_json::from_slice(&body).expect("error body");
    assert_eq!(error.code, ErrorCode::InvalidRequest.as_str());
    assert!(
        error.message.contains("unknown field `naming`"),
        "{}",
        error.message
    );
    let uri = format!("/v0/namespaces/{named}");
    assert_eq!(
        send(&router, Method::GET, &uri, String::new()).await.0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        namespaces.close(&named).await.expect("close"),
        None,
        "the host kept a handle"
    );
}

/// Checks that a commit to a namespace that doesn't exist returns
/// `namespace_not_found` from its claim and leaves no session in the table
/// once it has returned, for many distinct names, that a create and a
/// commit right after such a request succeed, and that the store sees only
/// the claims' reads.
#[tokio::test]
async fn a_request_for_a_missing_namespace_leaves_no_session_in_the_host() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(loonfs_test_support::stores::RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (router, _, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "missing-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    let commit = |namespace_id: &NamespaceId| {
        let body = serde_json::json!({
            "commit_id": "create-missing",
            "operations": [{"kind": "create_directory", "path": "/missing"}],
        });
        let uri = format!("/v0/namespaces/{namespace_id}/commits");
        let router = router.clone();
        async move { send(&router, Method::POST, &uri, body.to_string()).await }
    };
    for index in 0..32 {
        let (status, bytes) = commit(&namespace_id(&format!("missing-{index}"))).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{bytes:?}");
        let error: loonfs_types::ErrorResponse = serde_json::from_slice(&bytes).expect("error");
        assert_eq!(error.code, ErrorCode::NamespaceNotFound.as_str());
    }
    wait_until_held(&namespaces, &[]).await;
    assert_eq!(
        store.count(OperationSelector::Put),
        0,
        "the claims put nothing"
    );

    let created = namespace_id("missing-0");
    let body = serde_json::json!({"namespace_id": created.as_str()}).to_string();
    let (status, bytes) = send(&router, Method::POST, "/v0/namespaces", body).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    let (status, bytes) = commit(&created).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert_eq!(namespaces.held_ids(), [created]);
}

/// Checks the race between a request that found its namespace missing and
/// a request that commits after the namespace's creation through the same
/// session. The first request keeps its handle until the second has
/// committed, and then ends. The session has a writer position by then, so
/// the end of the first request leaves it held, and the next commit claims
/// nothing. Two requests at once for a missing namespace both return
/// `namespace_not_found` and leave nothing.
#[tokio::test]
async fn a_request_that_found_its_namespace_missing_leaves_a_session_that_claimed_in_between() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(loonfs_test_support::stores::RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "race-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    let created = namespace_id("created-in-between");
    let first = crate::state::open_writer::<loonfs::Error>(
        &state.namespaces,
        &created,
        loonfs::Context::Service,
    )
    .await
    .expect("open");
    let error = first
        .create_directory("/first")
        .await
        .expect_err("the claim finds no namespace");
    assert_eq!(error.code(), ErrorCode::NamespaceNotFound);
    create_namespace(&state, &created).await;
    create_directory(&router, &created, "/second").await;
    // The second request has dropped its handle, so dropping the first
    // request's handle checks a session that no other caller has, and that
    // has the writer epoch of the second request's claim.
    drop(first);
    wait_until_held(&namespaces, std::slice::from_ref(&created)).await;
    store.reset();
    create_directory(&router, &created, "/third").await;
    assert_eq!(
        store.count(OperationSelector::PutCreateIfAbsent),
        1,
        "the commit puts its WAL object and claims nothing"
    );

    let missing = namespace_id("missing");
    let body = serde_json::json!({
        "commit_id": "c",
        "operations": [{"kind": "create_directory", "path": "/a"}],
    })
    .to_string();
    let uri = format!("/v0/namespaces/{missing}/commits");
    let (first, second) = tokio::join!(
        send(&router, Method::POST, &uri, body.clone()),
        send(&router, Method::POST, &uri, body),
    );
    for (status, bytes) in [first, second] {
        assert_eq!(status, StatusCode::NOT_FOUND, "{bytes:?}");
    }
    wait_until_held(&namespaces, &[created]).await;
}

/// Checks that a session that lost its writer position (here through the
/// runtime's test hook) and kept its writer epoch stays held when a request that
/// publishes nothing ends, so the next commit reloads the position under
/// the epoch and puts no claim manifest and no fence.
#[tokio::test]
async fn a_session_that_kept_its_epoch_without_a_position_stays_held() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(loonfs_test_support::stores::RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "kept-epoch-host"),
        options_with_store(store.clone()),
    )
    .await
    .expect("app");
    let source = namespace_id("source");
    create_namespace(&state, &source).await;
    create_directory(&router, &source, "/first").await;
    loonfs::test_support::drop_namespace_view(&state.runtime, &source).await;
    let session = |namespace_id: &NamespaceId| {
        let entry = namespaces.entry(namespace_id).expect("held entry");
        let held = entry.lock().expect("entry");
        (
            held.handle.has_current_writer_position(),
            held.handle.has_writer_epoch(),
        )
    };
    assert_eq!(
        session(&source),
        (false, true),
        "the fork drops the position"
    );

    let uri = format!("/v0/namespaces/{source}/uploads");
    let body = serde_json::json!({"mode": "service_proxied"}).to_string();
    let (status, bytes) = send(&router, Method::POST, &uri, body).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    assert_eq!(session(&source), (false, true), "the upload leaves it held");

    store.reset();
    create_directory(&router, &source, "/second").await;
    let puts: Vec<_> = loonfs_test_support::stores::request_lines(&store.take())
        .into_iter()
        .filter(|line| line.starts_with("put "))
        .collect();
    assert_eq!(puts, ["put source WalObject 00000000000000000003"]);
}

/// Starts `request` on `router` in a task, waits until `blocking` stops the
/// request's next store call that it blocks, drops the request, and then
/// lets the call go and the runtime drain, so the request ends without
/// returning.
async fn drop_request_while_blocked(
    router: &axum::Router,
    state: &HttpState,
    blocking: &BlockingStore<LocalFsStore>,
    request: axum::http::Request<axum::body::Body>,
) {
    blocking.block_next();
    let task = tokio::spawn({
        let router = router.clone();
        async move { fixtures::send(&router, request).await }
    });
    blocking.wait_until_blocked().await;
    task.abort();
    assert!(task
        .await
        .expect_err("the request is dropped")
        .is_cancelled());
    blocking.release();
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), state.runtime.drain())
        .await
        .expect("the drain ends")
        .expect("drain");
}

/// Builds a request with the test actor, in the service context.
fn writer_request(method: &str, uri: &str, body: &str) -> axum::http::Request<axum::body::Body> {
    fixtures::request(
        method,
        uri,
        Some(body),
        &[("Loonfs-Actor", "namespace-writers")],
    )
}

/// Checks that a request for a namespace that doesn't exist and that is
/// dropped while its first store read waits (a commit, and a streamed
/// upload) leaves no session in the table once the read ends and the
/// runtime drains, because dropping the request's handle starts the close.
/// Many requests for distinct missing names, each dropped at once, leave
/// nothing either.
#[tokio::test]
async fn a_dropped_request_for_a_missing_namespace_leaves_no_session_in_the_host() {
    let directory = tempdir().expect("tempdir");
    let missing = namespace_id("missing");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(loonfs_objectstore::keys::boundary(&missing)),
        OperationSelector::Read,
    ));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "dropped-request-host"),
        options_with_store(blocking.clone()),
    )
    .await
    .expect("app");
    let commit = r#"{"commit_id":"c","operations":[{"kind":"create_directory","path":"/a"}]}"#;
    let content = "/uploads/upl_2dhwp939xk9r7srv8t5cz5yw4c/content";
    for (method, suffix, body) in [("POST", "/commits", commit), ("PUT", content, "bytes")] {
        let uri = format!("/v0/namespaces/{missing}{suffix}");
        let request = writer_request(method, &uri, body);
        drop_request_while_blocked(&router, &state, &blocking, request).await;
        wait_until_held(&namespaces, &[]).await;
    }

    let dropped: Vec<_> = (0..16)
        .map(|index| {
            let uri = format!("/v0/namespaces/missing-{index}/commits");
            let request = writer_request("POST", &uri, commit);
            let router = router.clone();
            tokio::spawn(async move { fixtures::send(&router, request).await })
        })
        .collect();
    tokio::task::yield_now().await;
    for task in dropped {
        task.abort();
        // A request that ended before the abort returned its 404.
        if let Ok((status, _, bytes)) = task.await {
            assert_eq!(status, StatusCode::NOT_FOUND, "{bytes:?}");
        }
    }
    wait_until_held(&namespaces, &[]).await;
}

/// Checks that a commit to an existing namespace that is dropped while its
/// WAL put waits, after its session claimed the namespace, leaves the
/// session held, because the session has its writer epoch.
#[tokio::test]
async fn a_dropped_request_whose_session_claimed_leaves_the_session_held() {
    let directory = tempdir().expect("tempdir");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::family(loonfs_objectstore::layout::DurableObjectFamily::WalObject),
        OperationSelector::PutCreateIfAbsent,
    ));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "dropped-claimed-host"),
        options_with_store(blocking.clone()),
    )
    .await
    .expect("app");
    let namespace_id = namespace_id("claimed");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let commit = r#"{"commit_id":"d","operations":[{"kind":"create_directory","path":"/d"}]}"#;
    drop_request_while_blocked(
        &router,
        &state,
        &blocking,
        writer_request("POST", &uri, commit),
    )
    .await;
    wait_until_held(&namespaces, std::slice::from_ref(&namespace_id)).await;
    create_directory(&router, &namespace_id, "/after").await;
}

/// The writer routes of [`every_writer_route_returns_the_error_of_an_inactive_namespace`]:
/// a label, the method, the path after the namespace's path, and the body.
fn writer_routes(source: &NamespaceId) -> Vec<(&'static str, Method, String, String)> {
    let upload = "/uploads/upl_2dhwp939xk9r7srv8t5cz5yw4c";
    let snapshot = "/snapshots/snp_0000000000000tfy68ekkbj6bx";
    let merge = format!(r#"{{"source_namespace_id":"{source}","commit_id":"merge"}}"#);
    let commit = |path: &str| {
        format!(
            r#"{{"commit_id":"c","operations":[{{"kind":"create_directory","path":"{path}"}}]}}"#
        )
    };
    let job = |kind: &str| format!(r#"{{"kind":"{kind}"}}"#);
    let routes = [
        ("merge", Method::POST, "/merges".into(), merge.clone()),
        ("replay", Method::POST, "/replays".into(), merge),
        ("snapshot", Method::POST, "/snapshots".into(), String::new()),
        (
            "extend",
            Method::POST,
            format!("{snapshot}/extend"),
            r#"{"ttl_ms":10000}"#.into(),
        ),
        (
            "delete snapshot",
            Method::DELETE,
            snapshot.into(),
            String::new(),
        ),
        ("commit", Method::POST, "/commits".into(), commit("/a")),
        ("root commit", Method::POST, "/commits".into(), commit("/")),
        (
            "upload",
            Method::POST,
            "/uploads".into(),
            r#"{"mode":"service_proxied"}"#.into(),
        ),
        (
            "content",
            Method::PUT,
            format!("{upload}/content"),
            "bytes".into(),
        ),
        (
            "sign parts",
            Method::POST,
            format!("{upload}/parts"),
            r#"{"parts":[]}"#.into(),
        ),
        (
            "complete",
            Method::POST,
            format!("{upload}/complete"),
            r#"{"mode":"service_proxied"}"#.into(),
        ),
        (
            "abort",
            Method::POST,
            format!("{upload}/abort"),
            String::new(),
        ),
        ("get upload", Method::GET, upload.into(), String::new()),
        (
            "enable grep",
            Method::POST,
            "/maintenance/grep/index/enable".into(),
            String::new(),
        ),
        (
            "disable grep",
            Method::POST,
            "/maintenance/grep/index/disable".into(),
            String::new(),
        ),
        (
            "metadata",
            Method::POST,
            "/maintenance/jobs".into(),
            job("metadata"),
        ),
        (
            "retention",
            Method::POST,
            "/maintenance/jobs".into(),
            job("retention"),
        ),
        (
            "window",
            Method::POST,
            "/maintenance/jobs".into(),
            job("retention_window"),
        ),
        // Last, because it removes the initializing namespace.
        ("delete", Method::DELETE, String::new(), String::new()),
    ];
    routes.into()
}

/// A multipart issuer for a test whose part requests all fail before they
/// sign anything.
#[derive(Debug)]
struct UnusedPartIssuer;

#[async_trait]
impl loonfs_objectstore::presign::DirectMultipartIssuer for UnusedPartIssuer {
    async fn presign_multipart_part(
        &self,
        _request: loonfs_objectstore::presign::PresignedPartRequest<'_>,
        _now: std::time::SystemTime,
    ) -> Result<loonfs_objectstore::presign::PresignedUrl, ObjectStoreError> {
        panic!("a part request for an inactive namespace signs nothing")
    }
}

/// Checks the error of every route that opens a writer session through the
/// host's table, for a namespace that doesn't exist, a deleted namespace,
/// and a namespace whose creation stopped after its first manifest. The
/// open reads nothing, so each error comes from the request's own first
/// read or from its claim, and no request leaves a session in the table,
/// because none of them claims. A deletion removes an initializing
/// namespace, and an abort and a snapshot deletion still run after the
/// namespace is deleted.
#[tokio::test]
async fn every_writer_route_returns_the_error_of_an_inactive_namespace() {
    let directory = tempdir().expect("tempdir");
    let failing = Arc::new(FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::new(|key| key.starts_with("pools/") && key.contains("/members/")),
        OperationSelector::Put,
        InjectedError::Transport("member entry".into()),
    ));
    // A multipart issuer lets the part signing route reach its open.
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "writer-routes-host"),
        TestAppOptions {
            direct_transfers: Some(loonfs_objectstore::presign::DirectTransferIssuers {
                get: super::direct_download::LoopbackIssuer::at("http://objects"),
                put: None,
                multipart: Some(Arc::new(UnusedPartIssuer)),
            }),
            ..options_with_store(failing.clone())
        },
    )
    .await
    .expect("app");
    let source = namespace_id("source");
    let names = ["missing", "deleted", "initializing"].map(namespace_id);
    let [_, deleted, initializing] = &names;
    for namespace_id in [&source, deleted] {
        create_namespace(&state, namespace_id).await;
    }
    let uri = format!("/v0/namespaces/{deleted}");
    assert_eq!(
        send(&router, Method::DELETE, &uri, String::new()).await.0,
        StatusCode::OK
    );
    failing.fail_all();
    state
        .runtime
        .create_namespace(initializing)
        .await
        .expect_err("the member entry write fails");
    failing.clear();
    let mut answers = Vec::new();
    for (label, method, suffix, body) in writer_routes(&source) {
        let mut answer = label.to_owned();
        for namespace_id in &names {
            let uri = match suffix.strip_prefix("/maintenance") {
                Some(suffix) => format!("/v0/maintenance/namespaces/{namespace_id}{suffix}"),
                None => format!("/v0/namespaces/{namespace_id}{suffix}"),
            };
            let (status, bytes) = send(&router, method.clone(), &uri, body.clone()).await;
            let code = serde_json::from_slice::<loonfs_types::ErrorResponse>(&bytes)
                .map_or_else(|_| "ok".to_owned(), |error| error.code);
            answer.push_str(&format!(", {} {code}", status.as_u16()));
        }
        wait_until_held(&namespaces, &[]).await;
        answers.push(answer);
    }
    assert_eq!(
        answers,
        [
            "merge, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "replay, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "snapshot, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "extend, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "delete snapshot, 404 namespace_not_found, 200 ok, 404 namespace_not_found",
            "commit, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "root commit, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "upload, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "content, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "sign parts, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "complete, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "abort, 404 namespace_not_found, 404 upload_not_found, 404 namespace_not_found",
            "get upload, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "enable grep, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "disable grep, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "metadata, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "retention, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "window, 404 namespace_not_found, 410 namespace_deleted, 404 namespace_not_found",
            "delete, 404 namespace_not_found, 410 namespace_deleted, 200 ok",
        ]
    );
}

/// Checks that an upload, here one that the deployment refuses, opens no
/// writer session, so it leaves none in the table.
#[tokio::test]
async fn a_rejected_upload_for_an_existing_namespace_leaves_no_writer_session() {
    let (_directory, router, state, namespaces) = host("existing-upload-host").await;
    let existing = namespace_id("existing");
    create_namespace(&state, &existing).await;

    // The local-storage fixture cannot presign, so it refuses `direct_put`.
    assert_eq!(
        create_direct_put_upload(&router, &existing).await,
        (
            StatusCode::NOT_IMPLEMENTED,
            ErrorCode::NotSupported.as_str().to_owned()
        )
    );

    wait_until_held(&namespaces, &[]).await;
}

/// Checks that every open of a namespace whose session another host fenced
/// returns the fenced session, that the table keeps that session and claims
/// nothing, and that the sessions of other namespaces stay open.
#[tokio::test]
async fn opens_return_a_fenced_session_and_keep_other_sessions() {
    let (directory, router, state, namespaces) = host("fenced-host").await;
    let (_, other, _) = test_app_with_sessions(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let fenced = namespace_id("fenced");
    let kept = namespace_id("kept");
    for namespace_id in [&fenced, &kept] {
        create_namespace(&state, namespace_id).await;
        create_directory(&router, namespace_id, "/first").await;
    }
    let old = state.namespaces.open(&fenced).await.expect("old session");
    let kept_handle = state.namespaces.open(&kept).await.expect("kept session");
    let winner = other.namespaces.open(&fenced).await.expect("winner");
    winner.create_directory("/winner").await.expect("take over");
    let winning_epoch = writer_epoch(&state, &fenced).await;
    let errors = futures::future::join_all((0..4).map(|index| {
        let old = old.clone();
        async move {
            old.create_directory(&format!("/refused-{index}"))
                .await
                .expect_err("old session is fenced")
        }
    }))
    .await;
    for error in &errors {
        assert_eq!(error.code(), ErrorCode::WriterFenced);
        let response = ApiResponseError::runtime(error.clone()).into_response();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }
    assert_eq!(writer_epoch(&state, &fenced).await, winning_epoch);
    assert_eq!(old.session_status(), NamespaceSessionStatus::Fenced);

    let opened = futures::future::join_all((0..4).map(|_| state.namespaces.open(&fenced))).await;
    for handle in &opened {
        let handle = handle.as_ref().expect("the fenced session");
        assert_eq!(handle.session_status(), NamespaceSessionStatus::Fenced);
    }
    assert_eq!(namespaces.held_ids(), [fenced.clone(), kept.clone()]);
    assert_eq!(writer_epoch(&state, &fenced).await, winning_epoch);

    create_directory(&router, &kept, "/still-kept").await;
    let held = state
        .namespaces
        .open(&kept)
        .await
        .expect("held other namespace");
    assert_eq!(held.last_published_seq(), kept_handle.last_published_seq());

    winner
        .create_directory("/still-the-writer")
        .await
        .expect("the winner still writes the namespace");
    assert_eq!(writer_epoch(&state, &fenced).await, winning_epoch);
}

/// Checks that requests that find their session fenced while the session's
/// fold is still running return `writer_fenced` without waiting for the
/// fold, and that the host keeps the fenced session and claims nothing.
#[tokio::test]
async fn requests_that_find_their_session_fenced_during_a_fold_return_writer_fenced() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("ending");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    // The claim's fence and the first directory leave two WAL objects, so
    // the third, the put's, starts the session's fold.
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "ending-host"),
        TestAppOptions {
            session_fold_at_wal_objects: NonZeroU64::new(3),
            ..options_with_store(blocking.clone())
        },
    )
    .await
    .expect("host");
    let (_, other) = test_app(
        test_options(directory.path(), "winning-host"),
        options_with_store(Arc::new(
            LocalFsStore::new(directory.path()).expect("other store"),
        )),
    )
    .await
    .expect("other host");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/first").await;
    let old = state
        .namespaces
        .open(&namespace_id)
        .await
        .expect("old handle");
    blocking.block_next();
    old.put_file("/fold", b"body").await.expect("start fold");
    blocking.wait_until_blocked().await;
    let winner = other.namespaces.open(&namespace_id).await.expect("winner");
    winner.create_directory("/winner").await.expect("take over");
    let winning_epoch = writer_epoch(&state, &namespace_id).await;

    // Each request finds the fence and returns while the store still holds
    // the fold's manifest put.
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    for commit_id in ["during-the-fold", "after-the-fence"] {
        let body = serde_json::json!({
            "commit_id": commit_id,
            "operations": [{"kind": "create_directory", "path": format!("/{commit_id}")}],
        })
        .to_string();
        let (status, bytes) = loonfs_test_support::clock::bounded(
            std::time::Duration::from_secs(10),
            send(&router, Method::POST, &uri, body),
        )
        .await
        .expect("the request doesn't wait for the fold");
        assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
        let error: loonfs_types::ErrorResponse = serde_json::from_slice(&bytes).expect("error");
        assert_eq!(error.code, ErrorCode::WriterFenced.as_str());
    }
    assert_eq!(old.session_status(), NamespaceSessionStatus::Fenced);

    blocking.release();
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
    assert_eq!(namespaces.held_ids(), std::slice::from_ref(&namespace_id));
}

#[tokio::test]
async fn an_idle_close_rechecks_the_seq_and_counts_subject_scoped_handles() {
    let directory = tempdir().expect("tempdir");
    let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
    let (_router, state) = test_app(
        test_options(directory.path(), "idle-close-host"),
        TestAppOptions {
            monotonic_timer: Some(timer.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    let namespace_id = namespace_id("idle-close-checks");
    create_namespace(&state, &namespace_id).await;
    let namespaces = Namespaces::<()>::new(state.runtime.clone());
    let handle = namespaces.open(&namespace_id).await.expect("open");
    let initial = handle.put_file("/first", b"first").await.expect("publish");
    let current = handle
        .put_file("/second", b"second")
        .await
        .expect("publish again");
    let scoped = handle.with_context(
        loonfs_types::Subject {
            principals: loonfs_types::PrincipalSet::new(std::collections::BTreeSet::from([
                loonfs_types::PrincipalId::parse("reader").expect("principal"),
            ]))
            .expect("principals"),
        }
        .into(),
    );
    drop(handle);
    timer.advance_ms(2);
    assert!(namespaces
        .close_if_idle(&namespace_id, Some(current.committed_seq), 1, |_| true)
        .await
        .expect("check scoped clone")
        .is_none());
    drop(scoped);
    assert!(namespaces
        .close_if_idle(&namespace_id, None, 1, |_| true)
        .await
        .expect("check a publish after observing no seq")
        .is_none());
    assert!(namespaces
        .close_if_idle(&namespace_id, Some(initial.committed_seq), 1, |_| true)
        .await
        .expect("check stale seq")
        .is_none());
    namespaces.mark_index_dirty(&namespace_id);
    assert!(namespaces
        .close_if_idle(&namespace_id, Some(current.committed_seq), 1, |held| !held
            .index_dirty)
        .await
        .expect("recheck quiet under the table lock")
        .is_none());
    let closed = namespaces
        .close_if_idle(&namespace_id, Some(current.committed_seq), 1, |_| true)
        .await
        .expect("close idle session")
        .expect("session closed");
    assert_eq!(closed.closed.map(|closed| closed.drained_commits), Some(0));
    assert!(namespaces.held_ids().is_empty());
}

/// Checks that an idle close keeps a session that another writer fenced
/// since the caller looked, as the scheduler's metadata step can find a
/// fence before its close step. The session stays in the table, so the
/// host's next write returns `writer_fenced` and claims nothing.
#[tokio::test]
async fn an_idle_close_keeps_a_session_that_another_writer_fenced() {
    let directory = tempdir().expect("tempdir");
    let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
    let (router, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "idle-close-host"),
        TestAppOptions {
            monotonic_timer: Some(timer.clone()),
            ..TestAppOptions::default()
        },
    )
    .await
    .expect("app");
    let (_, other) = test_app(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let namespace_id = namespace_id("fenced-before-the-close");
    create_namespace(&state, &namespace_id).await;
    let held = state.namespaces.open(&namespace_id).await.expect("open");
    let seq = held
        .create_directory("/first")
        .await
        .expect("publish")
        .committed_seq;
    other
        .namespaces
        .open(&namespace_id)
        .await
        .expect("winner")
        .create_directory("/winner")
        .await
        .expect("take over");
    let winning_epoch = writer_epoch(&state, &namespace_id).await;
    // The caller saw an open session, and its own fold then finds the fence.
    let error = held.fold_wal().await.expect_err("the fold is fenced");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
    drop(held);
    timer.advance_ms(2);
    assert_eq!(
        namespaces
            .close_if_idle(&namespace_id, Some(seq), 1, |_| true)
            .await
            .expect("idle close"),
        None
    );
    assert_eq!(namespaces.held_ids(), std::slice::from_ref(&namespace_id));
    let uri = format!("/v0/namespaces/{namespace_id}/commits");
    let commit = r#"{"commit_id":"c","operations":[{"kind":"create_directory","path":"/c"}]}"#;
    let (status, bytes) = send(&router, Method::POST, &uri, commit.to_owned()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{bytes:?}");
    assert_eq!(writer_epoch(&state, &namespace_id).await, winning_epoch);
}

#[tokio::test]
async fn a_close_only_delays_opens_of_its_namespace_even_if_cancelled() {
    for (idle, cancel) in [(false, false), (false, true), (true, false), (true, true)] {
        let directory = tempdir().expect("tempdir");
        let other = namespace_id("other");
        let namespace_id = namespace_id("closing");
        let store = Arc::new(BlockingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ));
        let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
        // The claim's fence and the first directory leave two WAL objects,
        // so the third, the put's, starts the session's fold.
        let (_, state, namespaces) = test_app_with_sessions(
            test_options(directory.path(), "closing-host"),
            TestAppOptions {
                monotonic_timer: Some(timer.clone()),
                session_fold_at_wal_objects: NonZeroU64::new(3),
                ..options_with_store(store.clone())
            },
        )
        .await
        .expect("host");
        create_namespace(&state, &namespace_id).await;
        create_namespace(&state, &other).await;
        let old = state.namespaces.open(&namespace_id).await.expect("open");
        old.create_directory("/first").await.expect("first publish");
        let epoch = writer_epoch(&state, &namespace_id).await;
        store.block_next();
        old.put_file("/fold", b"body").await.expect("publish");
        store.wait_until_blocked().await;
        let seq = old.last_published_seq();
        let old_entry = namespaces.entry(&namespace_id).expect("held entry");
        drop(old);
        timer.advance_ms(2);
        let mut closing = Box::pin(async {
            if idle {
                namespaces
                    .close_if_idle(&namespace_id, seq, 1, |_| true)
                    .await
                    .map(|closed| closed.is_some())
            } else {
                namespaces
                    .close(&namespace_id)
                    .await
                    .map(|report| report.is_some())
            }
        });
        assert!(futures::poll!(closing.as_mut()).is_pending());
        let mut opening = Box::pin(state.namespaces.open(&namespace_id));
        assert!(futures::poll!(opening.as_mut()).is_pending());
        let mut also_opening = Box::pin(state.namespaces.open(&namespace_id));
        assert!(futures::poll!(also_opening.as_mut()).is_pending());
        let other_handle = loonfs_test_support::clock::bounded(
            std::time::Duration::from_secs(5),
            state.namespaces.open(&other),
        )
        .await
        .expect("another namespace opens while the drain is parked")
        .expect("open other namespace");
        assert_matches!(
            futures::poll!(Box::pin(state.namespaces.open(&other))),
            std::task::Poll::Ready(Ok(_))
        );
        other_handle
            .create_directory("/during-close")
            .await
            .expect("publish while the other namespace drains");
        assert!(futures::poll!(closing.as_mut()).is_pending());
        assert!(futures::poll!(opening.as_mut()).is_pending());
        let fresh = if cancel {
            drop(closing);
            assert!(futures::poll!(opening.as_mut()).is_pending());
            store.release();
            opening.await.expect("open waits without an error")
        } else {
            store.release();
            let fresh = opening.await.expect("open finishes the drain");
            assert!(closing.await.expect("close"), "the close ended the session");
            fresh
        };
        assert_eq!(fresh.last_published_seq(), None);
        assert_eq!(
            old_entry.lock().expect("entry").handle.session_status(),
            NamespaceSessionStatus::Closed
        );
        fresh
            .create_directory("/fresh")
            .await
            .expect("publish with fresh session");
        assert_eq!(writer_epoch(&state, &namespace_id).await, epoch + 1);
        let also_fresh = also_opening.await.expect("all waiting opens finish");
        assert_eq!(also_fresh.last_published_seq(), fresh.last_published_seq());
        state.runtime.shutdown().await.expect("shutdown");
    }
}

#[tokio::test]
async fn a_close_refuses_held_handles_drains_admitted_commits_and_makes_a_waiting_open_start_a_new_session(
) {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("closed");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::family(loonfs_objectstore::layout::DurableObjectFamily::WalObject),
        OperationSelector::PutCreateIfAbsent,
    ));
    let (_, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "closing-host"),
        options_with_store(blocking.clone()),
    )
    .await
    .expect("host");
    create_namespace(&state, &namespace_id).await;
    let held = state.namespaces.open(&namespace_id).await.expect("open");
    held.create_directory("/first")
        .await
        .expect("claim and commit");
    let epoch = writer_epoch(&state, &namespace_id).await;
    blocking.block_next();
    let admitted = tokio::spawn({
        let held = held.clone();
        async move { held.create_directory("/drained").await }
    });
    blocking.wait_until_blocked().await;

    let mut closing = Box::pin(namespaces.close(&namespace_id));
    assert!(futures::poll!(closing.as_mut()).is_pending());
    wait_until_closed(&held).await;
    let error = held
        .create_directory("/refused")
        .await
        .expect_err("a held handle during the close");
    assert_eq!(error.code(), ErrorCode::WriterSessionClosed);
    let mut opening = Box::pin(state.namespaces.open(&namespace_id));
    assert!(futures::poll!(opening.as_mut()).is_pending());

    blocking.release();
    assert_eq!(
        closing.await.expect("close"),
        Some(CloseNamespaceReport {
            closed: Some(ClosedSession {
                drained_commits: 1,
                tail_folded: true,
            }),
            fenced: false,
        })
    );
    admitted
        .await
        .expect("join the admitted commit")
        .expect("the drain publishes the admitted commit");
    let fresh = opening.await.expect("the waiting open");
    assert_eq!(fresh.session_status(), NamespaceSessionStatus::Open);
    assert_eq!(fresh.last_published_seq(), None, "a new session");
    assert_eq!(writer_epoch(&state, &namespace_id).await, epoch);
    fresh
        .create_directory("/after")
        .await
        .expect("the new session commits");
    assert_eq!(
        writer_epoch(&state, &namespace_id).await,
        epoch + 1,
        "the new session's first commit claims the namespace back"
    );
}

/// Checks that a close of a namespace that the host never opened changes
/// nothing, and that a close of a fenced session drops it without a claim,
/// so that the next open starts a new session.
#[tokio::test]
async fn a_close_without_an_open_session_claims_nothing_and_drops_a_fenced_session() {
    let (directory, router, state, namespaces) = host("fenced-close-host").await;
    let (_, other) = test_app(
        test_options(directory.path(), "winning-host"),
        TestAppOptions::default(),
    )
    .await
    .expect("other host");
    let never_opened = namespace_id("never-opened");
    let fenced = namespace_id("fenced");
    for namespace_id in [&never_opened, &fenced] {
        create_namespace(&state, namespace_id).await;
    }
    create_directory(&router, &fenced, "/first").await;
    let old = state.namespaces.open(&fenced).await.expect("old session");
    other
        .namespaces
        .open(&fenced)
        .await
        .expect("winner")
        .create_directory("/winner")
        .await
        .expect("take over");
    old.create_directory("/refused")
        .await
        .expect_err("the old session is fenced");
    assert_eq!(old.session_status(), NamespaceSessionStatus::Fenced);
    let winning_epoch = writer_epoch(&state, &fenced).await;

    for namespace_id in [&never_opened, &fenced, &fenced] {
        assert_eq!(namespaces.close(namespace_id).await.expect("close"), None);
    }
    assert!(namespaces.held_ids().is_empty(), "the fenced entry is gone");
    assert_eq!(writer_epoch(&state, &fenced).await, winning_epoch);
    let replacement = state.namespaces.open(&fenced).await.expect("replacement");
    assert_eq!(replacement.session_status(), NamespaceSessionStatus::Open);
}

/// Waits until the close that a test began has refused new work through
/// `handle`. The close runs in its own task, so it starts after the call
/// that began it returns.
pub(super) async fn wait_until_closed(handle: &loonfs::Namespace<Writable>) {
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while handle.session_status() != NamespaceSessionStatus::Closed {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the close refuses new work");
}

/// Starts a session's fold whose manifest put `blocking` keeps waiting, so a
/// close of the session waits for the fold. Returns the host's state and
/// table, the store, and the session's last published seq, with the
/// session's last open older than 1 ms on the table's clock.
async fn host_with_a_parked_fold(
    directory: &tempfile::TempDir,
    namespace_id: &NamespaceId,
) -> (
    HttpState,
    Arc<Namespaces<()>>,
    Arc<BlockingStore<LocalFsStore>>,
    Option<loonfs_types::CommitSeq>,
) {
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    let timer = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
    // The claim's fence and the first directory leave two WAL objects, so
    // the third, the put's, starts the session's fold.
    let (_, state, namespaces) = test_app_with_sessions(
        test_options(directory.path(), "parked-fold-host"),
        TestAppOptions {
            monotonic_timer: Some(timer.clone()),
            session_fold_at_wal_objects: NonZeroU64::new(3),
            ..options_with_store(blocking.clone())
        },
    )
    .await
    .expect("host");
    create_namespace(&state, namespace_id).await;
    let handle = state.namespaces.open(namespace_id).await.expect("open");
    handle
        .create_directory("/first")
        .await
        .expect("first publish");
    blocking.block_next();
    handle.put_file("/fold", b"body").await.expect("publish");
    blocking.wait_until_blocked().await;
    let seq = handle.last_published_seq();
    drop(handle);
    timer.advance_ms(2);
    (state, namespaces, blocking, seq)
}

/// Checks that a close that arrives while a close of the same session
/// runs joins that close and returns its report, whichever close began
/// first, and that an idle close that arrives during a close finds the
/// session held by the first close and does nothing. Each case ends
/// with one close and the entry gone.
#[tokio::test]
async fn a_second_close_during_a_close_of_the_session_shares_that_close() {
    for first_is_idle in [false, true] {
        let directory = tempdir().expect("tempdir");
        let namespace_id = namespace_id("shared-close");
        let (state, namespaces, blocking, seq) =
            host_with_a_parked_fold(&directory, &namespace_id).await;
        let mut first = Box::pin(async {
            if first_is_idle {
                namespaces
                    .close_if_idle(&namespace_id, seq, 1, |_| true)
                    .await
            } else {
                namespaces.close(&namespace_id).await
            }
        });
        assert!(futures::poll!(first.as_mut()).is_pending());
        let mut joining = Box::pin(namespaces.close(&namespace_id));
        assert!(futures::poll!(joining.as_mut()).is_pending());
        assert_eq!(
            namespaces
                .close_if_idle(&namespace_id, seq, 1, |_| true)
                .await
                .expect("an idle close during the close"),
            None,
            "the running close keeps a clone of the handle"
        );

        blocking.release();
        let report = first.await.expect("the first close");
        assert_eq!(
            report,
            Some(CloseNamespaceReport {
                closed: Some(ClosedSession {
                    drained_commits: 0,
                    tail_folded: true,
                }),
                fenced: false,
            })
        );
        assert_eq!(joining.await.expect("the joining close"), report);
        assert!(
            namespaces.held_ids().is_empty(),
            "first is idle: {first_is_idle}"
        );
        state.runtime.shutdown().await.expect("shutdown");
    }
}

/// Checks that a close of a session that never claimed the namespace,
/// and of one whose tail has no commit, sends no store request: no put, and
/// no claim. The first has no position, so the close can't show that the
/// tail is folded.
#[tokio::test]
async fn a_close_of_a_session_without_a_commit_to_fold_sends_no_store_request() {
    for claimed in [false, true] {
        let directory = tempdir().expect("tempdir");
        let store = Arc::new(loonfs_test_support::stores::RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ));
        let (_, state, namespaces) = test_app_with_sessions(
            test_options(directory.path(), "quiet-close-host"),
            options_with_store(store.clone()),
        )
        .await
        .expect("host");
        let namespace_id = namespace_id("quiet-close");
        create_namespace(&state, &namespace_id).await;
        let handle = state.namespaces.open(&namespace_id).await.expect("open");
        if claimed {
            handle
                .create_directory("/first")
                .await
                .expect("claim and commit");
            handle.fold_wal().await.expect("fold the commit");
        }
        drop(handle);
        store.reset();
        assert_eq!(
            namespaces.close(&namespace_id).await.expect("close"),
            Some(CloseNamespaceReport {
                closed: Some(ClosedSession {
                    drained_commits: 0,
                    tail_folded: claimed,
                }),
                fenced: false,
            }),
            "claimed: {claimed}"
        );
        assert!(
            store.take().is_empty(),
            "claimed: {claimed}, a close sends no request"
        );
        state.runtime.shutdown().await.expect("shutdown");
    }
}
