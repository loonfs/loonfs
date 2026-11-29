//! The release route: its responses, and the store requests of the next
//! server's first commit after a release.

use super::namespaces::{create_directory, create_namespace, writer_epoch};
use super::*;
use loonfs_test_support::stores::{request_lines, RecordingStore};

async fn release(router: &axum::Router, namespace_id: &NamespaceId) -> serde_json::Value {
    let uri = format!("/v0/maintenance/namespaces/{namespace_id}/release");
    let (status, _, bytes) = fixtures::send(router, request("POST", &uri, None, &[])).await;
    assert_eq!(status, StatusCode::OK, "{bytes:?}");
    serde_json::from_slice(&bytes).expect("release response")
}

/// Checks that a release of the server's open session returns `released`
/// and claims nothing, and that a release of a namespace without an open
/// session on the server returns `not_writer`: one the server never opened,
/// one that doesn't exist, one whose session another writer fenced, and one
/// that the server has just released.
#[tokio::test]
async fn a_release_returns_released_for_an_open_session_and_not_writer_otherwise() {
    let directory = tempdir().expect("tempdir");
    let store =
        || -> SharedObjectStore { Arc::new(LocalFsStore::new(directory.path()).expect("store")) };
    let (router, state) = test_app(
        test_options(directory.path(), "releasing-host"),
        options_with_store(store()),
    )
    .await
    .expect("host");
    let (other, _) = test_app(
        test_options(directory.path(), "winning-host"),
        options_with_store(store()),
    )
    .await
    .expect("other host");
    let released = namespace_id("released");
    let fenced = namespace_id("fenced");
    let never_opened = namespace_id("never-opened");
    for namespace_id in [&released, &fenced, &never_opened] {
        create_namespace(&state, namespace_id).await;
    }
    for namespace_id in [&released, &fenced] {
        create_directory(&router, namespace_id, "/first").await;
    }
    let epoch = writer_epoch(&state, &released).await;
    create_directory(&other, &fenced, "/winner").await;
    let old = state.namespaces.open(&fenced).await.expect("old session");
    old.create_directory("/refused", &loonfs_test_support::test_actor())
        .await
        .expect_err("the old session is fenced");

    assert_eq!(
        release(&router, &released).await,
        serde_json::json!({
            "namespace_id": "released",
            "outcome": "released",
            "drained_commits": 0,
            "tail_folded": true,
        })
    );
    assert_eq!(writer_epoch(&state, &released).await, epoch, "no claim");
    let missing = namespace_id("missing");
    for namespace_id in [&released, &fenced, &never_opened, &missing] {
        assert_eq!(
            release(&router, namespace_id).await,
            serde_json::json!({"namespace_id": namespace_id, "outcome": "not_writer"}),
        );
    }

    let uri = format!("/v0/maintenance/namespaces/{released}/release");
    let (status, _, bytes) = fixtures::send(&router, request("POST", &uri, Some("{}"), &[])).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{bytes:?}");
}

/// Checks that a release whose fold can't put its manifest still returns
/// `released`, reports the tail unfolded, and claims nothing, so the next
/// writer replays the tail that the release left.
#[tokio::test]
async fn a_release_whose_fold_fails_returns_released_with_the_tail_unfolded() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("unfolded-release");
    let failing = Arc::new(loonfs_test_support::stores::FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        loonfs_test_support::stores::OperationSelector::PutCreateIfAbsent,
        loonfs_test_support::stores::InjectedError::Transport("manifest puts refused".to_owned()),
    ));
    let (router, state) = test_app(
        test_options(directory.path(), "unfolded-release-host"),
        options_with_store(failing.clone()),
    )
    .await
    .expect("host");
    create_namespace(&state, &namespace_id).await;
    create_directory(&router, &namespace_id, "/unfolded").await;
    let epoch = writer_epoch(&state, &namespace_id).await;

    failing.fail_all();
    assert_eq!(
        release(&router, &namespace_id).await,
        serde_json::json!({
            "namespace_id": "unfolded-release",
            "outcome": "released",
            "drained_commits": 0,
            "tail_folded": false,
        })
    );
    failing.clear();
    assert_eq!(writer_epoch(&state, &namespace_id).await, epoch, "no claim");
}

/// Pins the store requests of the first commit that a second server sends
/// after the first server released the namespace: the existence check of
/// the second server's open, the claim, and the commit's put. The release
/// folded the first server's tail, so the existence check and the claim's
/// discovery each read one missing WAL number, and the commit sends 14
/// reads and 3 puts.
#[tokio::test]
async fn the_next_servers_first_commit_after_a_release_sends_these_requests_in_order() {
    let directory = tempdir().expect("tempdir");
    let (first, state) = test_app(
        test_options(directory.path(), "first-host"),
        options_with_store(Arc::new(
            LocalFsStore::new(directory.path()).expect("store"),
        )),
    )
    .await
    .expect("first host");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (second, _) = test_app(
        test_options(directory.path(), "second-host"),
        options_with_store(recording.clone()),
    )
    .await
    .expect("second host");
    let namespace_id = namespace_id("moved");
    create_namespace(&state, &namespace_id).await;
    create_directory(&first, &namespace_id, "/first").await;
    create_directory(&first, &namespace_id, "/second").await;
    assert_eq!(release(&first, &namespace_id).await["outcome"], "released");

    recording.reset();
    create_directory(&second, &namespace_id, "/moved").await;
    // The first server's fence and two commits are WAL objects 1 to 3, and
    // the release folded them into manifest 4, so each read of the tail
    // finds WAL 4 missing in its first window.
    let expected = [
        // The open's existence check reads the head, which reads the tail,
        // and confirms it with a successor HEAD and a boundary read.
        "get moved Boundary",
        "list namespaces/moved/manifests/",
        "get moved MetadataManifest 00000000000000000004",
        "get moved Boundary",
        "get moved WalObject 00000000000000000004",
        "head moved MetadataManifest 00000000000000000005",
        "get moved Boundary",
        // The claim finds the newest manifest, puts claim manifest 5, reads
        // the tail again, and puts its fence at WAL 4.
        "get moved Boundary",
        "list namespaces/moved/manifests/",
        "get moved Boundary",
        "put moved MetadataManifest 00000000000000000005",
        "get moved Boundary",
        "get moved WalObject 00000000000000000004",
        "put moved WalObject 00000000000000000004",
        // The check after the fence, and the commit's put.
        "head moved MetadataManifest 00000000000000000006",
        "get moved Boundary",
        "put moved WalObject 00000000000000000005",
    ];
    assert_eq!(request_lines(&recording.take()), expected);
}
