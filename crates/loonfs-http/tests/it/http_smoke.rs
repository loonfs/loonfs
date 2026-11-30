//! Basic end-to-end HTTP namespace and file flows.

use crate::common::http_split_support::*;
use crate::common::{app, start_server};
use loonfs::publish::{
    MAX_COMMIT_CONTENT_TOKENS, MAX_COMMIT_MESSAGE_BYTES, MAX_COMMIT_OPERATIONS,
    MAX_COMMIT_PRECONDITIONS,
};
use loonfs_client::{ClientError, NamespacePath, PutFileOptions};
use loonfs_http::{DEFAULT_MAX_CONCURRENT_DOWNLOADS, DEFAULT_MAX_CONCURRENT_UPLOADS};
use loonfs_test_support::ids::namespace_id;
use loonfs_types::{
    CommitId, CommitSeq, DestinationBehavior, EntryInodeKind, API_GROUP_FILESYSTEM_V0,
    API_GROUP_MAINTENANCE_V0, API_GROUP_QUERY_V0, DEFAULT_PAGE_LIMIT,
    LIMIT_COMMIT_MAX_CONTENT_TOKENS, LIMIT_COMMIT_MAX_MESSAGE_BYTES, LIMIT_COMMIT_MAX_OPERATIONS,
    LIMIT_COMMIT_MAX_PRECONDITIONS, LIMIT_COMMIT_MAX_REQUEST_BODY_BYTES,
    LIMIT_DOWNLOAD_SERVICE_PROXIED_MAX_CONCURRENT_REQUESTS,
    LIMIT_DOWNLOAD_SERVICE_PROXIED_MAX_CONTENT_BYTES, LIMIT_PAGINATION_DEFAULT_LIMIT,
    LIMIT_PAGINATION_MAX_LIMIT, LIMIT_UPLOAD_COMPLETE_MAX_REQUEST_BODY_BYTES,
    LIMIT_UPLOAD_DIRECT_PUT_MAX_CONTENT_BYTES,
    LIMIT_UPLOAD_SERVICE_PROXIED_MAX_CONCURRENT_REQUESTS,
    LIMIT_UPLOAD_SERVICE_PROXIED_MAX_CONTENT_BYTES, MAX_PAGE_LIMIT,
};
use tempfile::tempdir;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_namespace_blocks_operations() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-smoke",
    ))
    .await;

    let namespace = namespace_id("doomed");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("doomed", "/note.txt").expect("parse path");
    harness
        .client
        .put_file_with_options(&target, b"last words", &replace_file_options())
        .await
        .expect("write file");

    // A stale precondition refuses the delete and deletes nothing.
    let stale = harness
        .client
        .delete_namespace_with_options(
            &namespace,
            &loonfs_client::DeleteNamespaceOptions {
                expected_head_seq: Some(CommitSeq(0)),
            },
        )
        .await
        .expect_err("stale precondition");
    match stale {
        ClientError::Api {
            status, response, ..
        } => {
            assert_eq!(status, 409);
            assert_eq!(response.code, "stale_head");
            // The rejection reports both sequences, so a caller that still
            // means to delete knows what to retry against without parsing
            // anything: in words for a person, typed for a program.
            assert_eq!(response.message, "expected head sequence 0, found 1");
            let details = response
                .details
                .expect("a stale precondition carries its sequences");
            assert_eq!(details.expected_head_seq, Some(CommitSeq(0)));
            assert_eq!(details.actual_head_seq, Some(CommitSeq(1)));
        }
        other => panic!("expected stale_head, got {other:?}"),
    }
    harness
        .client
        .get_namespace(&namespace)
        .await
        .expect("still alive after failed precondition");

    let response = harness
        .client
        .delete_namespace(&namespace)
        .await
        .expect("delete namespace");
    assert_eq!(response.namespace_id.as_str(), "doomed");
    assert_eq!(response.head_seq, CommitSeq(1));

    // Status is 410, reads fail, and repeat deletes report deleted.
    let status = harness
        .client
        .get_namespace(&namespace)
        .await
        .expect_err("deleted namespace has no status");
    match status {
        ClientError::Api {
            status, response, ..
        } => {
            assert_eq!(status, 410);
            assert_eq!(response.code, "namespace_deleted");
        }
        other => panic!("expected namespace_deleted, got {other:?}"),
    }
    let read = harness
        .client
        .read_file(&target)
        .await
        .expect_err("reads observe the deleted namespace");
    match read {
        ClientError::Api { response, .. } => assert_eq!(response.code, "namespace_deleted"),
        other => panic!("expected namespace_deleted, got {other:?}"),
    }
    let again = harness
        .client
        .delete_namespace(&namespace)
        .await
        .expect_err("repeat delete");
    match again {
        ClientError::Api {
            status, response, ..
        } => {
            assert_eq!(status, 410);
            assert_eq!(response.code, "namespace_deleted");
        }
        other => panic!("expected namespace_deleted, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn capabilities_endpoint_advertises_capabilities() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-smoke",
    ))
    .await;

    let capabilities = harness
        .client
        .get_capabilities()
        .await
        .expect("fetch capabilities");
    assert_eq!(capabilities.protocol_version, "v0");
    assert_eq!(
        capabilities.api_groups,
        vec![
            API_GROUP_FILESYSTEM_V0.to_owned(),
            API_GROUP_MAINTENANCE_V0.to_owned(),
            API_GROUP_QUERY_V0.to_owned(),
        ]
    );
    capabilities
        .validate()
        .expect("the capability document is well formed");
    assert!(!capabilities.supports("filesystem.namespaces.list"));
    // A local-filesystem deployment presigns nothing, so none of the three
    // transfer capabilities is advertised.
    assert!(!capabilities.supports("filesystem.uploads.direct_put"));
    assert!(!capabilities.supports("filesystem.uploads.direct_multipart"));
    assert!(!capabilities.supports("filesystem.downloads.direct_get"));
    assert!(
        !capabilities
            .limits
            .contains_key(LIMIT_UPLOAD_DIRECT_PUT_MAX_CONTENT_BYTES),
        "a deployment that presigns no uploads advertises no direct-put ceiling"
    );
    assert_eq!(
        capabilities.limits.get(LIMIT_PAGINATION_DEFAULT_LIMIT),
        Some(&u64::from(DEFAULT_PAGE_LIMIT))
    );
    assert_eq!(
        capabilities.limits.get(LIMIT_PAGINATION_MAX_LIMIT),
        Some(&u64::from(MAX_PAGE_LIMIT))
    );
    // The two halves a client pre-validates a write against: what this
    // deployment will carry over the wire, and what the runtime will accept
    // as one commit. Both are advertised, so neither has to be discovered by
    // being rejected.
    let config = test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-smoke",
    );
    for (limit, expected) in [
        (
            LIMIT_UPLOAD_SERVICE_PROXIED_MAX_CONTENT_BYTES,
            config.max_upload_bytes,
        ),
        (
            LIMIT_UPLOAD_COMPLETE_MAX_REQUEST_BODY_BYTES,
            8 * 1024 * 1024,
        ),
        (LIMIT_COMMIT_MAX_REQUEST_BODY_BYTES, 2 * 1024 * 1024),
        (
            LIMIT_DOWNLOAD_SERVICE_PROXIED_MAX_CONTENT_BYTES,
            config.runtime.max_read_content_bytes,
        ),
        (
            LIMIT_UPLOAD_SERVICE_PROXIED_MAX_CONCURRENT_REQUESTS,
            DEFAULT_MAX_CONCURRENT_UPLOADS.get() as u64,
        ),
        (
            LIMIT_DOWNLOAD_SERVICE_PROXIED_MAX_CONCURRENT_REQUESTS,
            DEFAULT_MAX_CONCURRENT_DOWNLOADS.get() as u64,
        ),
        (LIMIT_COMMIT_MAX_OPERATIONS, MAX_COMMIT_OPERATIONS as u64),
        (
            LIMIT_COMMIT_MAX_PRECONDITIONS,
            MAX_COMMIT_PRECONDITIONS as u64,
        ),
        (
            LIMIT_COMMIT_MAX_CONTENT_TOKENS,
            MAX_COMMIT_CONTENT_TOKENS as u64,
        ),
        (
            LIMIT_COMMIT_MAX_MESSAGE_BYTES,
            MAX_COMMIT_MESSAGE_BYTES as u64,
        ),
    ] {
        assert_eq!(
            capabilities.limits.get(limit),
            Some(&expected),
            "`{limit}` is not advertised with the value this deployment enforces"
        );
    }

    let cached = harness
        .client
        .get_capabilities()
        .await
        .expect("cached capabilities");
    assert_eq!(cached, capabilities);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_round_trip_supports_namespace_create_and_file_read_write() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-test",
        "http-smoke",
    ))
    .await;

    let creator = loonfs_types::ActorId::parse("namespace-creator").expect("actor");
    let created = harness
        .client
        .with_actor(creator.clone())
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace");
    assert_eq!(created.namespace_id.as_str(), "demo");
    assert_eq!(created.created_by, creator);
    assert_eq!(created.head_seq, CommitSeq(0));
    assert_eq!(created.retention_floor_seq, CommitSeq(0));
    assert!(created.created_at_ms > 0);
    assert!(created.fork_basis.is_none());
    let directory = NamespacePath::parse("demo", "/notes").expect("parse directory path");
    harness
        .client
        .create_directory(&directory)
        .await
        .expect("create directory");
    let directory_entry = harness
        .client
        .stat(&directory)
        .await
        .expect("stat directory");
    assert_eq!(directory_entry.inode_kind(), EntryInodeKind::Directory);

    let target = NamespacePath::parse("demo", "/notes/hello.txt").expect("parse namespace path");
    let written = harness
        .client
        .put_file_with_options(
            &target,
            b"hello over http\n",
            &PutFileOptions {
                behavior: DestinationBehavior::Replace,
                commit: loonfs_types::options::CommitOptions {
                    preconditions: Vec::new(),
                    commit_id: Some(CommitId::parse("smoke-write-1").expect("valid commit id")),
                    message: None,
                },
                expected_inode_id: None,
                expected_revision_no: None,
            },
        )
        .await
        .expect("write bytes");
    // Path operations echo the commit id they committed under.
    assert_eq!(written.commit_id.as_str(), "smoke-write-1");
    assert_eq!(written.committed_seq, CommitSeq(2));

    let entry = harness.client.stat(&target).await.expect("stat path");
    assert_eq!(entry.size_bytes(), Some(16));

    let bytes = harness.client.read_file(&target).await.expect("read file");
    assert_eq!(bytes, b"hello over http\n");

    let status = harness
        .client
        .get_namespace(&namespace_id("demo"))
        .await
        .expect("namespace status");
    assert_eq!(status.namespace_id.as_str(), "demo");
    assert_eq!(status.head_seq, CommitSeq(2));

    let missing = harness
        .client
        .get_namespace(&namespace_id("absent"))
        .await
        .expect_err("missing namespace status");
    match missing {
        ClientError::Api {
            status, response, ..
        } => {
            assert_eq!(status, 404);
            assert_eq!(response.code, "namespace_not_found");
        }
        other => panic!("expected API error for missing namespace, got {other:?}"),
    }

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_namespace_fork_shares_content_and_diverges() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-fork",
        "http-fork-smoke",
    ))
    .await;

    harness
        .client
        .create_namespace(Some(&namespace_id("demo")))
        .await
        .expect("create namespace");
    let source_path = NamespacePath::parse("demo", "/docs/shared.txt").expect("source path");
    let clone_path = NamespacePath::parse("clone", "/docs/shared.txt").expect("clone path");
    harness
        .client
        .put_file_with_options(&source_path, b"base\n", &replace_file_options())
        .await
        .expect("write source");

    let forked = harness
        .client
        .with_actor(loonfs_types::ActorId::parse("forker").expect("actor"))
        .fork_namespace(&namespace_id("demo"), Some(&namespace_id("clone")))
        .await
        .expect("fork namespace");
    assert_eq!(forked.namespace_id.as_str(), "clone");
    assert_eq!(forked.created_by.as_str(), "forker");
    assert_eq!(forked.head_seq, CommitSeq(1));
    assert_eq!(forked.retention_floor_seq, CommitSeq(1));
    assert!(forked.created_at_ms > 0);
    let fork_basis = forked.fork_basis.expect("a fork has a fork basis");
    assert_eq!(fork_basis.source_namespace_id, namespace_id("demo"));
    assert_eq!(fork_basis.fork_point_seq, CommitSeq(1));

    let source_entry = harness
        .client
        .stat(&source_path)
        .await
        .expect("source stat");
    let clone_entry = harness.client.stat(&clone_path).await.expect("clone stat");
    assert_eq!(source_entry.content_ref(), clone_entry.content_ref());
    assert_eq!(
        harness
            .client
            .read_file(&clone_path)
            .await
            .expect("read clone"),
        b"base\n"
    );

    harness
        .client
        .put_file_with_options(
            &source_path,
            b"source-after-fork\n",
            &replace_file_options(),
        )
        .await
        .expect("replace source");
    assert_eq!(
        harness
            .client
            .read_file(&clone_path)
            .await
            .expect("read clone after source write"),
        b"base\n"
    );

    let clone_write = harness
        .client
        .put_file_with_options(&clone_path, b"clone-after-fork\n", &replace_file_options())
        .await
        .expect("replace clone");
    assert_eq!(clone_write.committed_seq, CommitSeq(2));
    assert_eq!(
        harness
            .client
            .read_file(&source_path)
            .await
            .expect("read source"),
        b"source-after-fork\n"
    );
    assert_eq!(
        harness
            .client
            .read_file(&clone_path)
            .await
            .expect("read clone"),
        b"clone-after-fork\n"
    );

    match harness
        .client
        .list_changes(&namespace_id("clone"), CommitSeq(0))
        .page()
        .await
    {
        Err(ClientError::Api { response, .. }) => {
            assert_eq!(response.code, "below_retention_floor")
        }
        other => panic!("expected below_retention_floor, got {other:?}"),
    }
    let clone_changes = harness
        .client
        .list_changes(&namespace_id("clone"), CommitSeq(1))
        .page()
        .await
        .expect("clone changes");
    assert_eq!(clone_changes.changes.len(), 1);
    assert_eq!(clone_changes.changes[0].committed_seq, CommitSeq(2));

    harness.server.abort();
}

// The client and HTTP server run concurrently on separate workers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_namespace_fork_uses_the_snapshot_sequence() {
    let directory = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        directory.path().join("store"),
        "snapshot-fork",
        "snapshot-fork",
    ))
    .await;
    let source = namespace_id("source");
    let target = namespace_id("target");
    harness
        .client
        .create_namespace(Some(&source))
        .await
        .expect("namespace");
    let path = NamespacePath::parse("source", "/file.txt").expect("path");
    harness
        .client
        .put_file_with_options(&path, b"captured", &replace_file_options())
        .await
        .expect("first write");
    let snapshot = harness
        .client
        .create_snapshot_with_options(
            &source,
            &loonfs_client::CreateSnapshotOptions {
                name: Some("basis".to_owned()),
                ttl_ms: std::num::NonZeroU64::new(60_000),
            },
        )
        .await
        .expect("snapshot");
    harness
        .client
        .put_file_with_options(&path, b"current", &replace_file_options())
        .await
        .expect("advance source");
    let fork = harness
        .client
        .fork_namespace_with_options(
            &source,
            Some(&target),
            &loonfs_client::ForkNamespaceOptions {
                snapshot_id: Some(snapshot.snapshot_id.clone()),
            },
        )
        .await
        .expect("fork snapshot");
    assert_eq!(fork.head_seq, snapshot.captured_seq);
    assert!(fork.created_at_ms > 0);
    let fork_basis = fork.fork_basis.expect("a fork has a fork basis");
    assert_eq!(fork_basis.source_namespace_id, source);
    assert_eq!(fork_basis.fork_point_seq, snapshot.captured_seq);
    assert_eq!(
        fork_basis.fork_point_snapshot_id.manifest_no(),
        loonfs_types::ManifestNo(1),
        "a fork of a snapshot keeps its manifest 1 with its fork point snapshot"
    );
    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn hidden_maintenance_surface_keeps_filesystem_and_query_routes_served() {
    use axum::http::StatusCode;
    use loonfs_types::CapabilityDocument;
    use tower::ServiceExt;

    let temp_dir = tempdir().expect("tempdir");
    let mut config = test_config(
        temp_dir.path().join("store"),
        "hidden-maintenance-writer",
        "hidden-maintenance",
    );
    config.serves_maintenance = false;
    let (router, state) = app(config).await;

    let capabilities_response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v0/capabilities")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .body(axum::body::Body::empty())
                .expect("capabilities request"),
        )
        .await
        .expect("capabilities response");
    assert_eq!(capabilities_response.status(), StatusCode::OK);
    let capabilities_body = axum::body::to_bytes(capabilities_response.into_body(), usize::MAX)
        .await
        .expect("capabilities body");
    let capabilities: CapabilityDocument =
        serde_json::from_slice(&capabilities_body).expect("capability document");
    assert_eq!(
        capabilities.api_groups,
        vec![
            API_GROUP_FILESYSTEM_V0.to_owned(),
            API_GROUP_QUERY_V0.to_owned(),
        ]
    );
    assert!(!capabilities
        .features
        .keys()
        .any(|feature| feature.starts_with("maintenance.")));
    capabilities
        .validate()
        .expect("the capability document is well formed");

    let diagnostics_response = router
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/v0/maintenance/namespaces/hidden/diagnostics")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .body(axum::body::Body::empty())
                .expect("diagnostics request"),
        )
        .await
        .expect("diagnostics response");
    assert_eq!(diagnostics_response.status(), StatusCode::NOT_FOUND);
    let diagnostics_body = axum::body::to_bytes(diagnostics_response.into_body(), usize::MAX)
        .await
        .expect("diagnostics body");
    let diagnostics_error: serde_json::Value =
        serde_json::from_slice(&diagnostics_body).expect("diagnostics error");
    assert_eq!(diagnostics_error["code"], "route_not_found");
    assert!(diagnostics_error.get("feature").is_none());

    let namespace_id = namespace_id("hidden");
    state
        .http
        .runtime
        .create_namespace(&namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    let commit_response = router
        .oneshot(
            axum::http::Request::builder()
                .method(axum::http::Method::POST)
                .uri("/v0/namespaces/hidden/commits")
                .header(axum::http::header::AUTHORIZATION, "Bearer test-token")
                .header("Loonfs-Context", "service")
                .header("Loonfs-Actor", "test-actor")
                .header(axum::http::header::CONTENT_TYPE, "application/json")
                .body(axum::body::Body::from(
                    r#"{
                        "commit_id":"hidden-maintenance-commit",
                        "operations":[{"kind":"create_directory","path":"/docs"}]
                    }"#,
                ))
                .expect("commit request"),
        )
        .await
        .expect("commit response");
    assert_eq!(commit_response.status(), StatusCode::OK);
}
