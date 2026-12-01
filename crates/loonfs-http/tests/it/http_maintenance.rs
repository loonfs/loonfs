//! HTTP snapshot inventory, retention, garbage collection, and maintenance
//! operations.

use crate::common::http_split_support::*;
use crate::common::{assert_api_code, collect_snapshot_records, start_server};
use bytes::Bytes;
use loonfs_client::{ClientError, NamespacePath};
use loonfs_objectstore::keys::metadata_manifest_object;
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
use loonfs_objectstore::{ConfiguredObjectStore, ObjectStoreExtension};
use loonfs_test_support::http::{raw_agent, retry_result_on_macos_teardown_einval};
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::replace_object;
use loonfs_types::{
    CommitSeq, DeleteSnapshotResponse, ErrorCode, ErrorResponse, ManifestNo, PoolId, Snapshot,
    SnapshotId, SnapshotRecord, SnapshotRecordOwner,
};
use std::assert_matches;
use tempfile::tempdir;

type ApiResult<T> = Result<T, Box<ErrorResponse>>;

/// Creates a snapshot without an expiry, and returns its row in the
/// snapshot inventory.
fn post_snapshot(server_url: &str, namespace: &str) -> ApiResult<SnapshotRecord> {
    let snapshot: Snapshot = post_maintenance_json_body(
        &format!("{server_url}/v0/namespaces/{namespace}/snapshots"),
        "test-token",
        serde_json::json!({ "name": "nightly" }),
    )?;
    retry_result_on_macos_teardown_einval(|| {
        decode_maintenance_response(
            raw_agent()
                .get(&format!(
                    "{server_url}/v0/maintenance/namespaces/{namespace}/snapshots/{}",
                    snapshot.snapshot_id
                ))
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .call(),
        )
    })
}

fn delete_snapshot(
    server_url: &str,
    namespace: &str,
    snapshot_id: &str,
) -> ApiResult<DeleteSnapshotResponse> {
    retry_result_on_macos_teardown_einval(|| {
        decode_maintenance_response(
            raw_agent()
                .delete(&format!(
                    "{server_url}/v0/namespaces/{namespace}/snapshots/{snapshot_id}"
                ))
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .call(),
        )
    })
}

fn post_gc(server_url: &str, namespace: &str) -> ApiResult<loonfs_types::GcResponse> {
    post_gc_with(server_url, namespace, serde_json::json!({}))
}

fn upkeep(
    response: &loonfs_types::RunMaintenanceJobResponse,
) -> &loonfs_types::MetadataMaintenanceResponse {
    let loonfs_types::RunMaintenanceJobResponse::Metadata(metadata) = response else {
        panic!("metadata request returned a different response")
    };
    metadata
}

async fn wal_tail_objects(
    client: &loonfs_client::Client,
    namespace: &loonfs_types::NamespaceId,
) -> u64 {
    client
        .get_namespace_diagnostics(namespace)
        .await
        .expect("namespace diagnostics")
        .wal_tail_objects
}

fn retention_floor(response: loonfs_types::RunMaintenanceJobResponse) -> CommitSeq {
    let loonfs_types::RunMaintenanceJobResponse::Retention(retention) = response else {
        panic!("retention request returned a different response")
    };
    retention.retention_floor_seq
}

fn post_gc_with(
    server_url: &str,
    namespace: &str,
    gc: serde_json::Value,
) -> ApiResult<loonfs_types::GcResponse> {
    let mut request = gc;
    request
        .as_object_mut()
        .expect("GC options are an object")
        .insert("kind".to_owned(), serde_json::json!("gc"));
    let response: ApiResult<loonfs_types::RunMaintenanceJobResponse> = post_maintenance_json_body(
        &format!("{server_url}/v0/maintenance/namespaces/{namespace}/jobs"),
        "test-token",
        request,
    );
    response.map(|response| {
        let loonfs_types::RunMaintenanceJobResponse::Gc(gc) = response else {
            panic!("GC request returned a different response")
        };
        gc
    })
}

fn post_metadata_run(
    server_url: &str,
    namespace: &str,
) -> ApiResult<loonfs_types::RunMaintenanceJobResponse> {
    post_maintenance_json_body(
        &format!("{server_url}/v0/maintenance/namespaces/{namespace}/jobs"),
        "test-token",
        serde_json::json!({ "kind": "metadata" }),
    )
}

fn post_missing_maintenance_body(
    server_url: &str,
    namespace: &str,
) -> ApiResult<loonfs_types::RunMaintenanceJobResponse> {
    post_maintenance_json(
        &format!("{server_url}/v0/maintenance/namespaces/{namespace}/jobs"),
        "test-token",
    )
}

fn post_retention_advance(
    server_url: &str,
    namespace: &str,
) -> ApiResult<loonfs_types::RunMaintenanceJobResponse> {
    post_retention_advance_with(server_url, namespace, serde_json::json!({}))
}

fn post_retention_advance_with(
    server_url: &str,
    namespace: &str,
    target: serde_json::Value,
) -> ApiResult<loonfs_types::RunMaintenanceJobResponse> {
    let mut request = target;
    request
        .as_object_mut()
        .expect("retention targets are an object")
        .insert("kind".to_owned(), serde_json::json!("retention"));
    post_maintenance_json_body(
        &format!("{server_url}/v0/maintenance/namespaces/{namespace}/jobs"),
        "test-token",
        request,
    )
}

fn post_maintenance_json<T: serde::de::DeserializeOwned>(
    url: &str,
    auth_token: &str,
) -> ApiResult<T> {
    retry_result_on_macos_teardown_einval(|| {
        let request = raw_agent()
            .post(url)
            .set("authorization", &format!("Bearer {auth_token}"))
            .set("Loonfs-Context", "service");
        decode_maintenance_response(request.call())
    })
}

fn post_maintenance_json_body<T: serde::de::DeserializeOwned>(
    url: &str,
    auth_token: &str,
    body: serde_json::Value,
) -> ApiResult<T> {
    retry_result_on_macos_teardown_einval(|| {
        let request = raw_agent()
            .post(url)
            .set("authorization", &format!("Bearer {auth_token}"))
            .set("Loonfs-Context", "service");
        decode_maintenance_response(request.send_json(body.clone()))
    })
}

fn decode_maintenance_response<T: serde::de::DeserializeOwned>(
    result: Result<ureq::Response, ureq::Error>,
) -> ApiResult<T> {
    match result {
        Ok(response) => serde_json::from_reader(response.into_reader()).map_err(|err| {
            Box::new(ErrorResponse {
                code: "invalid_json".to_owned(),
                feature: None,
                message: err.to_string(),
                param: None,
                request_id: None,
                details: None,
            })
        }),
        Err(ureq::Error::Status(_, response)) => Err(Box::new(
            serde_json::from_reader::<_, ErrorResponse>(response.into_reader()).unwrap_or_else(
                |err| ErrorResponse {
                    code: "invalid_json".to_owned(),
                    feature: None,
                    message: err.to_string(),
                    param: None,
                    request_id: None,
                    details: None,
                },
            ),
        )),
        Err(ureq::Error::Transport(error)) => Err(Box::new(ErrorResponse {
            code: "transport".to_owned(),
            feature: None,
            message: error.to_string(),
            param: None,
            request_id: None,
            details: None,
        })),
    }
}

/// The clock of a departed writer, set far in the past.
const DEPARTED_WRITER_NOW_MS: u64 = 1_750_000_000_000;

/// Creates `namespace` with one file at `path`, written by a writer whose
/// clock reads `now_ms`, and shuts the writer down, so a server started on
/// the store afterwards finds a commit dated `now_ms`.
async fn seed_with_a_departed_writer(
    store_root: &std::path::Path,
    key_prefix: &str,
    namespace: &loonfs_types::NamespaceId,
    path: &str,
    bytes: &[u8],
    now_ms: u64,
) {
    let store = ConfiguredObjectStore::local_fs(LocalFsStoreConfig {
        root: store_root.display().to_string(),
        key_prefix: Some(key_prefix.to_owned()),
    })
    .expect("construct store")
    .into_shared();
    let writer = loonfs::LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("departed-writer"))
        .wall_clock(std::sync::Arc::new(
            loonfs_test_support::clock::ManualClock::new(now_ms),
        ))
        .build()
        .await
        .expect("writer");
    writer
        .create_namespace(namespace, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    writer
        .open_namespace(namespace)
        .expect("open namespace")
        .put_file(path, bytes, &loonfs_test_support::test_actor())
        .await
        .expect("write file");
    // The writer departs without closing its session, as a process that
    // dies does, so the commit stays in the WAL tail.
    writer.drain().await.expect("writer drain");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_maintenance_snapshot_and_retention_are_idempotent_and_soft() {
    let temp_dir = tempdir().expect("tempdir");
    let store_root = temp_dir.path().join("store");
    let key_prefix = "http-maintenance";
    let namespace = namespace_id("demo");
    // The floor passes a commit once it's one grace window old on the
    // server's clock, so the history comes from a writer whose clock is set
    // far in the past.
    seed_with_a_departed_writer(
        &store_root,
        key_prefix,
        &namespace,
        "/docs/hello.txt",
        b"hello maintenance\n",
        DEPARTED_WRITER_NOW_MS,
    )
    .await;
    let harness = start_server(test_config(
        store_root,
        "loonfs-server-maintenance",
        key_prefix,
    ))
    .await;
    let client = harness.client.clone();
    let server_url = harness.server_url.clone();
    let target = NamespacePath::parse("demo", "/docs/hello.txt").expect("target");

    let first = post_snapshot(&server_url, namespace.as_str()).expect("first snapshot");
    assert!(SnapshotId::parse(first.snapshot_id.as_str()).is_ok());
    assert_eq!(
        first.owner,
        SnapshotRecordOwner::User {
            name: Some("nightly".to_owned())
        }
    );
    assert_eq!(first.captured_seq, CommitSeq(1));
    // The tail has the seed's commit, so the snapshot's session claims the
    // namespace (manifest 4) and folds the tail (manifest 5).
    assert_eq!(first.manifest_no, ManifestNo(5));
    let listed = collect_snapshot_records(&client, &namespace)
        .await
        .expect("list first snapshot");
    assert_eq!(listed.snapshots, vec![first.clone()]);

    // A second snapshot at the same head creates a new record.
    let repeated = post_snapshot(&server_url, namespace.as_str()).expect("repeat snapshot");
    assert_ne!(repeated.snapshot_id, first.snapshot_id);
    assert_eq!(repeated.namespace_id, first.namespace_id);
    assert_eq!(repeated.owner, first.owner);
    assert_eq!(repeated.captured_seq, first.captured_seq);
    assert_eq!(repeated.manifest_no, first.manifest_no);
    assert_eq!(repeated.expires_at_ms, first.expires_at_ms);
    assert!(repeated.created_at_ms >= first.created_at_ms);
    client
        .fork_namespace(&namespace, Some(&namespace_id("fork")))
        .await
        .expect("fork namespace");
    let diagnostics = client
        .get_namespace_diagnostics(&namespace)
        .await
        .expect("read snapshot diagnostics");
    // The two user snapshots, and the temporary snapshot that the fork took
    // of the head, which stays until its TTL ends. The fork snapshot has no
    // expiry and isn't counted.
    assert_eq!(diagnostics.live_snapshots, 3);

    for attempt in 0..2 {
        let deleted = delete_snapshot(&server_url, namespace.as_str(), first.snapshot_id.as_str())
            .unwrap_or_else(|error| panic!("delete attempt {attempt}: {error:?}"));
        assert_eq!(
            deleted,
            DeleteSnapshotResponse {
                namespace_id: namespace.clone(),
                snapshot_id: first.snapshot_id.clone(),
            }
        );
    }
    let diagnostics = client
        .get_namespace_diagnostics(&namespace)
        .await
        .expect("read diagnostics after delete");
    // The repeated snapshot and the fork's temporary snapshot.
    assert_eq!(diagnostics.live_snapshots, 2);
    let bogus_delete = delete_snapshot(&server_url, namespace.as_str(), "not-a-snapshot-id")
        .expect_err("malformed snapshot id");
    assert_eq!(bogus_delete.code, "invalid_request");

    let both = post_retention_advance_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "to_seq": 1, "cutoff_at_ms": 0 }),
    )
    .expect_err("a request names at most one target");
    assert_eq!(both.code, "invalid_request");
    assert_eq!(both.param.as_deref(), Some("/cutoff_at_ms"));
    for other in [
        serde_json::json!({ "to_seq": 1, "window": true }),
        serde_json::json!({ "cutoff_at_ms": 0, "window": true }),
    ] {
        let both = post_retention_advance_with(&server_url, namespace.as_str(), other)
            .expect_err("the window is a third target");
        assert_eq!(both.code, "invalid_request");
        assert_eq!(both.param.as_deref(), Some("/window"));
    }
    // The namespace has no retention window, so an advance under its window
    // keeps the floor and reports no time for the next one.
    let windowless = post_retention_advance_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "window": true }),
    )
    .expect("advance retention under the window");
    let loonfs_types::RunMaintenanceJobResponse::Retention(windowless) = windowless else {
        panic!("a retention job returned another job's response");
    };
    assert_eq!(windowless.retention_floor_seq, CommitSeq(0));
    assert_eq!(windowless.next_due_at_ms, None);
    // Every commit is stamped after the epoch, so this cutoff passes none.
    let unmoved = post_retention_advance_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "cutoff_at_ms": 0 }),
    )
    .expect("advance retention to a cutoff");
    assert_eq!(retention_floor(unmoved), CommitSeq(0));

    let advanced = retention_floor(
        post_retention_advance(&server_url, namespace.as_str()).expect("advance retention"),
    );
    assert_eq!(advanced, CommitSeq(1));

    // Both calls reach the same floor, and a target below it moves nothing.
    let repeated =
        post_retention_advance(&server_url, namespace.as_str()).expect("repeat retention");
    assert_eq!(retention_floor(repeated), advanced);
    let below = post_retention_advance_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "to_seq": 0 }),
    )
    .expect("advance retention to a sequence below the floor");
    assert_eq!(retention_floor(below), advanced);

    let bytes = client.read_file(&target).await.expect("read file");
    assert_eq!(bytes, b"hello maintenance\n");

    match client.list_changes(&namespace, CommitSeq(0)).page().await {
        Err(ClientError::Api { response, .. }) => {
            assert_eq!(response.code, "below_retention_floor")
        }
        other => panic!("expected below_retention_floor, got {other:?}"),
    }

    let empty = client
        .list_changes(&namespace, CommitSeq(1))
        .page()
        .await
        .expect("changes after floor");
    assert_eq!(empty.changes, Vec::new());

    harness.server.abort();
}

/// Checks that a `retention` job with the window target moves the floor past
/// a commit older than the namespace's window, stops at a commit that the
/// window keeps, and reports when that commit is a window old.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_retention_under_the_window_moves_the_floor_and_reports_the_next_advance() {
    const WINDOW_MS: u64 = 7 * 86_400_000;
    let temp_dir = tempdir().expect("tempdir");
    let store_root = temp_dir.path().join("store");
    let key_prefix = "http-retention-window";
    let namespace = namespace_id("windowed");
    seed_with_a_departed_writer(
        &store_root,
        key_prefix,
        &namespace,
        "/old.txt",
        b"old\n",
        DEPARTED_WRITER_NOW_MS,
    )
    .await;
    let harness = start_server(test_config(
        store_root,
        "loonfs-server-retention-window",
        key_prefix,
    ))
    .await;
    let client = harness.client.clone();
    let server_url = harness.server_url.clone();
    let jobs = format!("{server_url}/v0/maintenance/namespaces/windowed/jobs");
    post_maintenance_json_body::<loonfs_types::RunMaintenanceJobResponse>(
        &jobs,
        "test-token",
        serde_json::json!({"kind": "retention_window", "retention_window_ms": WINDOW_MS}),
    )
    .expect("set a 7-day window");
    // Commit 2 is dated on the server's clock, so the window keeps it.
    let before_ms = loonfs_types::WallClock::now_ms(&loonfs_types::SystemWallClock);
    let target = NamespacePath::parse("windowed", "/new.txt").expect("target");
    client
        .put_file_with_options(&target, b"new\n", &replace_file_options())
        .await
        .expect("write a new file");
    let after_ms = loonfs_types::WallClock::now_ms(&loonfs_types::SystemWallClock);
    // The advance reads folded commits only, so a forced fold publishes both.
    post_maintenance_json_body::<loonfs_types::RunMaintenanceJobResponse>(
        &jobs,
        "test-token",
        serde_json::json!({"kind": "metadata", "max_wal_tail_objects": 1}),
    )
    .expect("fold the tail");

    let advanced = post_retention_advance_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "window": true }),
    )
    .expect("advance under the window");
    let loonfs_types::RunMaintenanceJobResponse::Retention(advanced) = advanced else {
        panic!("a retention job returned another job's response");
    };
    assert_eq!(advanced.retention_floor_seq, CommitSeq(1));
    let next_due_at_ms = advanced
        .next_due_at_ms
        .expect("commit 2 is above the floor");
    assert!(
        (before_ms + WINDOW_MS..=after_ms + WINDOW_MS).contains(&next_due_at_ms),
        "commit 2 is a window old at {next_due_at_ms}"
    );
    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_maintenance_gc_is_explicit_and_retains_young_namespaces() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-gc",
        "http-maintenance-gc",
    ))
    .await;
    let client = harness.client.clone();
    let server_url = harness.server_url.clone();

    let namespace = namespace_id("demo");
    client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("demo", "/docs/hello.txt").expect("target");
    client
        .put_file_with_options(&target, b"hello gc\n", &replace_file_options())
        .await
        .expect("write file");
    post_snapshot(&server_url, namespace.as_str()).expect("snapshot");

    let refused = post_gc_with(
        &server_url,
        namespace.as_str(),
        serde_json::json!({ "cursor": "obsolete" }),
    )
    .expect_err("GC requests reject continuation tokens");
    assert_eq!(refused.code, "invalid_request");

    // Objects inside the grace window remain readable.
    let report = post_gc(&server_url, namespace.as_str()).expect("gc collection");
    assert_eq!(report.deleted.wal_objects, 0);
    assert_eq!(report.deleted.metadata_segments, 0);
    assert_eq!(report.deleted.manifests, 0);
    assert_eq!(
        report.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );

    let bytes = client.read_file(&target).await.expect("read file");
    assert_eq!(bytes, b"hello gc\n");

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_gc_pool_collects_a_namespace_pool_and_rejects_a_pool_without_a_record() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-pool-gc",
        "http-maintenance-pool-gc",
    ))
    .await;
    let client = harness.client.clone();
    let namespace = namespace_id("demo");
    let pool_id = client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace")
        .pool_id;

    let report = client.gc_pool(&pool_id).await.expect("collect the pool");
    assert_eq!(report.pool_id, pool_id);
    assert_eq!(
        report.deleted,
        loonfs_types::PoolDeletedObjectCounts::default()
    );

    assert_api_code(
        client.gc_pool(&PoolId::generate()).await,
        404,
        ErrorCode::PoolNotFound,
    );

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_metadata_run_reports_outcomes_not_errors() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-step",
        "http-maintenance-step",
    ))
    .await;
    let client = harness.client.clone();
    let server_url = harness.server_url.clone();

    let namespace = namespace_id("demo");
    client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let target = NamespacePath::parse("demo", "/docs/hello.txt").expect("target");
    client
        .put_file_with_options(&target, b"hello step\n", &replace_file_options())
        .await
        .expect("write file");

    let empty = post_missing_maintenance_body(&server_url, namespace.as_str())
        .expect_err("a missing body is refused");
    assert_eq!(empty.code, "invalid_request");

    let young = post_metadata_run(&server_url, namespace.as_str()).expect("young tail step");
    assert_matches!(
        upkeep(&young).outcome,
        loonfs_types::MetadataMaintenanceOutcome::DueAt { .. },
        "a tail below the threshold stays due until it reaches the fold age"
    );

    let forced = client
        .run_maintenance_job(
            &namespace,
            &loonfs_types::RunMaintenanceJobRequest::Metadata(
                loonfs_types::MetadataMaintenanceRequest {
                    max_wal_tail_objects: Some(std::num::NonZeroU64::MIN),
                },
            ),
        )
        .await
        .expect("forced step");
    assert_eq!(
        upkeep(&forced).outcome,
        loonfs_types::MetadataMaintenanceOutcome::CaughtUp
    );
    assert_eq!(upkeep(&forced).compaction_units, 0);
    assert_eq!(wal_tail_objects(&client, &namespace).await, 0);
    let retention = client
        .run_maintenance_job(
            &namespace,
            &loonfs_types::RunMaintenanceJobRequest::Retention(
                loonfs_types::AdvanceRetentionRequest::default(),
            ),
        )
        .await
        .expect("advance retention");
    // The commit is seconds old, so the floor stays below it.
    assert_eq!(retention_floor(retention), CommitSeq(0));
    let gc = post_gc(&server_url, namespace.as_str()).expect("GC job");
    assert_eq!(gc.deleted.wal_objects, 0);

    let bytes = client.read_file(&target).await.expect("read file");
    assert_eq!(bytes, b"hello step\n");

    harness.server.abort();
}

/// Checks that a metadata run folds a tail whose oldest commit is older than
/// the server's fold age, and leaves a younger tail unfolded.
#[tokio::test]
async fn http_metadata_run_folds_a_tail_once_its_oldest_commit_reaches_the_servers_fold_age() {
    const MINUTE_MS: u64 = 60 * 1_000;
    // The server dates the commit on its own clock, so the writer's clock
    // reads ten minutes before the server's.
    let committed_at_ms =
        loonfs_types::WallClock::now_ms(&loonfs_types::SystemWallClock) - 10 * MINUTE_MS;
    for (fold_age_ms, outcome, expected) in [
        // The commit is younger than the default fold age, so the run leaves
        // both WAL objects in the tail, and the fold comes due later.
        (
            loonfs::DEFAULT_FOLD_AGE_MS.get(),
            loonfs_types::MetadataMaintenanceOutcome::DueAt {
                due_at_ms: committed_at_ms + loonfs::DEFAULT_FOLD_AGE_MS.get(),
            },
            2,
        ),
        // The commit is older than a five-minute fold age, so the run folds it.
        (
            5 * MINUTE_MS,
            loonfs_types::MetadataMaintenanceOutcome::CaughtUp,
            0,
        ),
    ] {
        let temp_dir = tempdir().expect("tempdir");
        let store_root = temp_dir.path().join("store");
        let key_prefix = "http-maintenance-fold-age";
        let namespace = namespace_id("fold-age");
        seed_with_a_departed_writer(
            &store_root,
            key_prefix,
            &namespace,
            "/file.txt",
            b"body",
            committed_at_ms,
        )
        .await;

        let mut config = test_config(store_root, "loonfs-server-fold-age", key_prefix);
        config.runtime.fold_age_ms =
            std::num::NonZeroU64::new(fold_age_ms).expect("a nonzero fold age");
        config.scheduler.makes_collection_pass = false;
        config.scheduler.sends_jobs = false;
        let harness = start_server(config).await;
        let response = harness
            .client
            .run_maintenance_job(
                &namespace,
                &loonfs_types::RunMaintenanceJobRequest::Metadata(
                    loonfs_types::MetadataMaintenanceRequest::default(),
                ),
            )
            .await
            .expect("metadata job");
        assert_eq!(
            upkeep(&response).outcome,
            outcome,
            "fold_age_ms = {fold_age_ms}"
        );
        assert_eq!(
            wal_tail_objects(&harness.client, &namespace).await,
            expected,
            "fold_age_ms = {fold_age_ms}"
        );
        harness.server.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_maintenance_retention_advance_uses_initial_manifest_after_create() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-maintenance-missing-snapshot",
        "http-maintenance-missing-snapshot",
    ))
    .await;
    let client = harness.client.clone();
    let server_url = harness.server_url.clone();

    let namespace = namespace_id("demo");
    client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");

    let advanced = retention_floor(
        post_retention_advance(&server_url, namespace.as_str()).expect("advance retention"),
    );
    assert_eq!(advanced, CommitSeq(0));

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_snapshot_manifest_consumption_is_strict_when_manifest_is_corrupted() {
    let temp_dir = tempdir().expect("tempdir");
    let store_root = temp_dir.path().join("store");
    let mut warm_config = test_config(
        store_root.clone(),
        "loonfs-server-maintenance-corrupt",
        "http-maintenance-corrupt",
    );
    warm_config.scheduler.makes_collection_pass = false;
    warm_config.scheduler.sends_jobs = false;
    let harness = start_server(warm_config).await;
    // A new server must read the corrupted manifest; the first server has a valid cached snapshot.
    let mut cold_config = test_config(
        store_root,
        "loonfs-server-cold-reader",
        "http-maintenance-corrupt",
    );
    cold_config.scheduler.makes_collection_pass = false;
    cold_config.scheduler.sends_jobs = false;
    let cold = start_server(cold_config).await;
    let client = harness.client.clone();
    let cold_client = cold.client.clone();
    let server_url = harness.server_url.clone();
    let store_root = harness
        .store_root
        .clone()
        .expect("local test server has a store root");
    let store_key_prefix = harness.store_key_prefix.clone();

    let namespace = namespace_id("demo");
    let target = NamespacePath::parse("demo", "/docs/hello.txt").expect("target");
    client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    client
        .put_file_with_options(&target, b"hello\n", &replace_file_options())
        .await
        .expect("write file");
    post_snapshot(&server_url, namespace.as_str()).expect("snapshot");
    client
        .stat(&target)
        .await
        .expect("warm the first server after snapshot maintenance");

    let store = ConfiguredObjectStore::local_fs(LocalFsStoreConfig {
        root: store_root.display().to_string(),
        key_prefix: store_key_prefix.clone(),
    })
    .expect("construct store")
    .into_shared();
    let root = loonfs_core::test_support::namespace_store(&store, &namespace)
        .load_current_manifest()
        .await
        .expect("metadata root");
    replace_object(
        &store,
        &metadata_manifest_object(&namespace, &root.manifest().manifest_no),
        Bytes::from_static(br#"{"bad":"json"}"#),
    )
    .await
    .expect("corrupt manifest");

    match cold_client.stat(&target).await {
        Err(ClientError::Api { response, .. }) => assert_eq!(response.code, "namespace_corrupt"),
        other => panic!("expected namespace_corrupt, got {other:?}"),
    }
    client
        .stat(&target)
        .await
        .expect("warm server reads from its pinned head-plus-manifest pair");

    harness.server.abort();
    cold.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_maintenance_store_probe_reports_unique_successes_from_the_configured_store() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-probe",
        "http-maintenance-probe",
    ))
    .await;

    let probe: loonfs_types::ProbeStoreResponse = post_maintenance_json_body(
        &format!("{}/v0/maintenance/store/probe", harness.server_url),
        "test-token",
        serde_json::json!({}),
    )
    .expect("probe the configured store");

    assert!(probe.probe_id.as_str().starts_with("probe_"));
    assert!(!probe.checks.is_empty(), "the probe must report its work");
    let names: std::collections::BTreeSet<&str> = probe
        .checks
        .iter()
        .map(|check| check.name.as_str())
        .collect();
    assert_eq!(
        names.len(),
        probe.checks.len(),
        "the serialized report must not repeat check names"
    );
    for check in &probe.checks {
        assert!(
            matches!(
                check.outcome,
                loonfs_types::StoreProbeCheckOutcome::Passed
                    | loonfs_types::StoreProbeCheckOutcome::Unsupported
            ),
            "the local filesystem store should honour every contract check: {check:?}"
        );
    }

    // The probe removes its temporary objects.
    let store = ConfiguredObjectStore::local_fs(LocalFsStoreConfig {
        root: harness
            .store_root
            .as_ref()
            .expect("local-fs test store")
            .display()
            .to_string(),
        key_prefix: harness.store_key_prefix.clone(),
    })
    .expect("open the test store")
    .into_shared();
    assert!(store
        .list_prefix("probe-runs/")
        .await
        .expect("list the probe prefix")
        .is_empty());

    harness.server.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_maintenance_store_probe_requires_a_token_and_accepts_a_bodyless_request() {
    let temp_dir = tempdir().expect("tempdir");
    let harness = start_server(test_config(
        temp_dir.path().join("store"),
        "loonfs-server-probe-auth",
        "http-maintenance-probe-auth",
    ))
    .await;
    let url = format!("{}/v0/maintenance/store/probe", harness.server_url);

    let unauthorized: ApiResult<loonfs_types::ProbeStoreResponse> =
        post_maintenance_json_body(&url, "wrong-token", serde_json::json!({}));
    assert_eq!(
        unauthorized.expect_err("a wrong token is refused").code,
        "unauthorized"
    );

    // An absent body is treated as an empty object.
    let bodyless: loonfs_types::ProbeStoreResponse =
        post_maintenance_json(&url, "test-token").expect("probe with no body");
    assert!(
        !bodyless.checks.is_empty(),
        "a bodyless request runs the probe rather than selecting nothing"
    );

    harness.server.abort();
}
