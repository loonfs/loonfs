//! HTTP snapshot lifecycle operations and the snapshot inventory.

use crate::common::http_split_support::test_config;
use crate::common::start_server;
use loonfs_test_support::http::{raw_agent, retry_result_on_macos_teardown_einval};
use loonfs_test_support::ids::namespace_id;
use loonfs_types::{
    CommitSeq, DeleteSnapshotResponse, ErrorResponse, ListSnapshotsResponse, NamespaceId, Snapshot,
};
use serde::de::DeserializeOwned;
use tempfile::tempdir;

type ApiResult<T> = Result<T, (u16, Box<ErrorResponse>)>;

fn create_snapshot(
    server_url: &str,
    namespace: &str,
    name: &str,
    ttl_ms: Option<u64>,
) -> ApiResult<Snapshot> {
    let body = match ttl_ms {
        Some(ttl_ms) => serde_json::json!({"name": name, "ttl_ms": ttl_ms}),
        None => serde_json::json!({"name": name}),
    };
    post_json_body(
        &format!("{server_url}/v0/namespaces/{namespace}/snapshots"),
        body,
    )
}

fn list_snapshots(server_url: &str, namespace: &str) -> ApiResult<ListSnapshotsResponse> {
    retry_result_on_macos_teardown_einval(|| {
        decode_response(
            raw_agent()
                .get(&format!("{server_url}/v0/namespaces/{namespace}/snapshots"))
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .call(),
        )
    })
}

fn extend_snapshot(
    server_url: &str,
    namespace: &str,
    snapshot_id: &str,
    ttl_ms: u64,
) -> ApiResult<Snapshot> {
    post_json_body(
        &format!("{server_url}/v0/namespaces/{namespace}/snapshots/{snapshot_id}/extend"),
        serde_json::json!({"ttl_ms": ttl_ms}),
    )
}

fn delete_snapshot(
    server_url: &str,
    namespace: &str,
    snapshot_id: &str,
) -> ApiResult<DeleteSnapshotResponse> {
    delete_json(&format!(
        "{server_url}/v0/namespaces/{namespace}/snapshots/{snapshot_id}"
    ))
}

fn delete_json<T: DeserializeOwned>(url: &str) -> ApiResult<T> {
    retry_result_on_macos_teardown_einval(|| {
        decode_response(
            raw_agent()
                .delete(url)
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .call(),
        )
    })
}

fn post_json_body<T: DeserializeOwned>(url: &str, body: serde_json::Value) -> ApiResult<T> {
    retry_result_on_macos_teardown_einval(|| {
        decode_response(
            raw_agent()
                .post(url)
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .send_json(body.clone()),
        )
    })
}

fn decode_response<T: DeserializeOwned>(
    result: Result<ureq::Response, ureq::Error>,
) -> ApiResult<T> {
    match result {
        Ok(response) => Ok(serde_json::from_reader(response.into_reader())
            .unwrap_or_else(|error| panic!("decode success response: {error}"))),
        Err(ureq::Error::Status(status, response)) => Err((
            status,
            Box::new(
                serde_json::from_reader(response.into_reader())
                    .unwrap_or_else(|error| panic!("decode error response: {error}")),
            ),
        )),
        Err(ureq::Error::Transport(error)) => panic!("HTTP transport failed: {error}"),
    }
}

/// Checks that a snapshot is created with its expiry, listed, extended
/// without moving its expiry earlier, and deleted, and that repeating the
/// delete returns the same response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_snapshots_are_listed_extended_and_deleted_idempotently() {
    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(
        temp_dir.path().join("store"),
        "snapshot-lifecycle",
        "snapshot-lifecycle",
    );
    let harness = start_server(config).await;
    let namespace = namespace_id("lifecycle");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");

    let before_create = loonfs_core::time::current_time_ms();
    let created = create_snapshot(
        &harness.server_url,
        namespace.as_str(),
        "report",
        Some(5_000),
    )
    .expect("create snapshot");
    let after_create = loonfs_core::time::current_time_ms();
    assert_eq!(created.namespace_id, namespace);
    assert_eq!(created.name.as_deref(), Some("report"));
    assert_eq!(created.captured_seq, CommitSeq(0));
    assert!(created.created_at_ms >= before_create);
    assert!(created.created_at_ms <= after_create);
    let expires_at_ms = created
        .expires_at_ms
        .expect("a snapshot with a TTL expires");
    assert!(expires_at_ms >= before_create + 5_000);
    assert!(expires_at_ms <= after_create + 5_000);
    let diagnostics = harness
        .client
        .get_namespace_diagnostics(&namespace)
        .await
        .expect("read snapshot diagnostics");
    assert_eq!(diagnostics.live_snapshots, 1);

    let listed = list_snapshots(&harness.server_url, namespace.as_str()).expect("list snapshot");
    assert_eq!(listed.snapshots, vec![created.clone()]);

    let extended = extend_snapshot(
        &harness.server_url,
        namespace.as_str(),
        created.snapshot_id.as_str(),
        20_000,
    )
    .expect("extend snapshot");
    assert!(extended.expires_at_ms > created.expires_at_ms);
    let shortened = extend_snapshot(
        &harness.server_url,
        namespace.as_str(),
        created.snapshot_id.as_str(),
        1_000,
    )
    .expect("a shorter extension");
    assert_eq!(
        shortened.expires_at_ms, extended.expires_at_ms,
        "an extension never moves the expiry earlier"
    );

    for attempt in 0..2 {
        let deleted = delete_snapshot(
            &harness.server_url,
            namespace.as_str(),
            created.snapshot_id.as_str(),
        )
        .unwrap_or_else(|error| panic!("delete attempt {attempt}: {error:?}"));
        assert_eq!(
            deleted,
            DeleteSnapshotResponse {
                namespace_id: namespace.clone(),
                snapshot_id: created.snapshot_id.clone(),
            }
        );
    }
    assert!(list_snapshots(&harness.server_url, namespace.as_str())
        .expect("list after delete")
        .snapshots
        .is_empty());
    let diagnostics = harness
        .client
        .get_namespace_diagnostics(&namespace)
        .await
        .expect("read diagnostics after delete");
    assert_eq!(diagnostics.live_snapshots, 0);
    let (status, error) = extend_snapshot(
        &harness.server_url,
        namespace.as_str(),
        created.snapshot_id.as_str(),
        20_000,
    )
    .expect_err("deleted snapshot cannot extend");
    assert_eq!(status, 404);
    assert_eq!(error.code, "snapshot_not_found");

    harness.server.abort();
}

/// Checks that snapshot routes reject a zero TTL, an empty name, and a
/// malformed ID, that a snapshot created without a name is returned and listed
/// without one, that extending an unknown snapshot returns
/// `snapshot_not_found`, and that deleting it succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_snapshots_validate_names_ttls_and_ids() {
    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(
        temp_dir.path().join("store"),
        "snapshot-validation",
        "snapshot-validation",
    );
    let harness = start_server(config).await;
    let namespace = namespace_id("validation");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");

    let (status, error) = create_snapshot(
        &harness.server_url,
        namespace.as_str(),
        "invalid-ttl",
        Some(0),
    )
    .expect_err("a zero ttl must fail");
    assert_eq!(status, 400);
    assert_eq!(error.code, "invalid_request");
    assert_eq!(error.param.as_deref(), Some("/ttl_ms"));
    let (status, error) = create_snapshot(&harness.server_url, namespace.as_str(), "", Some(500))
        .expect_err("empty name must fail");
    assert_eq!(status, 400);
    assert_eq!(error.code, "invalid_request");
    let unnamed: serde_json::Value = post_json_body(
        &format!(
            "{}/v0/namespaces/{}/snapshots",
            harness.server_url,
            namespace.as_str()
        ),
        serde_json::json!({}),
    )
    .expect("a snapshot without a name");
    assert!(unnamed.get("name").is_none(), "{unnamed}");
    let listed = list_snapshots(&harness.server_url, namespace.as_str()).expect("list snapshots");
    assert_eq!(
        listed
            .snapshots
            .iter()
            .map(|snapshot| (snapshot.snapshot_id.as_str(), snapshot.name.as_deref()))
            .collect::<Vec<_>>(),
        vec![(
            unnamed["snapshot_id"].as_str().expect("a snapshot ID"),
            None
        )],
    );

    let (status, error) =
        extend_snapshot(&harness.server_url, namespace.as_str(), "malformed", 500)
            .expect_err("malformed snapshot id must fail");
    assert_eq!(status, 400);
    assert_eq!(error.code, "invalid_request");

    let unknown = "snp_0000000000000zffffffffffff";
    let (status, error) = extend_snapshot(&harness.server_url, namespace.as_str(), unknown, 500)
        .expect_err("unknown snapshot must fail extension");
    assert_eq!(status, 404);
    assert_eq!(error.code, "snapshot_not_found");
    delete_snapshot(&harness.server_url, namespace.as_str(), unknown)
        .expect("deleting an unknown snapshot succeeds");

    harness.server.abort();
}

/// Checks that the snapshot listing and the snapshot inventory list the
/// same snapshot as one record, that the inventory also lists fork snapshots, and
/// that the snapshot routes refuse a fork snapshot's ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn http_user_and_maintenance_snapshot_listings_list_the_same_snapshot() {
    let temp_dir = tempdir().expect("tempdir");
    let mut config = test_config(
        temp_dir.path().join("store"),
        "snapshot-inventory",
        "snapshot-inventory",
    );
    config.scheduler.makes_collection_pass = false;
    config.scheduler.sends_jobs = false;
    let harness = start_server(config).await;
    let namespace = namespace_id("inventory");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let expiring = create_snapshot(
        &harness.server_url,
        namespace.as_str(),
        "brief",
        Some(60_000),
    )
    .expect("create snapshot");
    let unexpiring = create_snapshot(&harness.server_url, namespace.as_str(), "kept", None)
        .expect("create a snapshot without an expiry");
    assert_eq!(unexpiring.expires_at_ms, None);
    harness
        .client
        .fork_namespace(&namespace, Some(&namespace_id("inventory-fork")))
        .await
        .expect("fork namespace");

    let records: serde_json::Value = retry_result_on_macos_teardown_einval(|| {
        decode_response(
            raw_agent()
                .get(&format!(
                    "{}/v0/maintenance/namespaces/{}/snapshots",
                    harness.server_url, namespace
                ))
                .set("authorization", "Bearer test-token")
                .set("Loonfs-Context", "service")
                .call(),
        )
    })
    .expect("list snapshot records");
    let records = records["snapshots"]
        .as_array()
        .expect("snapshot list is an array");
    // The two user snapshots, the fork snapshot, and the temporary snapshot
    // that the fork took of the head.
    assert_eq!(records.len(), 4);
    let listed_snapshot = records
        .iter()
        .find(|item| item["snapshot_id"] == expiring.snapshot_id.as_str())
        .expect("the snapshot is in the snapshot inventory");
    assert_eq!(
        listed_snapshot["owner"],
        serde_json::json!({"kind": "user", "name": "brief"})
    );
    assert_eq!(
        listed_snapshot["expires_at_ms"],
        serde_json::json!(expiring.expires_at_ms)
    );
    let fork_snapshot = records
        .iter()
        .find(|item| item["owner"]["kind"] == "fork")
        .expect("the fork snapshot is in the snapshot inventory")["snapshot_id"]
        .as_str()
        .expect("fork snapshot id")
        .to_owned();
    let mut snapshots = list_snapshots(&harness.server_url, namespace.as_str())
        .expect("list snapshots")
        .snapshots;
    // The fork's temporary snapshot of the head is a user snapshot with no
    // name, listed until it expires.
    let temporary = snapshots
        .iter()
        .position(|snapshot| snapshot.name.is_none())
        .expect("the fork's temporary snapshot is listed");
    let temporary = snapshots.remove(temporary);
    // The fork sets the expiry before the snapshot's creation reads its
    // clock, so the snapshot lives at most `OPERATION_SNAPSHOT_TTL_MS`.
    let lifetime = temporary.expires_at_ms.expect("an expiry") - temporary.created_at_ms;
    assert!(
        (loonfs_core::limits::OPERATION_SNAPSHOT_TTL_MS - 10_000
            ..=loonfs_core::limits::OPERATION_SNAPSHOT_TTL_MS)
            .contains(&lifetime),
        "{lifetime}"
    );
    snapshots.sort_by(|left, right| left.name.cmp(&right.name));
    assert_eq!(snapshots, vec![expiring, unexpiring]);

    let (status, error) = delete_snapshot(&harness.server_url, namespace.as_str(), &fork_snapshot)
        .expect_err("the snapshot delete refuses a fork snapshot");
    assert_eq!(status, 404);
    assert_eq!(error.code, "snapshot_not_found");
    let (status, error) =
        extend_snapshot(&harness.server_url, namespace.as_str(), &fork_snapshot, 500)
            .expect_err("the snapshot extension refuses a fork snapshot");
    assert_eq!(status, 404);
    assert_eq!(error.code, "snapshot_not_found");

    harness.server.abort();
}

#[tokio::test]
async fn snapshot_lifecycle_round_trips_through_the_client() {
    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(
        temp_dir.path().join("store"),
        "client-snapshot-lifecycle",
        "client-snapshot-lifecycle",
    );
    let harness = start_server(config).await;
    let namespace = NamespaceId::parse("demo").expect("namespace id");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");

    let created = harness
        .client
        .create_snapshot_with_options(
            &namespace,
            &loonfs_client::CreateSnapshotOptions {
                name: Some("first".to_owned()),
                ttl_ms: std::num::NonZeroU64::new(5_000),
            },
        )
        .await
        .expect("create snapshot");
    assert_eq!(created.namespace_id, namespace);
    assert_eq!(created.name.as_deref(), Some("first"));
    assert_eq!(created.captured_seq, CommitSeq(0));

    let mut pager = harness.client.list_snapshots(&namespace);
    assert_eq!(
        pager.collect_up_to(10).await.expect("list snapshots"),
        vec![created.clone()]
    );

    let extended = harness
        .client
        .extend_snapshot(
            &namespace,
            &created.snapshot_id,
            std::num::NonZeroU64::new(10_000).expect("a nonzero ttl"),
        )
        .await
        .expect("extend snapshot");
    assert!(extended.expires_at_ms > created.expires_at_ms);

    harness
        .client
        .delete_snapshot(&namespace, &created.snapshot_id)
        .await
        .expect("delete snapshot");
    assert!(harness
        .client
        .list_snapshots(&namespace)
        .page()
        .await
        .expect("list deleted snapshots")
        .snapshots
        .is_empty());
    harness.server.abort();
}

#[tokio::test]
async fn user_and_maintenance_snapshot_listings_reject_each_others_cursors() {
    use loonfs_client::ClientError;
    use loonfs_test_support::ids::page_limit;

    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(
        temp_dir.path().join("store"),
        "snapshot-cursor-kind",
        "snapshot-cursor-kind",
    );
    let harness = start_server(config).await;
    let namespace = NamespaceId::parse("demo").expect("namespace id");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    for name in ["first", "second"] {
        harness
            .client
            .create_snapshot_with_options(
                &namespace,
                &loonfs_client::CreateSnapshotOptions {
                    name: Some(name.to_owned()),
                    ttl_ms: std::num::NonZeroU64::new(5_000),
                },
            )
            .await
            .expect("create snapshot");
    }
    let snapshot_cursor = harness
        .client
        .list_snapshots(&namespace)
        .page_limit(page_limit(1))
        .page()
        .await
        .expect("first snapshot page")
        .next_cursor
        .expect("snapshot cursor");
    let resumed = harness
        .client
        .list_snapshots(&namespace)
        .page_limit(page_limit(1))
        .cursor(Some(snapshot_cursor.clone()))
        .page()
        .await
        .expect("a snapshot cursor resumes the snapshot listing");
    assert_eq!(resumed.snapshots.len(), 1);
    let snapshot_record_cursor = harness
        .client
        .list_snapshot_records(&namespace)
        .page_limit(page_limit(1))
        .page()
        .await
        .expect("first snapshot record page")
        .next_cursor
        .expect("snapshot record cursor");

    let rejections = [
        harness
            .client
            .list_snapshots(&namespace)
            .page_limit(page_limit(1))
            .cursor(Some(snapshot_record_cursor))
            .page()
            .await
            .map(drop),
        harness
            .client
            .list_snapshot_records(&namespace)
            .page_limit(page_limit(1))
            .cursor(Some(snapshot_cursor))
            .page()
            .await
            .map(drop),
    ];
    for rejection in rejections {
        match rejection {
            Err(ClientError::Api {
                status, response, ..
            }) => {
                assert_eq!((status, response.code.as_str()), (400, "invalid_request"));
                assert_eq!(response.param.as_deref(), Some("cursor"));
            }
            other => panic!("expected an invalid cursor, got {other:?}"),
        }
    }
    harness.server.abort();
}

#[tokio::test]
async fn user_and_maintenance_snapshot_retrieves_return_their_listed_rows() {
    use loonfs_client::ClientError;

    let temp_dir = tempdir().expect("tempdir");
    let config = test_config(
        temp_dir.path().join("store"),
        "snapshot-retrieve",
        "snapshot-retrieve",
    );
    let harness = start_server(config).await;
    let namespace = NamespaceId::parse("demo").expect("namespace id");
    harness
        .client
        .create_namespace(Some(&namespace))
        .await
        .expect("create namespace");
    let created = harness
        .client
        .create_snapshot_with_options(
            &namespace,
            &loonfs_client::CreateSnapshotOptions {
                name: Some("first".to_owned()),
                ttl_ms: std::num::NonZeroU64::new(5_000),
            },
        )
        .await
        .expect("create snapshot");

    let listed = harness
        .client
        .list_snapshots(&namespace)
        .page()
        .await
        .expect("list snapshots");
    let retrieved = harness
        .client
        .get_snapshot(&namespace, &created.snapshot_id)
        .await
        .expect("retrieve snapshot");
    assert_eq!(listed.snapshots, vec![retrieved]);
    let records = harness
        .client
        .list_snapshot_records(&namespace)
        .page()
        .await
        .expect("list snapshot records");
    let record = harness
        .client
        .get_snapshot_record(&namespace, &created.snapshot_id)
        .await
        .expect("retrieve snapshot record");
    assert_eq!(records.snapshots, vec![record]);

    harness
        .client
        .delete_snapshot(&namespace, &created.snapshot_id)
        .await
        .expect("delete snapshot");
    let code = |error: ClientError| match error {
        ClientError::Api {
            status, response, ..
        } => (status, response.code),
        other => panic!("expected an API error, got {other:?}"),
    };
    assert_eq!(
        code(
            harness
                .client
                .get_snapshot(&namespace, &created.snapshot_id)
                .await
                .expect_err("a deleted snapshot is not found")
        ),
        (404, "snapshot_not_found".to_owned())
    );
    let record = harness
        .client
        .get_snapshot_record(&namespace, &created.snapshot_id)
        .await
        .expect("a deleted snapshot's record stays until collection");
    assert!(record.deleted_at_ms.is_some());
    harness.server.abort();
}
