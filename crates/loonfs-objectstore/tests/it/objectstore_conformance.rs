use crate::provider_env::{
    provider_env_example_contents, AwsS3ConformanceConfig, AzureBlobConformanceConfig,
    CloudflareR2ConformanceConfig, GcpGcsConformanceConfig, AWS_S3_OPTIONAL_VARS,
    AWS_S3_REQUIRED_VARS, AZURE_BLOB_OPTIONAL_VARS, AZURE_BLOB_REQUIRED_VARS,
    CLOUDFLARE_R2_OPTIONAL_VARS, CLOUDFLARE_R2_REQUIRED_VARS, GCP_GCS_OPTIONAL_VARS,
    GCP_GCS_REQUIRED_VARS,
};
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use loonfs_objectstore::azure_blob::AzureBlobStoreConfig;
use loonfs_objectstore::gcs::GcpGcsStoreConfig;
use loonfs_objectstore::keys::{content_blob, content_span};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::presign::{DirectMultipartIssuer, PresignedPartRequest};
use loonfs_objectstore::probe::{run_store_contract_probe, StoreProbeReport};
use loonfs_objectstore::s3_compatible::{AwsS3StoreConfig, CloudflareR2StoreConfig};
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{AssemblySource, GetIfChangedOutcome, ObjectStoreError};
use loonfs_objectstore::{
    AwsS3Credentials, AzureBlobCredentials, ByteRange, CloudflareR2Credentials, GcpGcsCredentials,
    ObjectStore, SharedObjectStore, StoreConfig,
};
use loonfs_objectstore::{ConfiguredObjectStore, MultipartPart};
use loonfs_test_support::ids::page_limit;
use loonfs_types::ProbeStoreResponse;
use loonfs_types::{Checksum, ChecksumAlgorithm, ContentId, Page};
use object_store::client::{HttpClient, HttpConnector, HttpRequestBody, ReqwestConnector};
use std::assert_matches;
use tempfile::TempDir;

const MIB: usize = 1024 * 1024;

fn aws_s3_store() -> SharedObjectStore {
    StoreConfig::AwsS3(aws_s3_config())
        .configured_object_store()
        .expect("create AWS S3 object store")
        .into_shared()
}

fn aws_s3_config() -> AwsS3StoreConfig {
    let config = AwsS3ConformanceConfig::from_env()
        .expect("load AWS S3 real-provider conformance environment");
    AwsS3StoreConfig {
        bucket: config.bucket,
        region: config.region,
        endpoint_url: config.endpoint,
        credentials: AwsS3Credentials::Static {
            access_key_id: config.access_key_id,
            secret_access_key: config.secret_access_key,
            session_token: config.session_token,
        },
        key_prefix: Some(config.prefix),
        force_path_style: false,
    }
}

fn cloudflare_r2_store() -> SharedObjectStore {
    StoreConfig::CloudflareR2(cloudflare_r2_config())
        .configured_object_store()
        .expect("create Cloudflare R2 object store")
        .into_shared()
}

fn cloudflare_r2_config() -> CloudflareR2StoreConfig {
    let config = CloudflareR2ConformanceConfig::from_env()
        .expect("load Cloudflare R2 real-provider conformance environment");
    CloudflareR2StoreConfig {
        bucket: config.bucket,
        endpoint_url: config.endpoint,
        credentials: CloudflareR2Credentials::Static {
            access_key_id: config.access_key_id,
            secret_access_key: config.secret_access_key,
        },
        key_prefix: Some(config.prefix),
    }
}

fn gcp_gcs_store() -> SharedObjectStore {
    let config = GcpGcsConformanceConfig::from_env()
        .expect("load GCP GCS real-provider conformance environment");
    StoreConfig::GcpGcs(GcpGcsStoreConfig {
        bucket: config.bucket,
        credentials: GcpGcsCredentials::ServiceAccountFile {
            path: config.service_account_key_path,
        },
        key_prefix: Some(config.prefix),
    })
    .configured_object_store()
    .expect("create GCP GCS object store")
    .into_shared()
}

fn azure_blob_store() -> SharedObjectStore {
    let config = AzureBlobConformanceConfig::from_env()
        .expect("load Azure Blob Storage real-provider conformance environment");
    StoreConfig::AzureBlob(AzureBlobStoreConfig {
        account_name: config.account_name,
        container: config.container,
        endpoint_url: config.endpoint,
        credentials: AzureBlobCredentials::AccountKey {
            account_key: config.account_key,
        },
        key_prefix: Some(config.prefix),
    })
    .configured_object_store()
    .expect("create Azure Blob Storage object store")
    .into_shared()
}

#[test]
fn provider_env_example_covers_real_provider_contract() {
    let example = provider_env_example_contents().expect("read provider env example");
    for name in AWS_S3_REQUIRED_VARS
        .iter()
        .chain(AWS_S3_OPTIONAL_VARS.iter())
        .chain(CLOUDFLARE_R2_REQUIRED_VARS.iter())
        .chain(CLOUDFLARE_R2_OPTIONAL_VARS.iter())
        .chain(GCP_GCS_REQUIRED_VARS.iter())
        .chain(GCP_GCS_OPTIONAL_VARS.iter())
        .chain(AZURE_BLOB_REQUIRED_VARS.iter())
        .chain(AZURE_BLOB_OPTIONAL_VARS.iter())
    {
        assert!(
            example.contains(name),
            "provider env example should contain {name}"
        );
    }
}

#[tokio::test]
async fn local_fs_passes_the_store_contract_probe() {
    let temp_dir = test_dir("contract-probe");
    let store = LocalFsStore::new(temp_dir.path()).expect("create local object store");
    assert_store_contract_probe_passes(&store).await;
    assert_start_after_contract(&store).await;
    assert_child_prefix_contract(&store).await;
}

#[tokio::test]
async fn local_fs_lists_child_prefixes_inside_its_key_prefix() {
    let temp_dir = test_dir("child-prefixes");
    let store = LocalFsStore::with_key_prefix(temp_dir.path(), Some("tenant-a"))
        .expect("create scoped local object store");
    let neighbour = LocalFsStore::with_key_prefix(temp_dir.path(), Some("tenant-b"))
        .expect("create neighbouring local object store");
    neighbour
        .put_if_absent("outside/1", Bytes::from_static(b"outside"))
        .await
        .expect("write outside the key prefix");

    assert_child_prefix_contract(&store).await;
    store
        .put_if_absent("inside/1", Bytes::from_static(b"inside"))
        .await
        .expect("write inside the key prefix");
    let root = child_page(&store, "", None, 10).await;
    assert_eq!(root.items, ["inside/"]);
    assert_eq!(root.next_cursor, None);
}

#[tokio::test]
async fn local_fs_rejects_path_traversal_keys() {
    let temp_dir = test_dir("invalid-key");
    let store = LocalFsStore::new(temp_dir.path()).expect("create local object store");
    assert_rejects_invalid_keys_consistently(&store).await;
}

#[tokio::test]
async fn local_fs_streamed_write_round_trips() {
    let temp_dir = test_dir("streamed-write");
    let store = LocalFsStore::new(temp_dir.path()).expect("create local object store");
    assert_streamed_write_round_trips(&store).await;
}

#[tokio::test]
async fn local_fs_honours_assembly() {
    let temp_dir = test_dir("assembly");
    let store = LocalFsStore::new(temp_dir.path()).expect("create local object store");
    assert_assembly(
        &store,
        &[(16, 30), (1024, 30)],
        ChecksumAlgorithm::Crc64nvme,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_assembly() {
    let store = aws_s3_store();
    assert_assembly(
        &store,
        &[(1024, 30), (1024, 9 * MIB), (9 * MIB, 9 * MIB)],
        ChecksumAlgorithm::Crc64nvme,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_assembly() {
    let store = cloudflare_r2_store();
    assert_assembly(
        &store,
        &[(1024, 30), (40 * MIB, 90 * MIB), (64 * MIB, 64 * MIB)],
        ChecksumAlgorithm::Crc64nvme,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real GCP GCS credentials"]
async fn gcp_gcs_assembly() {
    let store = gcp_gcs_store();
    assert_assembly(
        &store,
        &[(1024, 30), (9 * MIB, 30)],
        ChecksumAlgorithm::Crc32c,
    )
    .await;
    assert_chained_compose(&store).await;
}

#[tokio::test]
#[ignore = "requires real Azure Blob Storage credentials"]
async fn azure_blob_assembly() {
    let store = azure_blob_store();
    assert_assembly(
        &store,
        &[(1024, 30), (1024, 9 * MIB), (9 * MIB, 9 * MIB)],
        ChecksumAlgorithm::Crc64nvme,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_direct_completion_is_create_only() {
    let configured = StoreConfig::AwsS3(aws_s3_config())
        .configured_object_store()
        .expect("create AWS S3 store");
    assert_direct_completion_is_create_only(configured).await;
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_direct_completion_is_create_only() {
    let configured = StoreConfig::CloudflareR2(cloudflare_r2_config())
        .configured_object_store()
        .expect("create Cloudflare R2 store");
    assert_direct_completion_is_create_only(configured).await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_real_provider_conformance() {
    let store = aws_s3_store();
    assert_provider_conformance(&store).await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_streamed_write_round_trips() {
    let store = aws_s3_store();
    assert_streamed_write_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_streamed_write_round_trips() {
    let store = cloudflare_r2_store();
    assert_streamed_write_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_put_stores_a_trustworthy_checksum() {
    let store = aws_s3_store();
    assert_put_stores_a_trustworthy_checksum(&store, "aws-s3").await;
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_put_stores_a_trustworthy_checksum() {
    let store = cloudflare_r2_store();
    assert_put_stores_a_trustworthy_checksum(&store, "cloudflare-r2").await;
}

#[tokio::test]
#[ignore = "requires real GCP GCS credentials"]
async fn gcp_gcs_put_stores_a_trustworthy_checksum() {
    let store = gcp_gcs_store();
    assert_put_stores_a_trustworthy_checksum(&store, "gcp-gcs").await;
}

#[tokio::test]
#[ignore = "requires real Azure Blob Storage credentials"]
async fn azure_blob_put_stores_a_trustworthy_checksum() {
    let store = azure_blob_store();
    assert_put_stores_a_trustworthy_checksum(&store, "azure-blob").await;
}

#[test]
#[ignore = "requires real AWS S3 credentials"]
fn aws_s3_store_survives_alternating_current_thread_runtimes() {
    // Regression probe for the 30s stall: a provider client driven from two
    // current-thread runtimes parked pooled connections until the client
    // timeout fired. The store-owned IO runtime decouples HTTP driving from
    // caller runtime topology, so alternating runtimes stays fast.
    let store = aws_s3_store();

    let runtime_a = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime a");
    let runtime_b = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime b");

    #[allow(
        clippy::disallowed_methods,
        reason = "bounds a live-provider stall check outside protocol time"
    )]
    let started = std::time::Instant::now();
    let run_id = loonfs_types::generated_id("runtime");
    for round in 0..5u32 {
        let key = format!("runtime-affinity-probe/{run_id}/round-{round}.bin");
        let bytes = Bytes::from(format!("round {round}"));
        runtime_a
            .block_on(store.put_if_absent(&key, bytes))
            .expect("put on runtime a");
        let head = runtime_b
            .block_on(store.head(&key))
            .expect("head on runtime b");
        assert!(head.is_some(), "object should exist after put");
        let body = runtime_a
            .block_on(store.get(&key, None))
            .expect("get on runtime a");
        assert!(body.is_some(), "object body should read back");
        runtime_b
            .block_on(store.delete(&key))
            .expect("delete on runtime b");
    }
    #[allow(
        clippy::disallowed_methods,
        reason = "bounds a live-provider stall check outside protocol time"
    )]
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(25),
        "alternating-runtime ops should never park until the client timeout; took {elapsed:?}"
    );
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_real_provider_conformance() {
    let store = cloudflare_r2_store();
    assert_provider_conformance(&store).await;
}

#[tokio::test]
#[ignore = "requires real GCP GCS credentials"]
async fn gcp_gcs_real_provider_conformance() {
    let store = gcp_gcs_store();
    assert_provider_conformance(&store).await;
}

#[tokio::test]
#[ignore = "requires real GCP GCS credentials"]
async fn gcp_gcs_streamed_write_round_trips() {
    let store = gcp_gcs_store();
    assert_streamed_write_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real AWS S3 credentials"]
async fn aws_s3_get_if_changed_round_trips() {
    let store = aws_s3_store();
    assert_get_if_changed_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real Cloudflare R2 credentials"]
async fn cloudflare_r2_get_if_changed_round_trips() {
    let store = cloudflare_r2_store();
    assert_get_if_changed_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real GCP GCS credentials"]
async fn gcp_gcs_get_if_changed_round_trips() {
    let store = gcp_gcs_store();
    assert_get_if_changed_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real Azure Blob Storage credentials"]
async fn azure_blob_real_provider_conformance() {
    let store = azure_blob_store();
    assert_provider_conformance(&store).await;
}

#[tokio::test]
#[ignore = "requires real Azure Blob Storage credentials"]
async fn azure_blob_streamed_write_round_trips() {
    let store = azure_blob_store();
    assert_streamed_write_round_trips(&store).await;
}

#[tokio::test]
#[ignore = "requires real Azure Blob Storage credentials"]
async fn azure_blob_get_if_changed_round_trips() {
    let store = azure_blob_store();
    assert_get_if_changed_round_trips(&store).await;
}

/// The live provider sweep: the store contract probe, plus the key
/// rejection the probe deliberately leaves to tests.
///
/// The probe is the production surface an operator runs, and running it
/// here is what stops the two from drifting: a contract check changes for
/// production and for this sweep in one edit, or not at all.
async fn assert_provider_conformance(store: &dyn ObjectStore) {
    assert_store_contract_probe_passes(store).await;
    assert_start_after_contract(store).await;
    assert_child_prefix_contract(store).await;
    assert_rejects_invalid_keys_consistently(store).await;
}

/// Checks that a store lists the child prefixes under a prefix in order, one
/// page at a time, resumes after a given child, and leaves out the objects
/// directly under the prefix.
async fn assert_child_prefix_contract(store: &dyn ObjectStore) {
    let run_id = loonfs_types::generated_id("children");
    let prefix = format!("child-prefixes/{run_id}/");
    let keys = [
        "a/1", "a/2/3", "b/1", "b-1/1", "b0/1", "c/1", "c/2", "c/3/4", "c/5/6", "d/1", "direct",
    ]
    .map(|key| format!("{prefix}{key}"));
    for key in &keys {
        store
            .put_if_absent(key, Bytes::from_static(b"listed"))
            .await
            .expect("write child-prefix fixture");
    }
    let children = ["a/", "b-1/", "b/", "b0/", "c/", "d/"].map(|child| format!("{prefix}{child}"));

    let first = child_page(store, &prefix, None, 2).await;
    assert_eq!(first.items, children[..2]);
    let second = child_page(store, &prefix, first.next_cursor.as_deref(), 2).await;
    assert_eq!(second.items, children[2..4]);
    let mut listed = [first.items, second.items].concat();
    let mut cursor = second.next_cursor;
    while let Some(start_after) = cursor {
        let page = child_page(store, &prefix, Some(&start_after), 2).await;
        assert!(page.items.len() <= 2, "{page:?}");
        listed.extend(page.items);
        cursor = page.next_cursor;
    }
    assert_eq!(listed, children);

    let after_child = child_page(store, &prefix, Some(&children[2]), 2).await;
    assert_eq!(after_child.items, children[3..5]);
    let whole = child_page(store, &prefix, None, 10).await;
    assert_eq!(whole.items, children);
    assert_eq!(whole.next_cursor, None);
    let empty = child_page(store, &format!("{prefix}none/"), None, 10).await;
    assert!(empty.items.is_empty());
    assert_eq!(empty.next_cursor, None);
    let unterminated = store
        .list_child_prefixes(prefix.trim_end_matches('/'), None, page_limit(10))
        .await;
    assert_matches!(unterminated, Err(ObjectStoreError::InvalidKey { .. }));

    // An object directly under the prefix can fill a page by itself and
    // become the cursor. Azure starts the next page at the cursor itself, so
    // that page is empty until the listing follows its continuation token.
    // The local store counts no objects against the limit, so it returns the
    // child in the first page.
    let plain = format!("{prefix}plain/");
    let plain_keys = [format!("{plain}a"), format!("{plain}b/1")];
    for key in &plain_keys {
        store
            .put_if_absent(key, Bytes::from_static(b"listed"))
            .await
            .expect("write plain-object fixture");
    }
    let mut listed = Vec::new();
    let mut cursor = None;
    for _ in 0..3 {
        let page = child_page(store, &plain, cursor.as_deref(), 1).await;
        listed.extend(page.items);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(cursor, None, "the listing must finish within three pages");
    assert_eq!(listed, [format!("{plain}b/")]);
    for key in &plain_keys {
        store
            .delete(key)
            .await
            .expect("delete plain-object fixture");
    }

    for key in &keys {
        store
            .delete(key)
            .await
            .expect("delete child-prefix fixture");
    }
}

async fn child_page(
    store: &dyn ObjectStore,
    prefix: &str,
    start_after: Option<&str>,
    limit: u32,
) -> Page<String, String> {
    store
        .list_child_prefixes(prefix, start_after, page_limit(limit))
        .await
        .expect("list child prefixes")
}

/// Checks that every provider resumes after the given key in sorted order.
async fn assert_start_after_contract(store: &dyn ObjectStore) {
    let run_id = loonfs_types::generated_id("list");
    let prefix = format!("start-after/{run_id}/entry-");
    let keys = [
        format!("{prefix}a"),
        format!("{prefix}b"),
        format!("{prefix}c"),
    ];
    for key in &keys {
        store
            .put_if_absent(key, Bytes::from_static(b"listed"))
            .await
            .expect("write start-after fixture");
    }

    let all = store
        .list_prefix_from_stream(&prefix, None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list from prefix start");
    assert_eq!(all, keys);

    let entries = store
        .list_entries_from_stream(&prefix, None)
        .try_collect::<Vec<_>>()
        .await
        .expect("list entries with timestamps");
    assert_eq!(
        entries.iter().map(|entry| &entry.key).collect::<Vec<_>>(),
        keys.iter().collect::<Vec<_>>()
    );
    for entry in entries {
        let metadata = store
            .head(&entry.key)
            .await
            .expect("head listed object")
            .expect("listed object exists");
        match (entry.last_modified_at_ms, metadata.last_modified_at_ms) {
            (Some(listed), Some(head)) => {
                assert!(listed.abs_diff(head) < 1000, "{}", entry.key);
            }
            (listed, head) => assert_eq!(listed, head, "{}", entry.key),
        }
        assert_eq!(entry.size_bytes, metadata.size_bytes, "{}", entry.key);
    }

    let after_exact = store
        .list_prefix_from_stream(&prefix, Some(&keys[0]))
        .try_collect::<Vec<_>>()
        .await
        .expect("list after exact key");
    assert_eq!(after_exact, keys[1..]);

    let between = format!("{prefix}bb");
    let after_gap = store
        .list_prefix_from_stream(&prefix, Some(&between))
        .try_collect::<Vec<_>>()
        .await
        .expect("list after absent key");
    assert_eq!(after_gap, keys[2..]);

    let after_end = format!("{prefix}z");
    let complete = store
        .list_prefix_from_stream(&prefix, Some(&after_end))
        .try_collect::<Vec<_>>()
        .await
        .expect("list after prefix end");
    assert!(complete.is_empty());

    for key in &keys {
        store.delete(key).await.expect("delete start-after fixture");
    }
}

async fn assert_store_contract_probe_passes(store: &dyn ObjectStore) {
    let probe_id = loonfs_types::ProbeId::generate();
    let report = run_store_contract_probe(store, &probe_id).await;
    assert_eq!(report.probe_id, probe_id);
    assert!(
        report
            .checks
            .iter()
            .all(|check| matches!(check.outcome, loonfs_objectstore::StoreProbeOutcome::Passed)),
        "store contract probe {probe_id} did not pass:\n{}",
        probe_report_lines(&report)
    );
}

/// Checks that a direct multipart completion is create-only on a real
/// provider.
///
/// Completing one upload again succeeds, and completing a second upload of
/// other bytes at the same key is refused by the provider, which the store
/// reports as success, so the first object must still be the one stored.
async fn assert_direct_completion_is_create_only(configured: ConfiguredObjectStore) {
    let issuer = configured
        .direct_transfers()
        .and_then(|issuers| issuers.multipart)
        .expect("direct multipart needs a proven endpoint");
    let store = configured.into_shared();
    let key = content_blob(
        &loonfs_test_support::ids::numbered_pool_id(1),
        &ContentId::generate(),
    );
    let http = ReqwestConnector::default()
        .connect(&object_store::ClientOptions::new())
        .expect("HTTP client");
    let first = Bytes::from(vec![b'a'; MIB]);
    let second = Bytes::from(vec![b'b'; MIB]);

    let (first_upload, first_parts, first_checksum) =
        upload_one_part(&*store, &*issuer, &http, &key, &first).await;
    for _ in 0..2 {
        store
            .complete_multipart_upload(&key, &first_upload, &first_parts, &first_checksum)
            .await
            .expect("a completion and its retry succeed");
    }
    let (second_upload, second_parts, second_checksum) =
        upload_one_part(&*store, &*issuer, &http, &key, &second).await;
    store
        .complete_multipart_upload(&key, &second_upload, &second_parts, &second_checksum)
        .await
        .expect("a refused completion is reported as success");

    let stored = store
        .head(&key)
        .await
        .expect("head the completed object")
        .expect("the completed object exists");
    assert_eq!(
        stored.checksum,
        Some(first_checksum),
        "the provider replaced an object on a create-only completion"
    );
    assert_eq!(stored.size_bytes, first.len() as u64);
    store
        .abort_multipart_upload(&key, &second_upload)
        .await
        .expect("abort the refused upload");
    store
        .delete(&key)
        .await
        .expect("delete the completed object");
}

/// Opens a multipart upload at `key`, sends `bytes` as its one part through
/// a presigned part request, and returns the upload, its part, and the
/// whole-object checksum.
async fn upload_one_part(
    store: &dyn ObjectStore,
    issuer: &dyn DirectMultipartIssuer,
    http: &HttpClient,
    key: &str,
    bytes: &Bytes,
) -> (String, Vec<MultipartPart>, Checksum) {
    let upload = store
        .create_multipart_upload(key)
        .await
        .expect("create the multipart upload");
    let checksum = Checksum::compute(store.checksum_algorithm(), bytes);
    let signed = issuer
        .presign_multipart_part(
            PresignedPartRequest {
                object_key: key,
                provider_upload_id: &upload,
                part_number: 1,
                checksum: &checksum,
                ttl: std::time::Duration::from_secs(300),
            },
            signing_time(),
        )
        .await
        .expect("presign the part");
    let mut request = http::Request::builder()
        .method(signed.method.as_str())
        .uri(&signed.url);
    for (name, value) in &signed.headers {
        request = request.header(name, value);
    }
    let response = http
        .execute(
            request
                .body(HttpRequestBody::from(bytes.clone()))
                .expect("part request"),
        )
        .await
        .expect("send the part");
    assert!(
        response.status().is_success(),
        "the part upload failed with {}",
        response.status()
    );
    let etag = response
        .headers()
        .get(http::header::ETAG)
        .and_then(|value| value.to_str().ok())
        .expect("the part upload returns an etag")
        .to_owned();
    let parts = vec![MultipartPart {
        part_number: 1,
        etag,
        checksum: checksum.clone(),
    }];
    (upload, parts, checksum)
}

#[expect(
    clippy::disallowed_methods,
    reason = "a presigned request against a live provider is dated with wall time"
)]
fn signing_time() -> std::time::SystemTime {
    std::time::SystemTime::now()
}

fn probe_report_lines(report: &StoreProbeReport) -> String {
    ProbeStoreResponse::from(report.clone())
        .checks
        .iter()
        .map(|check| format!("  {}", check.check_line()))
        .collect::<Vec<_>>()
        .join("\n")
}

/// Returns the object key used by the stored-checksum test.
fn stored_checksum_test_key() -> String {
    content_blob(
        &loonfs_test_support::ids::numbered_pool_id(1),
        &ContentId::parse("con_4t8707tnf2847v7hprw7sa7d65").expect("valid content id"),
    )
}

/// Verifies that a read with the current compare token returns no bytes, and
/// that a read with an old compare token returns the replacing bytes.
async fn assert_get_if_changed_round_trips<S: ObjectStore>(store: &S) {
    let key = "conformance/get-if-changed.json";
    let absent_key = "conformance/get-if-changed-absent.json";
    let _ = store.delete(key).await;
    let _ = store.delete(absent_key).await;

    let first = store
        .put_if_absent(key, Bytes::from_static(b"one"))
        .await
        .expect("create the test object");
    let first_token = first.etag.expect("compare token");
    assert_eq!(
        store.get_if_changed(key, &first_token).await.expect("read"),
        Some(GetIfChangedOutcome::Unchanged)
    );

    let second = store
        .compare_and_swap(key, &first_token, Bytes::from_static(b"two"))
        .await
        .expect("replace the test object");
    let Some(GetIfChangedOutcome::Changed(body)) =
        store.get_if_changed(key, &first_token).await.expect("read")
    else {
        panic!("a replaced object returns its body");
    };
    assert_eq!(body.bytes, Bytes::from_static(b"two"));
    assert_eq!(body.metadata.etag, second.etag);

    assert_eq!(
        store
            .get_if_changed(absent_key, &first_token)
            .await
            .expect("read"),
        None
    );
    store.delete(key).await.expect("delete the test object");
}

/// Verifies that provider metadata matches the uploaded bytes.
async fn assert_put_stores_a_trustworthy_checksum<S: ObjectStore>(store: &S, provider: &str) {
    let key = stored_checksum_test_key();
    let _ = store.delete(&key).await;

    let payload: Vec<u8> = (0..241_u8).cycle().take(1_000_003).collect();
    store
        .put(
            &key,
            Bytes::from(payload.clone()),
            loonfs_objectstore::PutMode::CreateIfAbsent,
        )
        .await
        .expect("upload object");

    let stored = store.head(&key).await.expect("head the stored checksum");
    assert!(
        stored.is_some(),
        "{provider}: no stored checksum reported after PUT"
    );
    let stored = stored.expect("stored checksum present");
    assert_eq!(
        stored.size_bytes,
        payload.len() as u64,
        "{provider}: stored size does not match the uploaded bytes"
    );
    let checksum = stored.checksum.expect("stored checksum");
    let local = Checksum::compute(store.checksum_algorithm(), &payload);
    assert_eq!(
        checksum, local,
        "{provider}: stored checksum does not match the uploaded bytes"
    );
    store.delete(&key).await.expect("delete the test object");
}

/// The content key a streamed-write exercise writes to and cleans up.
/// The streamed-write test's key, in a pool of its own: the test checks that
/// the key's content prefix is empty afterwards, and the other live tests
/// write to pool 1 at the same time.
fn streamed_write_key() -> String {
    content_blob(
        &loonfs_test_support::ids::numbered_pool_id(2),
        &ContentId::parse("con_2q4fn9t72b93ra3mq3yjjvdhyr").expect("valid content id"),
    )
}

/// Cuts a payload into stream chunks whose boundaries have nothing to do
/// with the store's part size, exactly as an HTTP body's do not.
fn streamed_chunks(payload: &[u8], chunk_bytes: usize) -> loonfs_objectstore::ByteStream {
    let chunks: Vec<Bytes> = payload
        .chunks(chunk_bytes)
        .map(Bytes::copy_from_slice)
        .collect();
    futures::stream::iter(chunks.into_iter().map(Ok)).boxed()
}

/// A proxied write's shape against a real provider: a payload larger than
/// the store's part size, delivered as a stream, must be stored byte-identical
/// and leave the prefix it borrowed empty afterwards.
///
/// Three internal parts is the smallest payload with a middle part, which
/// is where a provider's own rules about non-final part sizes bite.
async fn assert_streamed_write_round_trips<S: ObjectStore>(store: &S) {
    let key = streamed_write_key();
    let _ = store.delete(&key).await;

    let payload_len = 3 * loonfs_objectstore::PROVIDER_MULTIPART_PART_BYTES;
    let payload: Vec<u8> = (0..251_u8)
        .cycle()
        .take(loonfs_types::usize_from_u64(payload_len))
        .collect();
    let expected = Checksum::crc64nvme(&payload);

    let size_bytes = store
        .put_streamed(
            &key,
            streamed_chunks(&payload, 64 * 1024),
            loonfs_objectstore::PutMode::CreateIfAbsent,
        )
        .await
        .expect("streamed write of a multi-part payload");
    assert_eq!(size_bytes, payload_len);

    let read_back = store
        .get(&key, None)
        .await
        .expect("read the streamed object back")
        .expect("streamed object exists");
    assert_eq!(read_back.len() as u64, payload_len);
    assert_eq!(
        Checksum::crc64nvme(&read_back),
        expected,
        "the assembled object must hash to what was streamed into it"
    );

    store.delete(&key).await.expect("delete streamed object");
    let prefix = key
        .rsplit_once('/')
        .expect("content key has a content prefix")
        .0;
    assert!(
        store
            .list_prefix(&format!("{prefix}/"))
            .await
            .expect("list the streamed object's content prefix")
            .is_empty(),
        "a streamed-write exercise leaves nothing behind"
    );
}

async fn assert_assembly<S: ObjectStore>(
    store: &S,
    cases: &[(usize, usize)],
    crc: ChecksumAlgorithm,
) {
    let pool_id = loonfs_test_support::ids::numbered_pool_id(1);
    for &(first_length, second_length) in cases {
        let first = Bytes::from(vec![b'a'; first_length]);
        let second = Bytes::from(vec![b'b'; second_length]);
        let tail = Bytes::from_static(b"tail");
        let payload = [first.as_ref(), second.as_ref(), tail.as_ref()].concat();
        let mut sources = Vec::new();
        for bytes in [first, second] {
            let key = content_blob(&pool_id, &ContentId::generate());
            store
                .put_immutable_verified(&key, bytes.clone())
                .await
                .expect("source");
            sources.push(AssemblySource {
                metadata: store.head(&key).await.expect("head").expect("source"),
                key,
                range: None,
                checksum: Checksum::compute(crc, &bytes),
            });
        }
        let chain = ContentId::generate();
        let key = content_span(&pool_id, &chain, &loonfs_types::SpanObjectId::generate());
        let expected = Checksum::compute(crc, &payload);
        let written = store
            .assemble(
                &key,
                &sources,
                vec![tail.slice(..2), tail.slice(2..)],
                &expected,
            )
            .await
            .expect("assembly");
        assert_chain_lists_only(store, &content_blob(&pool_id, &chain), &key).await;
        assert_eq!(
            store.get(&key, None).await.expect("get").expect("object"),
            payload
        );
        assert_eq!(written.checksum, Some(expected.clone()));
        let stored = store
            .head(&key)
            .await
            .expect("head assembly")
            .expect("assembly");
        assert_eq!(stored.checksum, Some(expected.clone()));
        assert_eq!(stored.size_bytes, payload.len() as u64);
        let unchanged = store
            .assemble(
                &key,
                &[AssemblySource {
                    key: key.clone(),
                    range: None,
                    checksum: expected.clone(),
                    metadata: stored.clone(),
                }],
                Vec::new(),
                &expected,
            )
            .await
            .expect("reassemble an existing span");
        assert_eq!(unchanged, stored);
        assert_put_and_assembly_share_identity(store, &sources, &tail, &payload, &expected).await;
        assert_eq!(
            store
                .assemble(
                    &key,
                    &sources,
                    vec![tail.slice(..2), tail.slice(2..)],
                    &expected
                )
                .await
                .expect("retry")
                .size_bytes,
            payload.len() as u64
        );
        let wrong_key = content_blob(&pool_id, &ContentId::generate());
        assert_matches!(
            store
                .assemble(
                    &wrong_key,
                    &sources,
                    vec![tail],
                    &Checksum::compute(crc, b"wrong")
                )
                .await,
            Err(ObjectStoreError::ChecksumMismatch { .. })
        );
        // A provider that verifies after completion leaves the rejected object
        // for collection; nothing names it, and no writer deletes it.
        let ranged = content_blob(&pool_id, &ContentId::generate());
        sources[0].range = Some(ByteRange {
            start_inclusive: 1,
            end_exclusive: first_length as u64 - 1,
        });
        sources[0].checksum = Checksum::compute(crc, &payload[1..first_length - 1]);
        let ranged_bytes = [&payload[1..first_length - 1], &payload[first_length..]].concat();
        store
            .assemble(
                &ranged,
                &sources,
                vec![Bytes::from_static(b"ta"), Bytes::from_static(b"il")],
                &Checksum::compute(crc, &ranged_bytes),
            )
            .await
            .expect("ranged assembly");
        assert_chain_lists_only(store, &ranged, &ranged).await;
        assert_eq!(
            store
                .get(&ranged, None)
                .await
                .expect("get range")
                .expect("range"),
            ranged_bytes
        );
        store.delete(&ranged).await.expect("delete range");
        sources[0].range = Some(ByteRange {
            start_inclusive: 0,
            end_exclusive: first_length as u64 + 1,
        });
        assert_matches!(
            store
                .assemble(&ranged, &sources, Vec::new(), &expected)
                .await,
            Err(ObjectStoreError::PreconditionFailed { .. })
        );
        assert!(store
            .head(&ranged)
            .await
            .expect("short source creates nothing")
            .is_none());
        store.delete(&sources[0].key).await.expect("delete source");
        assert_matches!(
            store
                .assemble(&ranged, &sources, Vec::new(), &expected)
                .await,
            Err(ObjectStoreError::PreconditionFailed { .. })
        );
        assert!(store
            .head(&ranged)
            .await
            .expect("missing source creates nothing")
            .is_none());
        for source in sources {
            store.delete(&source.key).await.expect("delete source");
        }
        store.delete(&key).await.expect("delete assembly");
    }
}

/// Checks that the only object of the chain whose whole-object key is
/// `chain` is `key`, so an assembly of `key` left no unlisted span object of
/// the chain behind. Lists the directory that holds the chain, because a
/// listing's prefix ends with `/`.
async fn assert_chain_lists_only<S: ObjectStore>(store: &S, chain: &str, key: &str) {
    let (directory, _) = chain.rsplit_once('/').expect("a content key");
    let listed: Vec<String> = store
        .list_prefix(&format!("{directory}/"))
        .await
        .expect("list the content prefix")
        .into_iter()
        .filter(|listed| listed.starts_with(chain))
        .collect();
    assert_eq!(
        listed,
        vec![key.to_owned()],
        "an assembly deletes the intermediates it wrote"
    );
}

async fn assert_put_and_assembly_share_identity<S: ObjectStore>(
    store: &S,
    sources: &[AssemblySource],
    tail: &Bytes,
    payload: &[u8],
    expected: &Checksum,
) {
    let put_key = content_blob(
        &loonfs_test_support::ids::numbered_pool_id(1),
        &ContentId::generate(),
    );
    store
        .put_immutable_verified(&put_key, Bytes::copy_from_slice(payload))
        .await
        .expect("verified put before assembly");
    let put_stored = store.head(&put_key).await.expect("head put").expect("put");
    let assembled = store
        .assemble(&put_key, sources, vec![tail.clone()], expected)
        .await
        .expect("put and assembly share the stored checksum");
    assert_eq!(assembled, put_stored);
    assert_eq!(assembled.checksum, Some(expected.clone()));
    assert_matches!(
        store
            .assemble(
                &put_key,
                sources,
                vec![tail.clone(), Bytes::from_static(b"other")],
                &Checksum::compute(expected.algorithm(), &[payload, b"other"].concat())
            )
            .await,
        Err(ObjectStoreError::DifferentObject { .. })
    );
    assert_eq!(
        store.head(&put_key).await.expect("unchanged put"),
        Some(put_stored)
    );
    store.delete(&put_key).await.expect("delete put");
}

async fn assert_chained_compose<S: ObjectStore>(store: &S) {
    let pool_id = loonfs_test_support::ids::numbered_pool_id(1);
    let mut sources = Vec::new();
    let mut bytes = Vec::new();
    for index in 0..40 {
        let source = Bytes::from(vec![index; MIB / 4]);
        let key = content_blob(&pool_id, &ContentId::generate());
        store
            .put_immutable_verified(&key, source.clone())
            .await
            .expect("source");
        sources.push(AssemblySource {
            metadata: store.head(&key).await.expect("head").expect("source"),
            key,
            range: None,
            checksum: Checksum::crc32c(&source),
        });
        bytes.extend_from_slice(&source);
    }
    let key = content_blob(&pool_id, &ContentId::generate());
    let expected = Checksum::crc32c(&bytes);
    let result = store
        .assemble(&key, &sources, Vec::new(), &expected)
        .await
        .expect("chained compose");
    assert_eq!(result.checksum, Some(expected));
    assert_eq!(
        store.get(&key, None).await.expect("get").expect("object"),
        bytes
    );
    assert_chain_lists_only(store, &key, &key).await;
    store.delete(&key).await.expect("delete result");
    for source in sources {
        store.delete(&source.key).await.expect("delete source");
    }
}

async fn assert_rejects_invalid_keys_consistently(store: &dyn ObjectStore) {
    fn assert_invalid_key<T: std::fmt::Debug>(key: &str, result: Result<T, ObjectStoreError>) {
        let carries_rejected_key = matches!(
            &result,
            Err(ObjectStoreError::InvalidKey { object_key, .. }) if object_key == key
        );
        assert!(
            carries_rejected_key,
            "expected invalid key error for `{key}`, got {result:?}"
        );
    }

    for key in ["../escape", "namespaces//bad", "./escape"] {
        assert_invalid_key(key, store.head(key).await);
        assert_invalid_key(key, store.get(key, None).await);
        assert_invalid_key(
            key,
            store.put_if_absent(key, Bytes::from_static(b"oops")).await,
        );
        assert_invalid_key(
            key,
            store
                .compare_and_swap(key, "etag", Bytes::from_static(b"oops"))
                .await,
        );
        assert_invalid_key(key, store.delete(key).await);
        assert_invalid_key(key, store.list_prefix(key).await);
        assert_invalid_key(
            key,
            store
                .list_prefix_from_stream("valid/", Some(key))
                .try_collect::<Vec<_>>()
                .await,
        );
    }
}

fn test_dir(label: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(&format!("loonfs-objectstore-{label}-"))
        .tempdir()
        .expect("create temp dir")
}
