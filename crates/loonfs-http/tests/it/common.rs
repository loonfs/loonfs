//! The test host that the HTTP API's integration tests serve the API from,
//! and the helpers that the tests share.

#![allow(
    clippy::result_large_err,
    reason = "test helpers preserve the client's structured error type"
)]

use axum::serve::ListenerExt as _;
use axum::Router;
use loonfs::{DecodedBlockCacheConfig, LoonFs, RuntimeConfig, SharedObjectStore};
use loonfs_client::{Client, ClientConfig, ClientError, ListOptions, NamespacePath};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBlockCache, GrepService, GrepStepBudget, GrepWorker,
    DEFAULT_GREP_BLOCK_CACHE_DECODED_BYTES,
};
use loonfs_http::{
    AuthPolicy, GrepIndexing, HttpConfig, HttpHandles, HttpMetrics, HttpState, Namespaces,
    Scheduler, SchedulerConfig, SchedulerState, DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS,
    DEFAULT_MAINTENANCE_INTERVAL_MS, DEFAULT_MAX_CONCURRENT_DOWNLOADS,
    DEFAULT_MAX_CONCURRENT_MAINTENANCE, DEFAULT_MAX_CONCURRENT_UPLOADS,
    DEFAULT_METADATA_RETRY_INTERVAL_MS, DEFAULT_REQUEST_DEADLINE_MS, DEFAULT_ROUND_INTERVAL_MS,
};
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
use loonfs_objectstore::StoreConfig;
use loonfs_types::{
    generated_id, ErrorCode, ListPathEntriesResponse, ListSnapshotRecordsResponse, NamespaceId,
    WriterId,
};
use std::num::NonZeroUsize;
use std::path::PathBuf;
use std::sync::Arc;

pub(crate) async fn collect_path_entries(
    client: &Client,
    spec: &NamespacePath,
    options: &ListOptions,
) -> loonfs_client::Result<ListPathEntriesResponse> {
    let mut pager = client.list_with_options(spec, options);
    let mut response = pager.next().await.expect("first page")?;
    while let Some(page) = pager.next().await {
        let page = page?;
        response.head_seq = page.head_seq;
        response.entries.extend(page.entries);
        response.next_cursor = page.next_cursor;
    }
    Ok(response)
}

pub(crate) async fn collect_snapshot_records(
    client: &Client,
    namespace_id: &NamespaceId,
) -> loonfs_client::Result<ListSnapshotRecordsResponse> {
    let mut pager = client.list_snapshot_records(namespace_id);
    let mut response = pager.next().await.expect("first page")?;
    while let Some(page) = pager.next().await {
        let page = page?;
        response.snapshots.extend(page.snapshots);
        response.next_cursor = page.next_cursor;
    }
    Ok(response)
}

/// Asserts that `result` failed with an API error of `expected_status` and
/// `code`.
pub(crate) fn assert_api_code<T: std::fmt::Debug>(
    result: Result<T, ClientError>,
    expected_status: u16,
    code: ErrorCode,
) {
    match result.expect_err("request should fail") {
        ClientError::Api {
            status, response, ..
        } => {
            assert_eq!(status, expected_status);
            assert_eq!(response.code, code.as_str());
        }
        other => panic!("expected API error, got {other:?}"),
    }
}

/// The grep that a test host composes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum GrepMode {
    /// No grep routes and no index builds.
    Disabled,
    /// The index routes, and the index builds of the host's sessions.
    Index,
    /// The index routes, the index builds and the grep queries.
    IndexAndQueries,
}

/// The settings of a test host. [`test_config`] returns the reference
/// server's defaults, with the exceptions that its documentation lists.
pub(crate) struct HostConfig {
    pub(crate) store: StoreConfig,
    /// The start of the host's writer ID, to which the host adds a hyphen
    /// and an ID that it generates, as the reference server does.
    pub(crate) writer_id: WriterId,
    pub(crate) auth_token: String,
    pub(crate) content_token_secret: String,
    /// The settings of the host's runtime. The HTTP API serves proxied reads
    /// up to the runtime's `max_read_content_bytes`.
    pub(crate) runtime: RuntimeConfig,
    pub(crate) max_upload_bytes: u64,
    pub(crate) grep: GrepMode,
    pub(crate) scheduler: SchedulerConfig,
}

/// The handles of a test host that [`app`] built.
pub(crate) struct Host {
    pub(crate) http: HttpState,
    /// The maintenance scheduler, which [`app`] doesn't start.
    pub(crate) scheduler: Scheduler,
    /// The object store that the host reads and writes, for a test that
    /// opens its own handles beside the host.
    pub(crate) store: SharedObjectStore,
}

/// Composes the HTTP API over a new runtime on the store of `config`, and
/// returns its router and its handles.
pub(crate) async fn app(config: HostConfig) -> (Router, Host) {
    let configured = config
        .store
        .configured_object_store()
        .expect("build the configured store");
    let direct_transfers = configured.direct_transfers();
    let store = configured.into_shared();
    let writer_id = WriterId::parse(format!(
        "{}-{}",
        config.writer_id.as_str(),
        generated_id("srv")
    ))
    .expect("a test writer ID takes the generated ID");
    let runtime = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id)
        .config(config.runtime.clone())
        .build()
        .await
        .expect("build the host runtime");
    let grep_indexing = match config.grep {
        GrepMode::Disabled => None,
        GrepMode::Index | GrepMode::IndexAndQueries => Some(GrepIndexing::new(
            GrepWorker::new(
                runtime.object_store(),
                runtime.read_only(),
                GrepStepBudget::default(),
            ),
            GramIndexBuildPolicy::default(),
        )),
    };
    let grep_service = match config.grep {
        GrepMode::Disabled | GrepMode::Index => None,
        GrepMode::IndexAndQueries => {
            Some(Arc::new(GrepService::new(Arc::new(GrepBlockCache::new(
                DecodedBlockCacheConfig::new(DEFAULT_GREP_BLOCK_CACHE_DECODED_BYTES),
            )))))
        }
    };
    let metrics = HttpMetrics::new();
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        config.scheduler,
        Arc::clone(&namespaces),
        grep_indexing.clone(),
        metrics.recorder().as_ref(),
    );
    let http = HttpState::new(
        HttpConfig {
            serves_maintenance: true,
            max_download_bytes: Some(config.runtime.max_read_content_bytes),
            max_upload_bytes: Some(config.max_upload_bytes),
            max_concurrent_uploads: DEFAULT_MAX_CONCURRENT_UPLOADS.get(),
            max_concurrent_downloads: DEFAULT_MAX_CONCURRENT_DOWNLOADS.get(),
            max_in_flight_requests: Some(MAX_IN_FLIGHT_REQUESTS),
            content_token_secret: config.content_token_secret.into(),
            request_deadline_ms: DEFAULT_REQUEST_DEADLINE_MS,
            auth_policy: AuthPolicy::BearerToken(config.auth_token.into()),
        },
        HttpHandles {
            maintenance: runtime.maintenance(),
            runtime,
            namespaces,
            direct_transfers,
            grep_service,
            grep_indexing,
            metrics,
            usage_recorder: None,
        },
    );
    (
        loonfs_http::router(http.clone()),
        Host {
            http,
            scheduler,
            store,
        },
    )
}

/// The reference server's default of its `max_in_flight_requests` setting.
const MAX_IN_FLIGHT_REQUESTS: NonZeroUsize = NonZeroUsize::new(256).unwrap();

pub(crate) struct TestServer {
    pub(crate) client: Client,
    pub(crate) server_url: String,
    /// The object store the server reads and writes, for a test that opens
    /// its own handles beside the server.
    pub(crate) store: SharedObjectStore,
    pub(crate) store_root: Option<PathBuf>,
    pub(crate) store_key_prefix: Option<String>,
    pub(crate) server: tokio::task::JoinHandle<()>,
}

// The server runs as a task on the test's own runtime, and the tests call it
// through the blocking `ureq` agent as well as the async client. A blocking
// call holds its worker thread until the response arrives, so the tests run
// with `flavor = "multi_thread"` to give the server a second worker.
//
// The server never shuts down gracefully, and a test stops it by aborting its
// task. It starts its maintenance scheduler, whose session steps run at the
// maintenance interval, and turns off both halves of the scheduler's round,
// so a round's traffic never reaches a test's request counts.
pub(crate) async fn start_server(mut config: HostConfig) -> TestServer {
    config.scheduler.collection_pass = false;
    config.scheduler.send_operations = false;
    let (store_root, store_key_prefix) = match &config.store {
        StoreConfig::LocalFs(LocalFsStoreConfig { root, key_prefix }) => {
            (Some(PathBuf::from(root)), key_prefix.clone())
        }
        _ => (None, None),
    };
    let auth_token = config.auth_token.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let (router, host) = app(config).await;
    let store = host.store.clone();
    let server = tokio::spawn(async move {
        let _scheduler = host.scheduler.start();
        // A streamed response leaves in more than one segment, and Nagle's
        // algorithm would hold each later segment for the client's delayed
        // acknowledgement.
        let listener = listener.tap_io(|stream| {
            stream.set_nodelay(true).expect("set `TCP_NODELAY`");
        });
        axum::serve(listener, router).await.expect("serve app");
    });
    let server_url = format!("http://{addr}");

    TestServer {
        client: client(&server_url, auth_token),
        server_url,
        store,
        store_root,
        store_key_prefix,
        server,
    }
}

/// Builds a client of the server at `server_url`.
fn client(server_url: &str, auth_token: String) -> Client {
    Client::new(
        ClientConfig {
            server_url: server_url.to_owned(),
            auth_token: Some(auth_token.into()),
            actor: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path: None,
        },
        loonfs_types::Context::Service,
    )
    .expect("valid client config")
}

/// Returns the settings of a test host over `store`, which are the reference
/// server's defaults except for three. The runtime starts each publication at
/// once (`min_publish_interval_ms` is 0), the host composes grep with its
/// queries, and the host labels no store kind and no trace mode.
pub(crate) fn test_config(
    store: StoreConfig,
    auth_token: &str,
    content_token_secret: &str,
    writer_id: &str,
) -> HostConfig {
    HostConfig {
        store,
        writer_id: loonfs_test_support::ids::writer_id(writer_id),
        auth_token: auth_token.to_owned(),
        content_token_secret: content_token_secret.to_owned(),
        runtime: RuntimeConfig {
            min_publish_interval_ms: 0,
            ..RuntimeConfig::default()
        },
        max_upload_bytes: loonfs::DEFAULT_MAX_READ_CONTENT_BYTES,
        grep: GrepMode::IndexAndQueries,
        scheduler: SchedulerConfig {
            max_concurrent_maintenance: DEFAULT_MAX_CONCURRENT_MAINTENANCE,
            maintenance_interval_ms: DEFAULT_MAINTENANCE_INTERVAL_MS,
            metadata_retry_interval_ms: DEFAULT_METADATA_RETRY_INTERVAL_MS,
            round_interval_ms: DEFAULT_ROUND_INTERVAL_MS,
            idle_session_close_after_ms: DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS,
            collection_pass: true,
            send_operations: true,
        },
    }
}

pub(crate) mod http_split_support {
    use loonfs_client::{Client, PutFileOptions};
    use loonfs_types::{
        CompleteUploadBody, ContentRef, ContentToken, CreateUploadBody, DestinationBehavior,
        NamespaceId, UploadSessionStatus,
    };

    use super::HostConfig;
    use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
    use loonfs_objectstore::StoreConfig;

    use loonfs_test_support::http::raw_agent;

    pub(crate) const TEST_CONTENT_TOKEN_SECRET: &str = "test-content-token-secret";

    pub(crate) fn replace_file_options() -> PutFileOptions {
        PutFileOptions {
            behavior: DestinationBehavior::Replace,
            ..Default::default()
        }
    }

    pub(crate) fn test_config(
        store_root: std::path::PathBuf,
        writer_id: &str,
        key_prefix: &str,
    ) -> HostConfig {
        super::test_config(
            StoreConfig::LocalFs(LocalFsStoreConfig {
                root: store_root.display().to_string(),
                key_prefix: Some(key_prefix.to_owned()),
            }),
            "test-token",
            TEST_CONTENT_TOKEN_SECRET,
            writer_id,
        )
    }

    pub(crate) fn send_commit_json(
        server_url: &str,
        namespace_id: &NamespaceId,
        request: &impl serde::Serialize,
    ) -> Result<ureq::Response, Box<ureq::Error>> {
        raw_agent()
            .post(&format!(
                "{server_url}/v0/namespaces/{namespace_id}/commits"
            ))
            .set("authorization", "Bearer test-token")
            .set("Loonfs-Context", "service")
            .set("Loonfs-Actor", "test-actor")
            .send_json(request)
            .map_err(Box::new)
    }

    pub(crate) struct StagedUpload {
        pub(crate) content_ref: ContentRef,
        pub(crate) content_token: Option<ContentToken>,
    }

    pub(crate) async fn stage_uploaded_content(
        client: &Client,
        namespace_id: &NamespaceId,
        file_bytes: &[u8],
    ) -> StagedUpload {
        let begin = client
            .create_upload(namespace_id, &CreateUploadBody::ServiceProxied {})
            .await
            .expect("begin upload");
        client
            .put_upload_content(namespace_id, &begin.upload_id, file_bytes)
            .await
            .expect("upload content");
        let complete = client
            .complete_upload(
                namespace_id,
                &begin.upload_id,
                &CompleteUploadBody::ServiceProxied {},
            )
            .await
            .expect("complete upload");
        let UploadSessionStatus::Completed {
            content_ref,
            content_token,
            ..
        } = complete.status
        else {
            panic!("completion reports a completed session")
        };
        StagedUpload {
            content_ref,
            content_token,
        }
    }

    pub(crate) fn content_token(completed: &StagedUpload) -> ContentToken {
        completed
            .content_token
            .clone()
            .expect("completed upload carries token")
    }
}
