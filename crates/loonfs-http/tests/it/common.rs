//! The test host that the HTTP API's integration tests serve the API from,
//! and the helpers that the tests share.

#![allow(
    clippy::result_large_err,
    reason = "test helpers preserve the client's structured error type"
)]

use axum::serve::ListenerExt as _;
use axum::Router;
use loonfs::{DecodedBlockCacheConfig, LoonFs, MetadataCache, RuntimeConfig, SharedObjectStore};
use loonfs_client::{Client, ClientConfig, ClientError, ListOptions, NamespacePath};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBlockCache, GrepService, GrepStepBudget, GrepWorker,
    DEFAULT_GREP_BLOCK_CACHE_DECODED_BYTES,
};
use loonfs_http::{
    AuthPolicy, GrepIndexing, HttpConfig, HttpHandles, HttpMetrics, HttpState, Namespaces,
    Scheduler, SchedulerConfig, SchedulerState, DEFAULT_MAX_CONCURRENT_UPLOADS,
    DEFAULT_MAX_IN_FLIGHT_REQUESTS,
};
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
use loonfs_objectstore::StoreConfig;
use loonfs_test_support::http::raw_agent;
use loonfs_types::{
    ErrorCode, ListPathEntriesResponse, ListSnapshotRecordsResponse, NamespaceId, WriterId,
};
use std::collections::BTreeMap;
use std::io::Read as _;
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
    /// The object store that the host uses in place of the store of
    /// `store`, or `None` for the store of `store`. The host then has no
    /// direct transfers.
    pub(crate) object_store: Option<SharedObjectStore>,
    /// The label of the host's writer ID, to which the host adds a hyphen
    /// and an ID that it generates (see [`WriterId::generate`]).
    pub(crate) writer_id: WriterId,
    pub(crate) auth_token: String,
    pub(crate) content_token_secret: String,
    /// The settings of the host's runtime. The HTTP API serves proxied reads
    /// up to the runtime's `max_read_content_bytes`.
    pub(crate) runtime: RuntimeConfig,
    /// The runtime's metadata cache, or `None` for the runtime's default
    /// cache.
    pub(crate) metadata_cache: Option<MetadataCache>,
    /// Whether the host serves the maintenance API group.
    pub(crate) serves_maintenance: bool,
    pub(crate) max_upload_bytes: u64,
    pub(crate) max_concurrent_uploads: usize,
    pub(crate) max_in_flight_requests: Option<NonZeroUsize>,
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
/// returns its router and its handles. The router has the contract routes,
/// the probe routes and the metrics route. The runtime reports to the
/// recorder of the HTTP API's metrics.
pub(crate) async fn app(config: HostConfig) -> (Router, Host) {
    let (store, direct_transfers) = match config.object_store {
        Some(store) => (store, None),
        None => {
            let configured = config
                .store
                .configured_object_store()
                .expect("build the configured store");
            let direct_transfers = configured.direct_transfers();
            (configured.into_shared(), direct_transfers)
        }
    };
    let writer_id =
        WriterId::generate(&config.writer_id).expect("a test writer label takes the generated ID");
    let metrics = HttpMetrics::new();
    let builder = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id)
        .config(config.runtime.clone())
        .metrics_recorder(metrics.recorder());
    let builder = match config.metadata_cache {
        Some(metadata_cache) => builder.metadata_cache(metadata_cache),
        None => builder,
    };
    let runtime = builder
        .build()
        .await
        .expect("build the host runtime")
        .with_actor(loonfs_test_support::test_actor());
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
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        config.scheduler,
        Arc::clone(&namespaces),
        grep_indexing.clone(),
        metrics.recorder().as_ref(),
    );
    let http = HttpState::new(
        HttpConfig {
            serves_maintenance: config.serves_maintenance,
            max_download_bytes: Some(config.runtime.max_read_content_bytes),
            max_upload_bytes: Some(config.max_upload_bytes),
            max_concurrent_uploads: config.max_concurrent_uploads,
            max_in_flight_requests: config.max_in_flight_requests,
            ..HttpConfig::new(
                config.content_token_secret.into(),
                AuthPolicy::BearerToken(config.auth_token.into()),
            )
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
    let router = loonfs_http::router(http.clone())
        .merge(loonfs_http::probe_routes(&http))
        .merge(loonfs_http::metrics_routes(&http));
    (
        router,
        Host {
            http,
            scheduler,
            store,
        },
    )
}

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
    config.scheduler.makes_collection_pass = false;
    config.scheduler.sends_jobs = false;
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
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path: None,
        },
        loonfs_types::Context::Service,
    )
    .expect("valid client config")
}

/// The longest wait of a test host's graceful shutdown, from the shutdown
/// signal to the end of the runtime's shutdown.
const SHUTDOWN_DEADLINE_MS: u64 = 60_000;

/// A test host that a test stops with a graceful shutdown.
///
/// Unlike [`start_server`], whose task a test aborts, this host shuts down in
/// the order of [`loonfs_http::serve_until_shutdown`]. The listener drains,
/// the writer settles, and the SSD tier of the metadata segment cache, if
/// the host has one, writes the blocks it queued. A test can then stop one
/// host and start another on the same directories.
pub(crate) struct GracefulTestServer {
    pub(crate) client: Client,
    pub(crate) server_url: String,
    shutdown: tokio::sync::oneshot::Sender<()>,
    server: tokio::task::JoinHandle<loonfs::Result<()>>,
}

/// Starts the host of `config` on a loopback port, with its maintenance
/// scheduler, and stops it when the test calls
/// [`GracefulTestServer::shut_down`].
pub(crate) async fn start_graceful_server(config: HostConfig) -> GracefulTestServer {
    let auth_token = config.auth_token.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind listener");
    let addr = listener.local_addr().expect("listener addr");
    let (router, host) = app(config).await;
    let (shutdown, shutdown_signal) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        loonfs_http::serve_until_shutdown(
            &host.http,
            &host.scheduler,
            SHUTDOWN_DEADLINE_MS,
            |stop_accepting| async move {
                axum::serve(listener, router)
                    .with_graceful_shutdown(stop_accepting)
                    .await
                    .expect("serve app");
            },
            async move {
                let _ = shutdown_signal.await;
            },
        )
        .await
    });
    let server_url = format!("http://{addr}");
    GracefulTestServer {
        client: client(&server_url, auth_token),
        server_url,
        shutdown,
        server,
    }
}

impl GracefulTestServer {
    /// Stops the host and reports what settling found. The client goes
    /// first, so its idle connections don't keep the listener open.
    pub(crate) async fn shut_down(self) {
        let Self {
            client,
            shutdown,
            server,
            ..
        } = self;
        drop(client);
        shutdown.send(()).expect("signal shutdown");
        server
            .await
            .expect("host task")
            .expect("graceful shutdown settles");
    }
}

/// The exposition lines of one scrape, keyed by everything left of the
/// value. The scrape drops comment lines. A value that does not parse as a
/// number is a rendering bug and fails here.
pub(crate) fn scrape(server_url: &str, token: Option<&str>) -> Result<BTreeMap<String, f64>, u16> {
    let request = raw_agent().get(&format!("{server_url}/metrics"));
    let request = match token {
        Some(token) => request.set("authorization", &format!("Bearer {token}")),
        None => request,
    };
    let response = match request.call() {
        Ok(response) => response,
        Err(ureq::Error::Status(status, _)) => return Err(status),
        Err(error) => panic!("metrics scrape failed: {error}"),
    };
    assert_eq!(
        response.header("content-type"),
        Some("text/plain; version=0.0.4")
    );
    let mut body = String::new();
    response
        .into_reader()
        .read_to_string(&mut body)
        .expect("read scrape body");
    Ok(body
        .lines()
        .filter(|line| !line.starts_with('#') && !line.is_empty())
        .map(|line| {
            let (series, value) = line
                .rsplit_once(' ')
                .unwrap_or_else(|| panic!("exposition line without a value: {line}"));
            let value: f64 = value
                .parse()
                .unwrap_or_else(|_| panic!("unparsable value in `{line}`"));
            (series.to_owned(), value)
        })
        .collect())
}

pub(crate) fn series(scrape: &BTreeMap<String, f64>, name: &str) -> f64 {
    *scrape
        .get(name)
        .unwrap_or_else(|| panic!("no series `{name}` in the scrape"))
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
        object_store: None,
        writer_id: loonfs_test_support::ids::writer_id(writer_id),
        auth_token: auth_token.to_owned(),
        content_token_secret: content_token_secret.to_owned(),
        runtime: RuntimeConfig {
            min_publish_interval_ms: 0,
            ..RuntimeConfig::default()
        },
        metadata_cache: None,
        serves_maintenance: true,
        max_upload_bytes: loonfs::DEFAULT_MAX_READ_CONTENT_BYTES,
        max_concurrent_uploads: DEFAULT_MAX_CONCURRENT_UPLOADS.get(),
        max_in_flight_requests: Some(DEFAULT_MAX_IN_FLIGHT_REQUESTS),
        grep: GrepMode::IndexAndQueries,
        scheduler: SchedulerConfig::default(),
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
