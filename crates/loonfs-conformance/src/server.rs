//! Starts a local host of the LoonFS HTTP API for SDK conformance tests,
//! composed from `loonfs-http` as any host of the API is.

use async_trait::async_trait;
use axum::extract::{Path as AxumPath, RawQuery, State};
use axum::http::header::{ETAG, RANGE};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, put};
use axum::serve::ListenerExt as _;
use axum::Router;
use bytes::Bytes;
use loonfs::{ConfiguredObjectStoreKind, LoonFs, RuntimeConfig, TraceMode};
use loonfs_http::{
    probe_routes, router, AuthPolicy, HttpConfig, HttpHandles, HttpMetrics, HttpState, Namespaces,
    Scheduler, SchedulerConfig, SchedulerState,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::presign::{
    DirectGetIssuer, DirectMultipartIssuer, DirectPutIssuer, DirectTransferIssuers,
    PresignedGetRequest, PresignedPartRequest, PresignedPutRequest, PresignedUrl,
};
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_objectstore::{ByteRange, ObjectStoreError, SharedObjectStore};
use loonfs_test_support::stores::{FakeMultipartStore, MultipartChecksumEnforcement};
use loonfs_types::{ChecksumAlgorithm, WriterId};
use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tempfile::TempDir;
use thiserror::Error;
use tokio::task::JoinHandle;

/// Bearer token accepted by the conformance server.
pub const AUTH_TOKEN: &str = "conformance-test-token";

/// The secret that the conformance server signs content tokens with.
const CONTENT_TOKEN_SECRET: &str = "conformance-content-token-secret";

/// The label of the conformance server's writer ID.
const WRITER_ID_LABEL: &str = "loonfs-conformance";

const DIRECT_PUT_MAX_BYTES: u64 = 64 * 1024 * 1024;
const PROXY_UPLOAD_MAX_BYTES: u64 = 6 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum StoreShape {
    #[default]
    S3,
    Gcs,
}

impl StoreShape {
    pub fn checksum_algorithm(self) -> ChecksumAlgorithm {
        match self {
            Self::S3 => ChecksumAlgorithm::Crc64nvme,
            Self::Gcs => ChecksumAlgorithm::Crc32c,
        }
    }
}

/// A running conformance API and transfer service.
#[derive(Debug)]
pub struct ConformanceServer {
    /// Base URL for the HTTP API.
    pub base_url: String,
    server_task: JoinHandle<()>,
    provider_task: JoinHandle<()>,
    _temp_dir: TempDir,
}

impl Drop for ConformanceServer {
    fn drop(&mut self) {
        self.server_task.abort();
        self.provider_task.abort();
    }
}

/// Failure to start a conformance server.
#[derive(Debug, Error)]
pub enum ConformanceServerError {
    /// A listener could not bind or report its address.
    #[error("failed to bind conformance server: {source}")]
    Bind {
        /// Socket error.
        source: io::Error,
    },
    /// The temporary store or the host's runtime could not be built.
    #[error("failed to configure conformance server: {message}")]
    Config {
        /// Configuration failure.
        message: String,
    },
    /// The API did not answer its health endpoint successfully.
    #[error("conformance server health check failed: {source}")]
    HealthCheck {
        /// HTTP client error.
        source: reqwest::Error,
    },
}

/// Starts a conformance API and its loopback transfer service.
pub async fn start_server(shape: StoreShape) -> Result<ConformanceServer, ConformanceServerError> {
    let api_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|source| ConformanceServerError::Bind { source })?;
    let provider_listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .map_err(|source| ConformanceServerError::Bind { source })?;
    let api_address = api_listener
        .local_addr()
        .map_err(|source| ConformanceServerError::Bind { source })?;
    let provider_address = provider_listener
        .local_addr()
        .map_err(|source| ConformanceServerError::Bind { source })?;

    let temp_dir = tempfile::tempdir().map_err(config_error)?;
    let store_root = temp_dir.path().join("store");
    let inner = LocalFsStore::with_checksum_algorithm(&store_root, shape.checksum_algorithm())
        .map_err(config_error)?;
    let (shared_store, multipart_store): (SharedObjectStore, _) = match shape {
        StoreShape::S3 => {
            let store = Arc::new(FakeMultipartStore::with_enforcement(
                inner,
                MultipartChecksumEnforcement::Precondition,
            ));
            (store.clone(), Some(store))
        }
        StoreShape::Gcs => (Arc::new(inner), None),
    };

    let provider_router = transfer_router(shared_store.clone(), multipart_store);
    let issuer = Arc::new(LoopbackIssuer {
        base_url: format!("http://{provider_address}"),
    });
    let transfers = DirectTransferIssuers {
        get: issuer.clone(),
        put: Some(issuer.clone()),
        multipart: match shape {
            StoreShape::S3 => Some(issuer),
            StoreShape::Gcs => None,
        },
    };

    let (api_router, scheduler) = host(shared_store, transfers).await?;
    let provider_task = tokio::spawn(async move {
        axum::serve(provider_listener, provider_router)
            .await
            .expect("the conformance transfer server should serve until it is aborted");
    });
    let server_task = tokio::spawn(async move {
        // The loops stop when the task is aborted, which drops their handle.
        let _scheduler = scheduler.start();
        // A streamed response leaves in more than one segment, and Nagle's
        // algorithm would hold each later segment for the client's delayed
        // acknowledgement.
        let api_listener = api_listener.tap_io(|stream| {
            stream
                .set_nodelay(true)
                .expect("a loopback connection should take `TCP_NODELAY`");
        });
        axum::serve(api_listener, api_router)
            .await
            .expect("the conformance API server should serve until it is aborted");
    });

    // The server exists before the health check, so a failed check drops it
    // and its drop aborts both tasks.
    let server = ConformanceServer {
        base_url: format!("http://{api_address}"),
        server_task,
        provider_task,
        _temp_dir: temp_dir,
    };
    health_check(api_address)
        .await
        .map_err(|source| ConformanceServerError::HealthCheck { source })?;
    Ok(server)
}

async fn health_check(address: std::net::SocketAddr) -> Result<(), reqwest::Error> {
    reqwest::get(format!("http://{address}/health"))
        .await?
        .error_for_status()?;
    Ok(())
}

fn config_error(error: impl std::fmt::Display) -> ConformanceServerError {
    ConformanceServerError::Config {
        message: error.to_string(),
    }
}

/// Composes the HTTP API over a new runtime on `store`, and returns the
/// contract routes with the probe routes, and the maintenance scheduler,
/// which the caller starts.
///
/// The host takes the library's defaults, except that it accepts proxied
/// uploads up to [`PROXY_UPLOAD_MAX_BYTES`], so the cases reach the limit
/// with a small body. It composes no grep, and signs direct transfers with
/// `direct_transfers`, the loopback issuers.
async fn host(
    store: SharedObjectStore,
    direct_transfers: DirectTransferIssuers,
) -> Result<(Router, Scheduler), ConformanceServerError> {
    let metrics = HttpMetrics::new();
    let label = WriterId::parse(WRITER_ID_LABEL).map_err(config_error)?;
    let runtime = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(WriterId::generate(&label).map_err(config_error)?)
        .config(RuntimeConfig {
            trace_mode: TraceMode::Remote,
            ..RuntimeConfig::default()
        })
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .metrics_recorder(metrics.recorder())
        .build()
        .await
        .map_err(config_error)?;
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        SchedulerConfig::default(),
        Arc::clone(&namespaces),
        None,
        metrics.recorder().as_ref(),
    );
    let state = HttpState::new(
        HttpConfig {
            max_upload_bytes: Some(PROXY_UPLOAD_MAX_BYTES),
            ..HttpConfig::new(
                CONTENT_TOKEN_SECRET.into(),
                AuthPolicy::BearerToken(AUTH_TOKEN.into()),
            )
        },
        HttpHandles {
            maintenance: runtime.maintenance(),
            runtime,
            namespaces,
            direct_transfers: Some(direct_transfers),
            grep_service: None,
            grep_indexing: None,
            metrics,
            usage_recorder: None,
        },
    );
    Ok((router(state.clone()).merge(probe_routes(&state)), scheduler))
}

#[derive(Debug)]
struct LoopbackIssuer {
    base_url: String,
}

fn presigned_expires_at_ms(now: SystemTime) -> u64 {
    let expiry = now + Duration::from_secs(3600);
    expiry
        .duration_since(UNIX_EPOCH)
        .map(loonfs_types::saturating_duration_ms)
        .unwrap_or(0)
}

/// Carries the `Range` a provider signs in the URL, so the object route
/// refuses a request for any other range, as a provider does.
#[async_trait]
impl DirectGetIssuer for LoopbackIssuer {
    async fn presign_get(
        &self,
        request: PresignedGetRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl, ObjectStoreError> {
        let url = format!("{}/objects/{}", self.base_url, request.object_key);
        let signed = request.range_header();
        Ok(PresignedUrl {
            method: "GET".to_owned(),
            url: match &signed {
                Some(range) => format!("{url}?signed={range}"),
                None => url,
            },
            headers: signed
                .map(|range| ("range".to_owned(), range))
                .into_iter()
                .collect(),
            expires_at_ms: presigned_expires_at_ms(now),
        })
    }
}

#[async_trait]
impl DirectPutIssuer for LoopbackIssuer {
    fn max_content_bytes(&self) -> u64 {
        DIRECT_PUT_MAX_BYTES
    }

    async fn presign_put(
        &self,
        request: PresignedPutRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl, ObjectStoreError> {
        Ok(PresignedUrl {
            method: "PUT".to_owned(),
            url: format!("{}/objects/{}", self.base_url, request.object_key),
            headers: BTreeMap::new(),
            expires_at_ms: presigned_expires_at_ms(now),
        })
    }
}

#[async_trait]
impl DirectMultipartIssuer for LoopbackIssuer {
    async fn presign_multipart_part(
        &self,
        request: PresignedPartRequest<'_>,
        now: SystemTime,
    ) -> Result<PresignedUrl, ObjectStoreError> {
        Ok(PresignedUrl {
            method: "PUT".to_owned(),
            url: format!(
                "{}/multipart/{}/{}",
                self.base_url, request.provider_upload_id, request.part_number
            ),
            headers: BTreeMap::new(),
            expires_at_ms: presigned_expires_at_ms(now),
        })
    }
}

type ConformanceStore = FakeMultipartStore<LocalFsStore>;

fn transfer_router(
    store: SharedObjectStore,
    multipart_store: Option<Arc<ConformanceStore>>,
) -> Router {
    let mut router = Router::new()
        .route("/objects/{*key}", get(get_object).put(put_object))
        .with_state(store);
    if let Some(store) = multipart_store {
        router = router.merge(
            Router::new()
                .route("/multipart/{upload_id}/{part_number}", put(put_part))
                .with_state(store),
        );
    }
    router.layer(axum::extract::DefaultBodyLimit::disable())
}

async fn get_object(
    State(store): State<SharedObjectStore>,
    AxumPath(key): AxumPath<String>,
    RawQuery(query): RawQuery,
    headers: HeaderMap,
) -> Response {
    let signed = query
        .as_deref()
        .and_then(|query| query.strip_prefix("signed="));
    if headers.get(RANGE).and_then(|value| value.to_str().ok()) != signed {
        return StatusCode::FORBIDDEN.into_response();
    }
    let range = signed.and_then(signed_range);
    let status = match range {
        Some(_) => StatusCode::PARTIAL_CONTENT,
        None => StatusCode::OK,
    };
    match store.get(&key, range).await {
        Ok(Some(bytes)) => (status, bytes).into_response(),
        Ok(None) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

/// Reads `bytes={first}-{last}` as the half-open range it names.
fn signed_range(value: &str) -> Option<ByteRange> {
    let (first, last) = value.strip_prefix("bytes=")?.split_once('-')?;
    Some(ByteRange {
        start_inclusive: first.parse().ok()?,
        end_exclusive: last.parse::<u64>().ok()?.checked_add(1)?,
    })
}

async fn put_object(
    State(store): State<SharedObjectStore>,
    AxumPath(key): AxumPath<String>,
    body: Bytes,
) -> Response {
    match store.put_if_absent(&key, body).await {
        Ok(_) => StatusCode::OK.into_response(),
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            StatusCode::PRECONDITION_FAILED.into_response()
        }
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}

async fn put_part(
    State(store): State<Arc<ConformanceStore>>,
    AxumPath((upload_id, part_number)): AxumPath<(String, u32)>,
    body: Bytes,
) -> Response {
    match store.upload_part(&upload_id, part_number, &body) {
        Ok(etag) => (StatusCode::OK, [(ETAG, etag)]).into_response(),
        Err(ObjectStoreError::NotFound { .. }) => StatusCode::NOT_FOUND.into_response(),
        Err(error) => (StatusCode::INTERNAL_SERVER_ERROR, error.to_string()).into_response(),
    }
}
