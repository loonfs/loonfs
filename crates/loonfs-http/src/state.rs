//! Host-supplied config and handles for HTTP requests, and the table of
//! writer sessions that a host keeps open.

use crate::http::ApiResponseError;
use crate::{GrepIndexing, HttpMetrics, RequestLimit, UsageRecorder};
use futures::future::{BoxFuture, Shared};
use futures::FutureExt as _;
use loonfs::{CloseNamespaceReport, LoonFs, Maintenance, Namespace, SessionEnd, Writable};
use loonfs_grep::GrepService;
use loonfs_objectstore::presign::DirectTransferIssuers;
use loonfs_types::{Context, MonotonicTimer, NamespaceId, SecretString};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Semaphore;

/// How the HTTP API authenticates a request to a contract route, or to a
/// host route wrapped with [`authenticate_routes`](crate::authenticate_routes)
/// ([Authentication and transport](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#authentication-and-transport)).
#[derive(Clone, Debug)]
pub enum AuthPolicy {
    /// Admits every request without checking credentials.
    Open,
    /// Requires the `Authorization: Bearer <token>` header with this token,
    /// and refuses any other request with 401 `unauthorized` before the
    /// request's headers, query, or body are parsed.
    BearerToken(SecretString),
}

/// The default of [`HttpConfig::max_concurrent_uploads`], which the CLI's
/// embedded profile uses.
pub const DEFAULT_MAX_CONCURRENT_UPLOADS: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// The default of [`HttpConfig::max_concurrent_downloads`], which the CLI's
/// embedded profile uses.
pub const DEFAULT_MAX_CONCURRENT_DOWNLOADS: NonZeroUsize = NonZeroUsize::new(16).unwrap();
/// The default of [`HttpConfig::request_deadline_ms`], which the CLI's
/// embedded profile uses.
pub const DEFAULT_REQUEST_DEADLINE_MS: u64 = 60_000;
/// The default of [`HttpConfig::max_in_flight_requests`].
pub const DEFAULT_MAX_IN_FLIGHT_REQUESTS: NonZeroUsize = NonZeroUsize::new(256).unwrap();

/// The config that a host sets for the HTTP API: the API groups it serves,
/// its transfer and request limits, its content token secret, and its
/// authentication.
#[derive(Clone, Debug)]
pub struct HttpConfig {
    /// Whether the HTTP API serves the maintenance API group. The jobs that
    /// publish run as the namespace's writer, through
    /// [`HttpHandles::namespaces`], and the host runs any background
    /// maintenance itself.
    pub serves_maintenance: bool,
    /// Largest content a service-proxied read returns, or `None` for no limit.
    pub max_download_bytes: Option<u64>,
    /// Largest body a service-proxied upload accepts, or `None` for no limit.
    pub max_upload_bytes: Option<u64>,
    /// Service-proxied uploads that the HTTP API streams at once, shared by
    /// every caller. An upload beyond the limit fails with 503 `server_busy`,
    /// and 0 refuses every proxied upload. The capability document reports
    /// the value as `upload.service_proxied.max_concurrent_requests`
    /// ([The capability document](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#21-the-capability-document)).
    pub max_concurrent_uploads: usize,
    /// Service-proxied content reads that the HTTP API streams at once,
    /// shared by every caller. A read holds its slot until its response body
    /// finishes or is dropped, a read beyond the limit fails with 503
    /// `server_busy`, and 0 refuses every proxied read. The capability
    /// document reports the value as
    /// `download.service_proxied.max_concurrent_requests`
    /// ([The capability document](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#21-the-capability-document)).
    pub max_concurrent_downloads: usize,
    /// Most requests the HTTP API serves at once, or `None` for no limit.
    pub max_in_flight_requests: Option<NonZeroUsize>,
    /// The secret that the HTTP API signs a completed upload's content token
    /// with, and that a commit checks each content token against
    /// ([Content references and tokens](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#content-references-and-tokens)).
    /// A server that accepts commits with tokens that another server issued
    /// needs that server's secret, and changing the secret makes the tokens
    /// already issued fail.
    pub content_token_secret: SecretString,
    /// Milliseconds that a request runs before the HTTP API cancels it and
    /// returns 503 `outcome_unknown` with cause `deadline`. Content reads,
    /// proxied uploads, maintenance jobs, the close of a writer
    /// session, and the store probe aren't cancelled.
    pub request_deadline_ms: u64,
    /// How the HTTP API authenticates requests.
    pub auth_policy: AuthPolicy,
}

impl HttpConfig {
    /// Builds the config of an HTTP API that signs content tokens with
    /// `content_token_secret` and authenticates requests under `auth_policy`,
    /// with the library's defaults for everything else.
    ///
    /// The two inputs have no default, because a secret and an
    /// authentication policy are the host's decisions. The defaults serve the
    /// maintenance API group, cap proxied reads and uploads at
    /// [`loonfs::DEFAULT_MAX_READ_CONTENT_BYTES`], the runtime's default read
    /// cap, and take the other limits from the `DEFAULT_*` constants of this
    /// crate. A host whose runtime has another read cap
    /// ([`RuntimeConfig::max_read_content_bytes`](loonfs::RuntimeConfig::max_read_content_bytes))
    /// sets [`Self::max_download_bytes`] to that cap.
    pub fn new(content_token_secret: SecretString, auth_policy: AuthPolicy) -> Self {
        Self {
            serves_maintenance: true,
            max_download_bytes: Some(loonfs::DEFAULT_MAX_READ_CONTENT_BYTES),
            max_upload_bytes: Some(loonfs::DEFAULT_MAX_READ_CONTENT_BYTES),
            max_concurrent_uploads: DEFAULT_MAX_CONCURRENT_UPLOADS.get(),
            max_concurrent_downloads: DEFAULT_MAX_CONCURRENT_DOWNLOADS.get(),
            max_in_flight_requests: Some(DEFAULT_MAX_IN_FLIGHT_REQUESTS),
            content_token_secret,
            request_deadline_ms: DEFAULT_REQUEST_DEADLINE_MS,
            auth_policy,
        }
    }
}

/// The handles that a host supplies to the HTTP API: its table of writer
/// sessions, which has the host's one runtime over one store, and the handles
/// that the runtime doesn't have.
pub struct HttpHandles {
    /// The writer sessions that every write request opens its namespace's
    /// writable handle through. A request whose session another writer
    /// fenced returns `writer_fenced` (see [`WriterSessions::open`]).
    /// Deleting a namespace drops its session, and enabling or disabling its
    /// grep index marks the session for the host's maintenance. A host
    /// passes a [`Namespaces`] table.
    ///
    /// The HTTP API takes three things from the table, so that a host states
    /// each once. The table's runtime is the runtime that the HTTP API reads
    /// with, creates and forks namespaces with, and builds the capability
    /// document from, and each request uses a copy of it that acts in the
    /// request's context. That runtime's [`Maintenance`] handle is the handle
    /// that the maintenance routes read with and that the collection jobs
    /// run with, when [`HttpConfig::serves_maintenance`] is set. The table's
    /// [`GrepIndexing`] is the worker that the grep index routes run on and
    /// the policy that the due report checks index work under, and a host
    /// without one refuses the install of a grep index build.
    pub namespaces: Arc<dyn WriterSessions>,
    /// The issuers that presign direct uploads and downloads, or `None` when
    /// the store can't presign them. Without an issuer, the capability
    /// document turns the matching direct transfer feature off, and a request
    /// for that transfer fails with `not_supported`.
    pub direct_transfers: Option<DirectTransferIssuers>,
    /// The service that serves grep queries, or `None` when the HTTP API doesn't serve grep.
    pub grep_service: Option<Arc<GrepService>>,
    /// The metrics that the HTTP API records each served request and each
    /// `server_busy` refusal in. A host that passes [`HttpMetrics::recorder`]
    /// to its runtime records the runtime's metrics in the same place.
    pub metrics: Arc<HttpMetrics>,
    /// The recorder of one usage report for each namespace request, or `None` to record none.
    pub usage_recorder: Option<Arc<dyn UsageRecorder>>,
}

/// The HTTP API's config and handles, and the permits that enforce the
/// concurrency limits in its config.
#[derive(Clone)]
pub struct HttpState {
    /// The config that the host passed to [`HttpState::new`].
    pub config: Arc<HttpConfig>,
    /// The runtime of [`HttpHandles::namespaces`].
    pub runtime: LoonFs<Writable>,
    /// The [`HttpHandles::namespaces`] that the host passed.
    pub namespaces: Arc<dyn WriterSessions>,
    /// The [`Maintenance`] handle of [`Self::runtime`].
    pub maintenance: Maintenance,
    /// The [`HttpHandles::direct_transfers`] that the host passed.
    pub direct_transfers: Option<DirectTransferIssuers>,
    /// The [`HttpHandles::grep_service`] that the host passed.
    pub grep_service: Option<Arc<GrepService>>,
    /// The [`GrepIndexing`] of [`HttpHandles::namespaces`], or `None` when
    /// the HTTP API serves no grep index routes.
    pub grep_indexing: Option<GrepIndexing>,
    /// The [`HttpHandles::metrics`] that the host passed.
    pub metrics: Arc<HttpMetrics>,
    /// The [`HttpHandles::usage_recorder`] that the host passed.
    pub usage_recorder: Option<Arc<dyn UsageRecorder>>,
    request_limit: Option<RequestLimit>,
    upload_permits: Arc<Semaphore>,
    download_permits: Arc<Semaphore>,
}

impl HttpState {
    /// Builds the HTTP API state, with permits that admit the concurrency that `config`
    /// advertises.
    pub fn new(config: HttpConfig, handles: HttpHandles) -> Self {
        let HttpHandles {
            namespaces,
            direct_transfers,
            grep_service,
            metrics,
            usage_recorder,
        } = handles;
        let runtime = namespaces.runtime().clone();
        let maintenance = runtime.maintenance();
        let grep_indexing = namespaces.grep_indexing().cloned();
        let permits = |count: usize| Arc::new(Semaphore::new(count.min(Semaphore::MAX_PERMITS)));
        Self {
            request_limit: config.max_in_flight_requests.map(RequestLimit::new),
            upload_permits: permits(config.max_concurrent_uploads),
            download_permits: permits(config.max_concurrent_downloads),
            config: Arc::new(config),
            runtime,
            namespaces,
            maintenance,
            direct_transfers,
            grep_service,
            grep_indexing,
            metrics,
            usage_recorder,
        }
    }

    /// Returns the permits of proxied uploads.
    pub fn upload_permits(&self) -> &Arc<Semaphore> {
        &self.upload_permits
    }

    /// Returns the permits of proxied content reads.
    pub fn download_permits(&self) -> &Arc<Semaphore> {
        &self.download_permits
    }

    /// Returns the cap on requests in flight, or `None` when the HTTP API has
    /// no cap.
    pub fn request_limit(&self) -> Option<&RequestLimit> {
        self.request_limit.as_ref()
    }

    /// Returns the runtime that acts in the request's `context`.
    pub(crate) fn runtime_for(&self, context: Context) -> LoonFs<Writable> {
        self.runtime.with_context(context)
    }
}

/// The writer sessions that a host keeps open for the handlers.
///
/// The handlers open a namespace's writable handle through these methods. An
/// open returns the held handle while its session is open, and while it's
/// fenced, so that every request for a namespace that another writer took
/// returns `writer_fenced` until an explicit close or the host's restart. When the
/// held session has ended, because it found its namespace deleted or a put
/// of it had an unknown outcome, the open drops the handle, waits for the
/// old session's work to end, and opens the namespace again in a new
/// session, unless the close of the old session finds that another writer
/// fenced it. Then the open returns `writer_fenced`.
pub trait WriterSessions: Send + Sync {
    /// Opens the namespace's writable handle. The open of a new session
    /// claims the namespace, and returns `namespace_not_found` or
    /// `namespace_deleted` when the namespace isn't active.
    fn open<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
    ) -> BoxFuture<'a, loonfs::Result<Namespace<Writable>>>;

    /// Closes the namespace's open writer session for a planned move of the
    /// namespace to another server, without opening a session or claiming
    /// the namespace, and returns the close's report, or `None` when the
    /// host had no open session for the namespace.
    ///
    /// The close refuses new work through every clone of the session's
    /// handle with `writer_session_closed`, drains the admitted commits,
    /// cancels the compaction, waits for a running fold, and folds what is
    /// left of the tail, which the report's `tail_folded` records. A call
    /// that arrives during a close of the session joins it and returns its
    /// report, even when the session is fenced. An open that arrives during
    /// the close waits for it and then opens a new session, which claims the
    /// namespace
    /// back ([Writer topology and fencing](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#53-writer-topology-and-fencing)),
    /// unless the close finds that another writer fenced the session. Then
    /// the open returns `writer_fenced`. A call drops a fenced session in
    /// every case. When no close of the fenced session runs, the call drops
    /// the session at once and returns `None`. The next open starts a new
    /// session, which claims the namespace. A close is the one
    /// call that lets a host write a namespace again after another writer
    /// took it. A session that its caller closed, or that
    /// found its namespace deleted, is ending, so the close closes it as an
    /// open would, and the report shows that it wasn't open. Once the
    /// runtime's shutdown has begun, a call returns `shutting_down` and
    /// starts no close, because the shutdown closes every session.
    fn close<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
    ) -> BoxFuture<'a, loonfs::Result<Option<CloseNamespaceReport>>>;

    /// Returns the runtime that the sessions are sessions of.
    fn runtime(&self) -> &LoonFs<Writable>;

    /// Returns the worker and build policy with which the host maintains
    /// the grep index of each namespace as the namespace's writer, or `None`
    /// for a host that serves no grep index (see [`GrepIndexing`]).
    fn grep_indexing(&self) -> Option<&GrepIndexing>;

    /// Drops the handle of a deleted namespace.
    fn forget(&self, namespace_id: &NamespaceId);

    /// Records that the namespace's grep index has work for the host's
    /// maintenance to build. A runtime whose writer sessions don't build (see
    /// [`LoonFs::writer_builds`](loonfs::LoonFs::writer_builds)) records
    /// nothing, because no index step of the host builds that work.
    fn mark_index_dirty(&self, namespace_id: &NamespaceId);
}

/// Runs `request` on the writable handle that `sessions` keeps for
/// `namespace_id`, acting in `context`.
///
/// Every route that opens a writer session opens it here. The function
/// takes the sessions as a trait object, so a host's scheduler can run a
/// call through its [`Namespaces`] table in the same way, with the table's
/// `Arc` converted to `Arc<dyn WriterSessions>`. A trait method that is
/// generic over the request couldn't be called on the `dyn WriterSessions`
/// of [`HttpState::namespaces`].
///
/// The open of a new session claims the namespace, so a request for a
/// namespace that is missing or deleted returns that error from the open,
/// and the host's table keeps no session for it.
///
/// A request whose session another writer fenced returns `writer_fenced`,
/// whose details identify the newer writer. The request isn't sent again,
/// and the session stays fenced in the host's table, so the host doesn't
/// claim the namespace back (see [`Namespaces`]). A request with a put whose
/// outcome is unknown returns `outcome_unknown`. That put ends the session,
/// and the next request opens a new one, which claims, unless the close of
/// the ended session finds that another writer fenced it. Then that request
/// returns `writer_fenced`, and the table keeps the fenced session.
pub(crate) async fn run_as_writer<T, E, F>(
    sessions: &Arc<dyn WriterSessions>,
    namespace_id: &NamespaceId,
    context: Context,
    request: impl FnOnce(Namespace<Writable>) -> F,
) -> Result<T, E>
where
    E: WriterRequestError,
    F: std::future::Future<Output = Result<T, E>>,
{
    request(open_writer(sessions, namespace_id, context).await?).await
}

/// Opens the writable handle that `sessions` keeps for `namespace_id`,
/// acting in the request's `context`.
pub(crate) async fn open_writer<E>(
    sessions: &Arc<dyn WriterSessions>,
    namespace_id: &NamespaceId,
    context: Context,
) -> Result<Namespace<Writable>, E>
where
    E: WriterRequestError,
{
    Ok(sessions
        .open(namespace_id)
        .await
        .map_err(E::from_open)?
        .with_context(context))
}

/// The error of a request through [`run_as_writer`], into which the error
/// of an open converts.
pub(crate) trait WriterRequestError {
    /// Converts the error of a writer session's open.
    fn from_open(error: loonfs::Error) -> Self;
}

/// A route's error, which the HTTP API serves.
impl WriterRequestError for ApiResponseError {
    fn from_open(error: loonfs::Error) -> Self {
        Self::runtime(error)
    }
}

/// A runtime error, which a host's own call through [`run_as_writer`] returns.
impl WriterRequestError for loonfs::Error {
    fn from_open(error: loonfs::Error) -> Self {
        error
    }
}

/// The state that a host keeps beside each writer session that
/// [`Namespaces`] keeps.
pub trait HostState: Send + 'static {
    /// Returns the state of a session that the table opened.
    fn new() -> Self;
}

impl HostState for () {
    fn new() -> Self {}
}

/// The writable handle this host keeps for each namespace.
///
/// The host sets which writer sessions stay open and for how long: a
/// session stays open while the host keeps its handle. The open of a new
/// session claims the namespace, so a request for a namespace that doesn't
/// exist opens no session, and the table keeps none for it. The host's
/// maintenance scheduler can close
/// a caught-up session after its last open is old enough and no caller has
/// a clone. A later write opens a new session, which acquires a new writer
/// epoch. Deletion also drops the handle.
/// An open returns the held handle while its session is open. When the
/// session has ended, because it found its namespace deleted or a put of it
/// had an unknown outcome, the open closes the handle, waits
/// for the old session's work to end, and then starts a new session. When
/// another writer fenced the session, the table keeps the session, and
/// every open
/// returns its handle, whose calls as the writer return `writer_fenced`
/// without a request to the store. The host doesn't claim the namespace back.
/// A fenced session keeps no position, and it stays until an explicit close drops it
/// (see [`WriterSessions::close`]) or the host stops. So when two hosts
/// receive one namespace's writes, the host that claimed last writes it, and
/// the other returns `writer_fenced` with that host's writer block.
/// A close, once it begins, runs in its own task to its end, even when
/// every caller that waited for it is dropped. An open that waited for a
/// close that found the session fenced returns `writer_fenced`. The table
/// keeps the fenced session, unless an explicit close started or joined the
/// close, whether or not that close's caller still waits. Then the task
/// drops the session, and a later request opens a new one.
/// An open runs in its own task too, and requests for a namespace that the
/// table has no entry for share one open, so no request opens a session
/// over an entry that another open put in the table. The open's task puts
/// the session in the table, so the table keeps the session of an open even
/// when every request that waited for the open was dropped.
pub struct Namespaces<S> {
    runtime: LoonFs<Writable>,
    grep_indexing: Option<GrepIndexing>,
    handles: Arc<HeldTable<S>>,
    /// The opens that are under way (see [`Self::begin_open`]). This map
    /// changes only while the table is locked.
    opening: Arc<Mutex<BTreeMap<NamespaceId, NamespaceOpen>>>,
    timer: Arc<dyn MonotonicTimer>,
}

type HeldTable<S> = Mutex<BTreeMap<NamespaceId, Arc<Mutex<HeldNamespace<S>>>>>;

/// One writer session that the table keeps, and the state that its host
/// keeps beside the session.
pub struct HeldNamespace<S> {
    /// The session's writable handle, which an open returns while the
    /// session is open.
    pub handle: Namespace<Writable>,
    last_opened_at_ms: u64,
    close_status: CloseStatus,
    /// How many times the host was told that the grep index has work for its
    /// maintenance to build. The grep enable and disable routes raise the
    /// count, and a runtime whose writer sessions don't build never raises
    /// it. Nothing lowers it. A host's maintenance records the count that it
    /// read before a build that brought the index up to date, and the index
    /// has work while the two counts differ.
    pub index_marks: u64,
    /// The host's state for the session, which [`HostState::new`] creates
    /// when the table opens the session.
    pub host_state: S,
}

type NamespaceClose = Shared<BoxFuture<'static, loonfs::Result<CloseNamespaceReport>>>;

/// Whether a close of a held session runs, and whether an explicit close
/// (see [`WriterSessions::close`]) started or joined it.
///
/// [`Namespaces::begin_close`] starts a close, [`Namespaces::close_held`]
/// marks it explicit, and the close's task reads the status when the close
/// ends (see [`Namespaces::begin_close`]).
enum CloseStatus {
    /// No close runs. A fenced session that the table keeps has this status.
    NotClosing,
    /// A close runs, which an open or the scheduler started, and no
    /// explicit close joined it.
    Closing(NamespaceClose),
    /// A close runs, and an explicit close started or joined it, whether or
    /// not that close's caller still waits.
    ClosingExplicitly(NamespaceClose),
}

impl CloseStatus {
    /// Returns the close that runs, or `None` when no close runs.
    fn running(&self) -> Option<&NamespaceClose> {
        match self {
            Self::NotClosing => None,
            Self::Closing(close) | Self::ClosingExplicitly(close) => Some(close),
        }
    }
}

type NamespaceOpen = Shared<BoxFuture<'static, loonfs::Result<Namespace<Writable>>>>;

/// A close or an open of a namespace's session that is under way, which an
/// open or a close of that namespace waits for.
enum Underway {
    /// The close of the table's session, which is ending.
    Close(NamespaceClose),
    /// The open of a session for a namespace that the table has no entry for.
    Open(NamespaceOpen),
}

impl<S> HeldNamespace<S> {
    /// Returns why the session admits no more work, or `None` while its
    /// handle can be used. The session's own end comes first, so a fenced
    /// session reports its fence even while a close runs. A close that the
    /// table began closes the session when the close's task first runs, so
    /// a session that hasn't ended counts as closed from the moment the
    /// table has the close.
    pub(crate) fn session_end(&self) -> Option<SessionEnd> {
        let end = self.handle.session_status().end().cloned();
        end.or_else(|| self.close_status.running().map(|_| SessionEnd::Closed))
    }

    /// Returns when a request last found the session open in the table, or
    /// when the session's open ended if no request has found it since, on
    /// the runtime's monotonic timer. A request that waited for the open and
    /// resumes later leaves the time as it is.
    pub fn last_opened_at_ms(&self) -> u64 {
        self.last_opened_at_ms
    }
}

impl<S: HostState> Namespaces<S> {
    /// Builds an empty table of `runtime`'s sessions, which measures idle
    /// ages on the runtime's monotonic timer. `grep_indexing` is the worker
    /// and build policy of a host that maintains the grep index of the
    /// namespaces that it writes, and `None` for a host that serves no grep
    /// index. A host whose builds run in a builder passes it too, because
    /// the host serves the grep index routes and installs the builder's
    /// results (see [`GrepIndexing`]). The host's HTTP API and its scheduler
    /// both take the runtime and the indexing from the table (see
    /// [`HttpHandles::namespaces`]).
    pub fn new(runtime: LoonFs<Writable>, grep_indexing: Option<GrepIndexing>) -> Self {
        Self {
            timer: runtime.monotonic_timer(),
            runtime,
            grep_indexing,
            handles: Arc::default(),
            opening: Arc::default(),
        }
    }

    /// Starts the close of the session in `entry`, whose locked contents are
    /// `held`, or joins the close that's running.
    ///
    /// The close runs in a task, so a close runs to its end and leaves the
    /// table clean even when every caller that waits for it is dropped. The
    /// task waits for the session's work, which the runtime's drain also
    /// waits for, and then removes the entry. When the close finds that
    /// another writer fenced the session and no explicit close started or
    /// joined it, the task keeps the entry, as the table keeps a fenced
    /// session until an explicit close. Whether the task keeps the entry or
    /// removes it, an open that waited for a close that found a fence
    /// returns `writer_fenced` with the fence in the close's report and
    /// doesn't claim the namespace back. A kept entry has no
    /// close running, so an explicit close that comes later drops it at
    /// once. The task, not a caller, removes the entry, and only the entry
    /// that the close began with, so a caller that leaves early or resumes
    /// after a later open changes nothing in the table. The task logs the
    /// removal of a fenced session after it unlocks the table. A panic
    /// inside the close becomes an error, so
    /// every waiter gets the error. A shared future that panicked would
    /// panic again for every later open of the namespace.
    fn begin_close(
        &self,
        namespace_id: &NamespaceId,
        entry: &Arc<Mutex<HeldNamespace<S>>>,
        held: &mut HeldNamespace<S>,
    ) -> NamespaceClose {
        if let Some(closing) = held.close_status.running() {
            return closing.clone();
        }
        let close = AssertUnwindSafe(held.handle.clone().close()).catch_unwind();
        let handles = Arc::clone(&self.handles);
        let namespace_id = namespace_id.clone();
        let entry = Arc::downgrade(entry);
        let task = tokio::spawn(async move {
            let result = close.await.map_err(|payload| {
                loonfs::Error::RuntimeTask(format!(
                    "closing the session panicked: {}",
                    loonfs_types::panic_message(payload.as_ref())
                ))
            });
            let fenced = matches!(&result, Ok(report) if report.fenced.is_some());
            // The table is locked before the entry, as everywhere else.
            let mut handles = lock_table(&handles);
            let removes = match handles.get(&namespace_id) {
                Some(current) if std::ptr::eq(Arc::as_ptr(current), entry.as_ptr()) => {
                    let mut held = current
                        .lock()
                        .expect("a held namespace lock should not be poisoned");
                    let keeps =
                        fenced && !matches!(held.close_status, CloseStatus::ClosingExplicitly(_));
                    if keeps {
                        held.close_status = CloseStatus::NotClosing;
                    }
                    !keeps
                }
                _ => false,
            };
            if removes {
                handles.remove(&namespace_id);
            }
            drop(handles);
            if removes && fenced {
                tracing::warn!(%namespace_id, "host closed a fenced writer session");
            }
            result
        });
        let closing = task
            .map(|joined| {
                joined.unwrap_or_else(|error| {
                    Err(loonfs::Error::RuntimeTask(format!(
                        "the task that closes the session failed: {error}"
                    )))
                })
            })
            .boxed()
            .shared();
        held.close_status = CloseStatus::Closing(closing.clone());
        closing
    }

    /// Starts the close of the session in `entry`, or joins the close that's
    /// running (see [`Self::begin_close`]), unless the runtime's shutdown has
    /// begun. Then it returns `shutting_down` and starts nothing, because the
    /// runtime's shutdown closes every session (see [`LoonFs::shutdown`]). An
    /// open and the scheduler's close of a session each close it through
    /// this.
    fn close_unless_shutting_down(
        &self,
        namespace_id: &NamespaceId,
        entry: &Arc<Mutex<HeldNamespace<S>>>,
        held: &mut HeldNamespace<S>,
    ) -> loonfs::Result<NamespaceClose> {
        if self.runtime.is_shutting_down() {
            return Err(loonfs::CoreError::ShuttingDown.into());
        }
        Ok(self.begin_close(namespace_id, entry, held))
    }

    /// Opens the namespace's session. The table's open session is returned
    /// as it is, and a new session claims the namespace. An open returns the
    /// handle of a fenced session as it is, waits for the drain of a session
    /// that's ending, and joins an open of the namespace that's under way
    /// (see [`Self::begin_open`]). It keeps no handle of a session whose
    /// close it waits for. When that close finds the session fenced, the open
    /// returns `writer_fenced` with the fence in the close's report, without
    /// looking in the table again, so it doesn't claim the namespace back.
    async fn open_held(&self, namespace_id: &NamespaceId) -> loonfs::Result<Namespace<Writable>> {
        loop {
            let wait = {
                let handles = self.lock();
                match handles.get(namespace_id) {
                    Some(entry) => {
                        let mut held = entry
                            .lock()
                            .expect("a held namespace lock should not be poisoned");
                        match held.session_end() {
                            None => {
                                held.last_opened_at_ms = self.timer.monotonic_now_ms();
                                return Ok(held.handle.clone());
                            }
                            // The handle returns `writer_fenced`.
                            Some(SessionEnd::Fenced(_)) => return Ok(held.handle.clone()),
                            Some(_) => Underway::Close(self.close_unless_shutting_down(
                                namespace_id,
                                entry,
                                &mut held,
                            )?),
                        }
                    }
                    // The table stays locked until the open is recorded, so
                    // every request that finds no entry joins that open.
                    None => Underway::Open(self.begin_open(namespace_id)),
                }
            };
            match wait {
                // The open keeps no handle of the session that it waited
                // for, so it returns the close's fence as `writer_fenced`.
                Underway::Close(closing) => {
                    if let Some(fence) = closing.await?.fenced {
                        return Err(loonfs::CoreError::WriterFenced(fence).into());
                    }
                }
                Underway::Open(opening) => return opening.await,
            }
        }
    }

    /// Starts the open of the namespace's session, or joins the open that's
    /// running. The caller keeps the table locked, and the table has no
    /// entry for the namespace.
    ///
    /// The open runs in a task, so it runs to its end even when every caller
    /// that waits for it is dropped, and requests for other namespaces don't
    /// wait for it. When the open succeeds, the task puts the session in the
    /// table while the table is locked to remove the open from the opens
    /// under way, so no request finds the open ended and the session missing
    /// from the table. A request therefore never opens a second session beside
    /// an entry, such as a session that another writer fenced, and the table
    /// keeps the session even when every caller is dropped. The requests that
    /// waited for the open get handles of its one session and leave the table
    /// as it is. A panic inside the open becomes an error, as a close's does
    /// (see [`Self::begin_close`]).
    fn begin_open(&self, namespace_id: &NamespaceId) -> NamespaceOpen {
        let mut opening = lock_opens(&self.opening);
        if let Some(open) = opening.get(namespace_id) {
            return open.clone();
        }
        let runtime = self.runtime.clone();
        let handles = Arc::clone(&self.handles);
        let opens = Arc::clone(&self.opening);
        let timer = Arc::clone(&self.timer);
        let opened_id = namespace_id.clone();
        let task = tokio::spawn(async move {
            // The entry is built before the table is locked, because the
            // timer and the host state are the host's code.
            let opened = AssertUnwindSafe(async {
                let handle = runtime.open_namespace(&opened_id).await?;
                let held = HeldNamespace {
                    handle: handle.clone(),
                    last_opened_at_ms: timer.monotonic_now_ms(),
                    close_status: CloseStatus::NotClosing,
                    index_marks: 0,
                    host_state: S::new(),
                };
                loonfs::Result::Ok((handle, held))
            })
            .catch_unwind()
            .await
            .unwrap_or_else(|payload| {
                Err(loonfs::Error::RuntimeTask(format!(
                    "opening the session panicked: {}",
                    loonfs_types::panic_message(payload.as_ref())
                )))
            });
            // The table is locked, as it is whenever the opens under way
            // change.
            let mut handles = lock_table(&handles);
            lock_opens(&opens).remove(&opened_id);
            opened.map(|(handle, held)| {
                handles.insert(opened_id, Arc::new(Mutex::new(held)));
                handle
            })
        });
        let open = task
            .map(|joined| {
                joined.unwrap_or_else(|error| {
                    Err(loonfs::Error::RuntimeTask(format!(
                        "the task that opens the session failed: {error}"
                    )))
                })
            })
            .boxed()
            .shared();
        opening.insert(namespace_id.clone(), open.clone());
        open
    }

    /// Closes the session of `entry`, an entry that [`Self::entry`] returned
    /// for `namespace_id`, if the table still has that entry, no request has
    /// the session's handle, and `is_due` says that it closes. A close and a
    /// later open replace a namespace's entry, and what a caller found about
    /// one session says nothing about the next, so a replaced entry closes
    /// nothing. The table is locked from the checks to the start of the
    /// close, so no open comes between them. A fenced session never closes
    /// here, because it stays in the table until an explicit close (see
    /// [`WriterSessions::close`]). A running close keeps a clone of the
    /// session's handle, so the handle check refuses a call during the drain.
    /// A call that passes the checks while the close runs joins it (see
    /// [`Self::begin_close`]).
    pub async fn close_if(
        &self,
        namespace_id: &NamespaceId,
        entry: &Arc<Mutex<HeldNamespace<S>>>,
        is_due: impl FnOnce(&HeldNamespace<S>) -> bool,
    ) -> loonfs::Result<Option<CloseNamespaceReport>> {
        let closing = {
            let handles = self.lock();
            if !handles
                .get(namespace_id)
                .is_some_and(|current| Arc::ptr_eq(current, entry))
            {
                return Ok(None);
            }
            let mut held = entry
                .lock()
                .expect("a held namespace lock should not be poisoned");
            if matches!(held.session_end(), Some(SessionEnd::Fenced(_)))
                || !held.handle.is_exclusively_held()
                || !is_due(&held)
            {
                return Ok(None);
            }
            self.close_unless_shutting_down(namespace_id, entry, &mut held)?
        };
        closing.await.map(Some)
    }

    /// Closes the held session without [`Self::close_if`]'s checks, or joins
    /// the close that's running, and returns the close's report. The call
    /// looks for a running close before it looks at the session's fence, and
    /// it marks the close explicit, so the close's task drops the session
    /// even when the close finds the session fenced (see
    /// [`Self::begin_close`]). A fenced session with no close running is
    /// dropped at once, and the call returns `None`. An open of the
    /// namespace that's under way claims the namespace, so the close waits for it and closes its
    /// session. So a host never claims a namespace after it answered a close
    /// of it, unless a later request opens the namespace. Once the runtime's
    /// shutdown has begun, the call returns `shutting_down`, and it starts
    /// no close and drops no session, because the shutdown closes every
    /// session (see [`LoonFs::shutdown`]).
    async fn close_held(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Option<CloseNamespaceReport>> {
        loop {
            let wait = {
                let mut handles = self.lock();
                if self.runtime.is_shutting_down() {
                    return Err(loonfs::CoreError::ShuttingDown.into());
                }
                match handles.get(namespace_id) {
                    Some(entry) => {
                        let mut held = entry
                            .lock()
                            .expect("a held namespace lock should not be poisoned");
                        let closing = match held.close_status.running() {
                            Some(closing) => closing.clone(),
                            None if matches!(held.session_end(), Some(SessionEnd::Fenced(_))) => {
                                // The session wrote nothing since its fence,
                                // so the close has nothing to close, and it
                                // drops the session.
                                drop(held);
                                handles.remove(namespace_id);
                                drop(handles);
                                tracing::warn!(%namespace_id, "host closed a fenced writer session");
                                return Ok(None);
                            }
                            None => self.begin_close(namespace_id, entry, &mut held),
                        };
                        held.close_status = CloseStatus::ClosingExplicitly(closing.clone());
                        Underway::Close(closing)
                    }
                    None => match lock_opens(&self.opening).get(namespace_id) {
                        Some(opening) => Underway::Open(opening.clone()),
                        None => return Ok(None),
                    },
                }
            };
            match wait {
                Underway::Close(closing) => return closing.await.map(Some),
                // An error of the open goes to the open's callers. When the
                // open succeeded, its task put the session in the table, and
                // the next turn of the loop closes the session that the table
                // has then.
                Underway::Open(opening) => {
                    let _ = opening.await;
                }
            }
        }
    }

    /// Returns the runtime that the table opens sessions with.
    pub(crate) fn runtime(&self) -> &LoonFs<Writable> {
        &self.runtime
    }

    /// Returns the grep indexing that the table was built with.
    pub(crate) fn grep_indexing(&self) -> Option<&GrepIndexing> {
        self.grep_indexing.as_ref()
    }

    /// Advances a host walk with one table lookup, and unlocks the table between entries.
    pub fn next_held_id(&self, after: Option<&NamespaceId>) -> Option<NamespaceId> {
        use std::ops::Bound::{Excluded, Unbounded};
        let handles = self.lock();
        match after {
            Some(after) => handles
                .range::<NamespaceId, _>((Excluded(after), Unbounded))
                .next(),
            None => handles.first_key_value(),
        }
        .map(|(namespace_id, _)| namespace_id.clone())
    }

    /// Keeps the facts of one run of a host's maintenance steps attached to
    /// its original entry through a concurrent close.
    pub fn entry(&self, namespace_id: &NamespaceId) -> Option<Arc<Mutex<HeldNamespace<S>>>> {
        self.lock().get(namespace_id).cloned()
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<NamespaceId, Arc<Mutex<HeldNamespace<S>>>>> {
        lock_table(&self.handles)
    }
}

fn lock_table<S>(
    handles: &HeldTable<S>,
) -> MutexGuard<'_, BTreeMap<NamespaceId, Arc<Mutex<HeldNamespace<S>>>>> {
    handles
        .lock()
        .expect("the held namespace table lock should not be poisoned")
}

fn lock_opens(
    opening: &Mutex<BTreeMap<NamespaceId, NamespaceOpen>>,
) -> MutexGuard<'_, BTreeMap<NamespaceId, NamespaceOpen>> {
    opening
        .lock()
        .expect("the lock of the opens under way should not be poisoned")
}

impl<S: HostState> WriterSessions for Namespaces<S> {
    fn runtime(&self) -> &LoonFs<Writable> {
        &self.runtime
    }

    fn grep_indexing(&self) -> Option<&GrepIndexing> {
        self.grep_indexing.as_ref()
    }

    fn open<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
    ) -> BoxFuture<'a, loonfs::Result<Namespace<Writable>>> {
        self.open_held(namespace_id).boxed()
    }

    fn close<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
    ) -> BoxFuture<'a, loonfs::Result<Option<CloseNamespaceReport>>> {
        self.close_held(namespace_id).boxed()
    }

    fn forget(&self, namespace_id: &NamespaceId) {
        self.lock().remove(namespace_id);
    }

    fn mark_index_dirty(&self, namespace_id: &NamespaceId) {
        if !self.runtime().writer_builds() {
            return;
        }
        if let Some(entry) = self.entry(namespace_id) {
            entry
                .lock()
                .expect("a held namespace lock should not be poisoned")
                .index_marks += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl<S: HostState> Namespaces<S> {
        /// Lists held ids without extending any writer handle's lifetime.
        pub(crate) fn held_ids(&self) -> Vec<NamespaceId> {
            self.lock().keys().cloned().collect()
        }

        /// Returns the number of opens that are under way.
        pub(crate) fn opens_under_way(&self) -> usize {
            lock_opens(&self.opening).len()
        }

        /// Returns whether a close of the namespace's held session runs.
        pub(crate) fn close_runs(&self, namespace_id: &NamespaceId) -> bool {
            self.with_close_status(namespace_id, |status| status.running().is_some())
        }

        /// Returns whether an explicit close started or joined a close of
        /// the namespace's held session that runs.
        pub(crate) fn closes_explicitly(&self, namespace_id: &NamespaceId) -> bool {
            self.with_close_status(namespace_id, |status| {
                matches!(status, CloseStatus::ClosingExplicitly(_))
            })
        }

        fn with_close_status(
            &self,
            namespace_id: &NamespaceId,
            check: impl FnOnce(&CloseStatus) -> bool,
        ) -> bool {
            self.lock().get(namespace_id).is_some_and(|entry| {
                check(
                    &entry
                        .lock()
                        .expect("a held namespace lock should not be poisoned")
                        .close_status,
                )
            })
        }
    }
}
