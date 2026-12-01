//! Host-supplied options and handles for HTTP requests, and the table of
//! writer sessions that a host keeps open.

use crate::http::ApiResponseError;
use crate::{GrepIndexing, HttpMetrics, RequestLimit, UsageRecorder};
use futures::future::{BoxFuture, Shared};
use futures::FutureExt as _;
use loonfs::{
    CloseNamespaceReport, CommitSeq, LoonFs, Maintenance, Namespace, NamespaceSessionStatus,
    Writable,
};
use loonfs_grep::GrepService;
use loonfs_objectstore::presign::DirectTransferIssuers;
use loonfs_types::{ActorId, Context, MonotonicTimer, NamespaceId, SecretString};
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

/// The options that a host sets for the HTTP API: the API groups it serves,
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
    /// Builds the options of an HTTP API that signs content tokens with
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

/// The handles that a host supplies to the HTTP API: one runtime over one
/// store, and the grep handles.
pub struct HttpHandles {
    /// The runtime that the HTTP API reads with, creates and forks
    /// namespaces with, and builds the capability document from. Each
    /// request uses a copy of the runtime that acts in the request's context.
    pub runtime: LoonFs<Writable>,
    /// The writer sessions that every write request opens its namespace's
    /// writable handle through. They're sessions of [`Self::runtime`], and
    /// a request whose session another writer fenced returns `writer_fenced`
    /// (see [`WriterSessions::open`]). Deleting a namespace drops its session,
    /// and enabling or disabling its grep index marks the session for the
    /// host's maintenance. A host usually passes a [`Namespaces`] table.
    pub namespaces: Arc<dyn WriterSessions>,
    /// The handle that the maintenance routes read with and that the
    /// collection jobs run with. The jobs that publish a manifest run on the
    /// namespace's writable handle from [`Self::namespaces`] instead. The
    /// HTTP API mounts those routes only when
    /// [`HttpConfig::serves_maintenance`] is set.
    pub maintenance: Maintenance,
    /// The issuers that presign direct uploads and downloads, or `None` when
    /// the store can't presign them. Without an issuer, the capability
    /// document turns the matching direct transfer feature off, and a request
    /// for that transfer fails with `not_supported`.
    pub direct_transfers: Option<DirectTransferIssuers>,
    /// The service that serves grep queries, or `None` when the HTTP API doesn't serve grep.
    pub grep_service: Option<Arc<GrepService>>,
    /// The worker and build policy with which the host builds the grep index
    /// of each namespace as the namespace's writer, or `None` when the HTTP
    /// API serves no grep index routes. The grep index routes run on its
    /// worker, and the due report includes index work under its policy, the
    /// policy of the host's index steps (see [`GrepIndexing`]).
    pub grep_indexing: Option<GrepIndexing>,
    /// The metrics that the HTTP API records each served request and each
    /// `server_busy` refusal in. A host that passes [`HttpMetrics::recorder`]
    /// to its runtime records the runtime's metrics in the same place.
    pub metrics: Arc<HttpMetrics>,
    /// The recorder of one usage report for each namespace request, or `None` to record none.
    pub usage_recorder: Option<Arc<dyn UsageRecorder>>,
}

/// The HTTP API's options and handles, and the permits that enforce the
/// concurrency limits in its options.
#[derive(Clone)]
pub struct HttpState {
    /// The options that the host passed to [`HttpState::new`].
    pub options: Arc<HttpConfig>,
    /// The [`HttpHandles::runtime`] that the host passed.
    pub runtime: LoonFs<Writable>,
    /// The [`HttpHandles::namespaces`] that the host passed.
    pub namespaces: Arc<dyn WriterSessions>,
    /// The [`HttpHandles::maintenance`] that the host passed.
    pub maintenance: Maintenance,
    /// The [`HttpHandles::direct_transfers`] that the host passed.
    pub direct_transfers: Option<DirectTransferIssuers>,
    /// The [`HttpHandles::grep_service`] that the host passed.
    pub grep_service: Option<Arc<GrepService>>,
    /// The [`HttpHandles::grep_indexing`] that the host passed.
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
            runtime,
            namespaces,
            maintenance,
            direct_transfers,
            grep_service,
            grep_indexing,
            metrics,
            usage_recorder,
        } = handles;
        let permits = |count: usize| Arc::new(Semaphore::new(count.min(Semaphore::MAX_PERMITS)));
        Self {
            request_limit: config.max_in_flight_requests.map(RequestLimit::new),
            upload_permits: permits(config.max_concurrent_uploads),
            download_permits: permits(config.max_concurrent_downloads),
            options: Arc::new(config),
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
/// held session found its namespace deleted, the open drops the handle,
/// waits for the old session's work to end, and opens the namespace again in
/// a new session.
pub trait WriterSessions: Send + Sync {
    /// Opens the namespace's writable handle without a request to the store.
    /// The session's first read or publication returns `namespace_not_found`
    /// or `namespace_deleted` when the namespace isn't active.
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
    /// report. An open that arrives during the close waits for it and then
    /// opens a new session, whose first publication claims the namespace
    /// back ([Writer topology and fencing](https://github.com/loonfs/loonfs/blob/main/docs/specs/api.md#53-writer-topology-and-fencing)).
    /// A session that another writer fenced isn't open, so the close
    /// drops it and returns `None`, and the next open starts a new session,
    /// whose first publication claims the namespace. A close is the one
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

    /// Closes the namespace's held session when no caller other than the
    /// host has its handle, the session doesn't have its writer epoch,
    /// another writer hasn't fenced it, and no grep index work is marked on
    /// it (see [`Self::mark_index_dirty`]), and does nothing otherwise.
    ///
    /// Such a session never claimed the namespace or lost its epoch, so it
    /// has no position, its close sends no store request, and the next open
    /// starts a new session without a request either. A session that lost
    /// its position but kept its epoch stays, so its next commit reloads the
    /// position under the epoch instead of claiming again. For example, a commit to a
    /// namespace that doesn't exist leaves a session whose claim found no
    /// manifest, and the HTTP API closes that session when the request ends,
    /// whether it returned or was dropped.
    ///
    /// The call makes its checks at once and starts the close without
    /// waiting for it, so a destructor can call it. An open that arrives
    /// during the close waits for it, as it waits for any close. Outside a
    /// Tokio runtime, the call closes nothing, and the session stays for the
    /// next open or the host's idle close.
    fn close_if_unused(&self, namespace_id: &NamespaceId);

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
/// of [`HttpState::namespaces`]. The request's [`WriterRequestHandle`] keeps
/// a clone of the `Arc`, so the function takes the `Arc` itself.
///
/// The open reads nothing from the store, so a request for a namespace that
/// is missing or deleted gets that error from its own first read or from the
/// claim of its first publication. The request gets its handle in a
/// [`WriterRequestHandle`], and when the request ends in any way (with its
/// result, or because the request was dropped by a client that disconnected
/// or by the request deadline), dropping that handle closes the namespace's
/// held session if no other request has its handle and the session doesn't
/// have its writer epoch (see [`WriterSessions::close_if_unused`]). Such a
/// session never claimed the namespace or lost its epoch, so it has no
/// position and its close sends no request, a name that a client sends for a
/// namespace that doesn't exist leaves no session in the host's table, and
/// the next request opens a new session for free.
///
/// A request whose session another writer fenced returns `writer_fenced`,
/// whose details identify the newer writer. The request isn't sent again,
/// and the session stays fenced in the host's table, so the host doesn't
/// claim the namespace back (see [`Namespaces`]). A request with a put whose
/// outcome is unknown returns `outcome_unknown`.
pub(crate) async fn run_as_writer<T, E, F>(
    sessions: &Arc<dyn WriterSessions>,
    namespace_id: &NamespaceId,
    context: Context,
    request: impl FnOnce(WriterRequestHandle) -> F,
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
) -> Result<WriterRequestHandle, E>
where
    E: WriterRequestError,
{
    let namespace = sessions
        .open(namespace_id)
        .await
        .map_err(E::from_open)?
        .with_context(context);
    Ok(WriterRequestHandle {
        namespace: Some(namespace),
        sessions: Arc::clone(sessions),
    })
}

/// The writable handle of a request through [`run_as_writer`].
///
/// Dropping it closes the namespace's held session when the session is
/// unused (see [`WriterSessions::close_if_unused`]), so the rule applies
/// however the request ends, including a request future that is dropped
/// before it returns. A route that keeps the handle past the door, such as
/// a streamed upload, gets the same rule when it drops the handle.
pub(crate) struct WriterRequestHandle {
    /// The request's handle. It's `None` only inside `drop`, which releases
    /// the handle before it checks whether another caller has the session's
    /// handle.
    namespace: Option<Namespace<Writable>>,
    sessions: Arc<dyn WriterSessions>,
}

impl WriterRequestHandle {
    /// Sets the actor that the attempt's mutations record, keeping one
    /// handle on the session.
    pub(crate) fn with_actor(mut self, actor: ActorId) -> Self {
        self.namespace = self
            .namespace
            .take()
            .map(|namespace| namespace.with_actor(actor));
        self
    }
}

impl std::ops::Deref for WriterRequestHandle {
    type Target = Namespace<Writable>;

    fn deref(&self) -> &Namespace<Writable> {
        self.namespace
            .as_ref()
            .expect("a request's handle is present until it's dropped")
    }
}

impl Drop for WriterRequestHandle {
    fn drop(&mut self) {
        let Some(namespace) = self.namespace.take() else {
            return;
        };
        let namespace_id = namespace.id().clone();
        // First the request's own clone of the handle goes, and then the
        // table checks whether any other caller still has the handle.
        drop(namespace);
        self.sessions.close_if_unused(&namespace_id);
    }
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
/// session stays open while the host keeps its handle. An open reads nothing
/// from the store, so a request for a namespace that doesn't exist opens a
/// session too, and the HTTP API closes it when the request ends, because
/// a session without its writer epoch is unused (see
/// [`WriterSessions::close_if_unused`]). The host's maintenance scheduler
/// can close
/// a caught-up session after its last open is old enough and no caller has
/// a clone. A later write opens a new session and acquires a new writer
/// epoch. Deletion also drops the handle.
/// An open returns the held handle while its session is open. When the
/// session found its namespace deleted, the open closes the handle, waits
/// for the old session's work to end, and then starts a new session. When
/// another writer fenced the session, the table keeps it, and every open
/// returns its handle, whose calls as the writer return `writer_fenced`
/// without a request to the store. The host doesn't claim the namespace back.
/// A fenced session keeps no position, and it stays until an explicit close drops it
/// (see [`WriterSessions::close`]) or the host stops. So when two hosts
/// receive one namespace's writes, the host that claimed last writes it, and
/// the other returns `writer_fenced` with that host's writer block.
/// A close, once it begins, runs in its own task to its end and then
/// removes the entry, even when every caller that waited for it is dropped.
/// An open runs in its own task too, and requests for a namespace that the
/// table has no entry for share one open, so no request opens a session
/// over an entry that another request put in the table. A request that
/// waited for the open puts the session in the table, so an open that every
/// request left keeps no session.
pub struct Namespaces<S> {
    runtime: LoonFs<Writable>,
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
    closing: Option<NamespaceClose>,
    /// Whether the grep index has work that the host's maintenance hasn't
    /// built. The grep enable and disable routes set this flag, and a
    /// runtime whose writer sessions don't build never sets it.
    pub index_dirty: bool,
    /// The host's state for the session, which [`HostState::new`] creates
    /// when the table opens the session.
    pub host_state: S,
}

type NamespaceClose = Shared<BoxFuture<'static, loonfs::Result<CloseNamespaceReport>>>;

type NamespaceOpen = Shared<BoxFuture<'static, loonfs::Result<Namespace<Writable>>>>;

/// What an open waits for when the table has no open session to return.
enum OpenWait {
    /// The close of the table's session, which is ending.
    Close(NamespaceClose),
    /// The open of a session for a namespace that the table has no entry for.
    Open(NamespaceOpen),
}

/// Whether a held session can be used, as [`HeldNamespace::session`]
/// returns it.
pub(crate) enum HeldSession {
    /// The session is open and no close has started, so its handle can be used.
    Open(Namespace<Writable>),
    /// Another writer fenced the session, whether or not a close of it has
    /// started. An open still returns its handle, which returns
    /// `writer_fenced`.
    Fenced,
    /// The session isn't fenced, and a close of it has started, or the session
    /// was closed by its caller or because it found its namespace deleted.
    Ending,
}

impl<S> HeldNamespace<S> {
    /// Returns whether the session can be used, with a clone of its handle
    /// when it can.
    pub(crate) fn session(&self) -> HeldSession {
        match self.handle.session_status() {
            NamespaceSessionStatus::Fenced => HeldSession::Fenced,
            _ if self.closing.is_some() => HeldSession::Ending,
            NamespaceSessionStatus::Open => HeldSession::Open(self.handle.clone()),
            NamespaceSessionStatus::Closed => HeldSession::Ending,
        }
    }
}

impl<S: HostState> Namespaces<S> {
    /// Builds an empty table that measures idle ages on the runtime's monotonic timer.
    pub fn new(runtime: LoonFs<Writable>) -> Self {
        Self {
            timer: runtime.monotonic_timer(),
            runtime,
            handles: Arc::default(),
            opening: Arc::default(),
        }
    }

    /// Starts the close of the session in `entry`, whose locked contents are
    /// `held`, or joins the close that's running.
    ///
    /// The close runs in a task that removes the entry from the table when
    /// the close ends, so a close runs to its end and leaves the table clean
    /// even when every caller that waits for it is dropped. The task waits
    /// for the session's work, which the runtime's drain also waits for,
    /// and then removes the entry. A panic inside the close becomes
    /// an error, so every waiter gets the error. A shared future that
    /// panicked would panic again for every later open of the namespace.
    fn begin_close(
        &self,
        namespace_id: &NamespaceId,
        entry: &Arc<Mutex<HeldNamespace<S>>>,
        held: &mut HeldNamespace<S>,
    ) -> NamespaceClose {
        if let Some(closing) = &held.closing {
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
            let mut handles = lock_table(&handles);
            if handles
                .get(&namespace_id)
                .is_some_and(|current| std::ptr::eq(Arc::as_ptr(current), entry.as_ptr()))
            {
                handles.remove(&namespace_id);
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
        held.closing = Some(closing.clone());
        closing
    }

    /// Starts the close of the session in `entry`, or joins the close that's
    /// running (see [`Self::begin_close`]), unless the runtime's shutdown has
    /// begun. Then it returns `shutting_down` and starts nothing, because the
    /// runtime's shutdown closes every session (see [`LoonFs::shutdown`]). An
    /// open, [`WriterSessions::close`] and the scheduler's close of a
    /// session each close it through this.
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

    /// Opens the namespace's session without a request to the store. An open
    /// returns the handle of a fenced session as it is, waits for the
    /// drain of a session that's ending, and joins an open of the namespace
    /// that's under way (see [`Self::begin_open`]).
    async fn open_held(&self, namespace_id: &NamespaceId) -> loonfs::Result<Namespace<Writable>> {
        loop {
            let wait = {
                let handles = self.lock();
                match handles.get(namespace_id) {
                    Some(entry) => {
                        let mut held = entry
                            .lock()
                            .expect("a held namespace lock should not be poisoned");
                        match held.session() {
                            HeldSession::Open(handle) => {
                                held.last_opened_at_ms = self.timer.monotonic_now_ms();
                                return Ok(handle);
                            }
                            HeldSession::Fenced => return Ok(held.handle.clone()),
                            HeldSession::Ending => OpenWait::Close(
                                self.close_unless_shutting_down(namespace_id, entry, &mut held)?,
                            ),
                        }
                    }
                    // The table stays locked until the open is recorded, so
                    // every request that finds no entry joins that open.
                    None => OpenWait::Open(self.begin_open(namespace_id)),
                }
            };
            match wait {
                OpenWait::Close(closing) => {
                    closing.await?;
                }
                OpenWait::Open(opening) => return Ok(self.hold(namespace_id, opening.await?)),
            }
        }
    }

    /// Puts `handle`, the handle of a session that an open of the namespace
    /// returned, in the table, and returns the handle of the table's session.
    /// When another request that waited for the same open put the session in
    /// the table first, the table keeps that entry.
    fn hold(&self, namespace_id: &NamespaceId, handle: Namespace<Writable>) -> Namespace<Writable> {
        let now_ms = self.timer.monotonic_now_ms();
        let handles = &mut self.lock();
        let entry = handles.entry(namespace_id.clone()).or_insert_with(|| {
            Arc::new(Mutex::new(HeldNamespace {
                handle,
                last_opened_at_ms: now_ms,
                closing: None,
                index_dirty: false,
                host_state: S::new(),
            }))
        });
        let held = entry
            .lock()
            .expect("a held namespace lock should not be poisoned");
        held.handle.clone()
    }

    /// Starts the open of the namespace's session, or joins the open that's
    /// running. The caller keeps the table locked, and the table has no
    /// entry for the namespace.
    ///
    /// The open runs in a task, so it runs to its end even when every caller
    /// that waits for it is dropped, and requests for other namespaces don't
    /// wait for it. The task first waits for the work of a session outside
    /// the table that was fenced or closed, which refuses an open until its
    /// work ends. The requests that wait for the open get handles of its one
    /// session, and the first of them puts it in the table (see
    /// [`Self::hold`]), so a request never opens a second session beside an
    /// entry, such as a session that another writer fenced. When every
    /// request that waited is dropped, nothing keeps the session, and the
    /// table gets no entry. A panic inside the open becomes an error, as a
    /// close's does (see [`Self::begin_close`]).
    fn begin_open(&self, namespace_id: &NamespaceId) -> NamespaceOpen {
        let mut opening = lock_opens(&self.opening);
        if let Some(open) = opening.get(namespace_id) {
            return open.clone();
        }
        let runtime = self.runtime.clone();
        let handles = Arc::clone(&self.handles);
        let opens = Arc::clone(&self.opening);
        let opened_id = namespace_id.clone();
        let task = tokio::spawn(async move {
            let open = async {
                runtime.wait_for_ended_session(&opened_id).await;
                runtime.open_namespace(&opened_id).await
            };
            let opened = AssertUnwindSafe(open)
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
            let _handles = lock_table(&handles);
            lock_opens(&opens).remove(&opened_id);
            opened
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

    /// Rechecks the seq, idle age, and exclusive ownership under the table lock.
    pub async fn close_if_idle(
        &self,
        namespace_id: &NamespaceId,
        expected_seq: Option<CommitSeq>,
        idle_after_ms: u64,
        is_quiet: impl FnOnce(&HeldNamespace<S>) -> bool,
    ) -> loonfs::Result<Option<CloseNamespaceReport>> {
        let closing = {
            let handles = self.lock();
            let Some(entry) = handles.get(namespace_id) else {
                return Ok(None);
            };
            let mut held = entry
                .lock()
                .expect("a held namespace lock should not be poisoned");
            // A fenced session stays in the table until an explicit close, and a
            // step that ran since the caller looked may have found the fence.
            if held.handle.session_status() == NamespaceSessionStatus::Fenced
                || !held.handle.is_exclusively_held()
                || held.handle.last_published_seq() != expected_seq
                || !is_quiet(&held)
                || self
                    .timer
                    .monotonic_now_ms()
                    .saturating_sub(held.last_opened_at_ms)
                    <= idle_after_ms
            {
                return Ok(None);
            }
            self.close_unless_shutting_down(namespace_id, entry, &mut held)?
        };
        closing.await.map(Some)
    }

    /// Closes the held session without the idle close's checks, and joins a
    /// close that's running.
    async fn close_held(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Option<CloseNamespaceReport>> {
        let closing = {
            let mut handles = self.lock();
            let Some(entry) = handles.get(namespace_id) else {
                return Ok(None);
            };
            let mut held = entry
                .lock()
                .expect("a held namespace lock should not be poisoned");
            if let HeldSession::Fenced = held.session() {
                // The session wrote nothing since its fence, so the close
                // has nothing to close, and it drops the session.
                drop(held);
                handles.remove(namespace_id);
                tracing::warn!(%namespace_id, "host closed a fenced writer session");
                return Ok(None);
            }
            self.close_unless_shutting_down(namespace_id, entry, &mut held)?
        };
        closing.await.map(Some)
    }

    /// Closes the held session when it's unused, as
    /// [`WriterSessions::close_if_unused`] describes, with the checks made
    /// under the table lock so that no open can take the handle in between.
    fn close_held_if_unused(&self, namespace_id: &NamespaceId) {
        // The close runs in a task, which needs a Tokio runtime. A handle
        // dropped outside one, such as at process exit, leaves the session.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let handles = self.lock();
        let Some(entry) = handles.get(namespace_id) else {
            return;
        };
        let mut held = entry
            .lock()
            .expect("a held namespace lock should not be poisoned");
        if held.closing.is_some()
            || held.index_dirty
            || !held.handle.is_exclusively_held()
            || held.handle.has_writer_epoch()
            || held.handle.session_status() == NamespaceSessionStatus::Fenced
        {
            return;
        }
        // The close's task runs to its end and removes the entry, so nothing
        // waits for it here.
        drop(self.close_unless_shutting_down(namespace_id, entry, &mut held));
    }

    /// Returns the runtime that the table opens sessions with.
    pub(crate) fn runtime(&self) -> &LoonFs<Writable> {
        &self.runtime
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

    fn close_if_unused(&self, namespace_id: &NamespaceId) {
        self.close_held_if_unused(namespace_id);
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
                .index_dirty = true;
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
    }
}
