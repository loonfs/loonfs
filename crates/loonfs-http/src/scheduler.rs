//! The maintenance scheduler: the due steps of each open session, and the
//! rounds that list every namespace and every pool in the store.

use crate::scheduler::metrics::SchedulerMetrics;
use crate::scheduler::retries::CallFailure;
use crate::{HostState, Namespaces};
use futures::{FutureExt as _, StreamExt as _};
use loonfs::metrics::MetricsRecorder;
use loonfs::{CommitSeq, Maintenance, MaintenanceCancellation, NamespaceId, SharedObjectStore};
use loonfs_grep::{GramIndexBuildPolicy, GrepWorker};
use loonfs_objectstore::layout::{list_namespace_ids, list_pool_ids, MAX_NAMESPACE_IDS_PER_PAGE};
use loonfs_objectstore::ObjectStoreError;
use loonfs_types::{panic_message, EffectiveLimit, MonotonicTimer};
use std::collections::HashSet;
use std::future::Future;
use std::num::{NonZeroU64, NonZeroUsize};
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinHandle;
use tokio::time::Sleep;

mod calls;
mod metrics;
mod operations;
mod retries;
mod steps;

/// The largest number of grep steps, build or reorganize, that one index
/// step runs while each grep step does some work.
const MAX_GREP_STEPS_PER_INDEX_STEP: usize = 16;

/// Longest failure backoff for a step that keeps failing on a held
/// namespace. The backoff after the first failure is one maintenance
/// interval, and each later failure in a row doubles it up to this bound.
const MAX_STEP_BACKOFF_MS: u64 = 60 * 60 * 1000;

/// The state that the scheduler keeps beside each session of its
/// [`Namespaces`] table, so a host builds the table as
/// `Namespaces<SchedulerState>`.
///
/// It records the seq that the scheduler last indexed, what the last
/// metadata step reported about the tail, and the retry state of each step
/// that the scheduler retries.
pub struct SchedulerState {
    indexed_seq: Option<CommitSeq>,
    /// When the tail's oldest commit reaches the fold age, on the
    /// scheduler's monotonic timer, as the last metadata step that succeeded
    /// reported it on the wall clock (see
    /// [`MetadataMaintenanceResponse::next_due_at_ms`](loonfs::MetadataMaintenanceResponse::next_due_at_ms)).
    fold_due_at_ms: Option<u64>,
    /// The highest seq the session had committed when its last metadata
    /// step started, whether or not that step succeeded, and `None` before
    /// the first step. A commit since then can leave work in the tail that
    /// no step has dated.
    last_step_seq: Option<CommitSeq>,
    metadata_retry: StepRetry,
    index_retry: StepRetry,
}

impl HostState for SchedulerState {
    /// Returns the state of a new session, which no step has run on.
    fn new() -> Self {
        Self {
            indexed_seq: None,
            fold_due_at_ms: None,
            last_step_seq: None,
            metadata_retry: StepRetry::default(),
            index_retry: StepRetry::default(),
        }
    }
}

/// When the scheduler next makes one call on a held namespace, and how many
/// times in a row that call has failed there.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StepRetry {
    /// The earliest time the scheduler makes the call again, on the
    /// scheduler's monotonic timer.
    pub(crate) retry_at_ms: u64,
    /// The call's failures in a row, zero after an attempt that didn't fail.
    pub(crate) attempts: u32,
}

/// Runs each open session's due steps every `maintenance_interval_ms`, and
/// a round over every namespace in the store every `round_interval_ms`.
///
/// Every step and every operation that publishes a manifest or writes a WAL
/// object runs on the namespace's writable handle, as the namespace's writer
/// session, which claims the namespace first when it has no writer epoch
/// (format spec, "Writer ownership"). So a step or an operation on a
/// namespace that another server writes displaces that server.
///
/// Every maintenance interval, a session that has a writer position
/// gets a metadata step when the step's retry time has come: a fold of the
/// WAL tail if one is due, then compaction units if one is due, through the
/// namespace's one fold path and one compaction path, which the session's
/// own fold and compaction also use. A step that the session's position
/// shows to be not due costs no store requests. The scheduler then runs the
/// first due step of index and close. A session without a position gets no
/// metadata step, because it isn't writing, and its namespace's metadata
/// gets a `metadata` operation from a round or from the deployment, as a
/// namespace without a session does. The one exception is a step
/// that reads the store. It runs when the tail's oldest commit reaches the
/// fold age, at the time that the session's last step reported, or once the
/// session has committed since that step, so that the tail of a session
/// whose position was dropped before the scheduler saw the position is dated
/// too. A metadata step that leaves work unfinished runs again
/// `metadata_retry_interval_ms` later, or sooner when the tail's oldest
/// commit reaches the fold age first.
///
/// Each held entry keeps one retry time per step, which the scheduler waits
/// for. A step that fails waits its failure backoff: one maintenance
/// interval, doubled for each failure in a row up to one hour. A failed
/// metadata step waits the later of its backoff and
/// `metadata_retry_interval_ms`, because its work remains. A success clears
/// the backoff. A step that panics counts as a `server_error` failure. The
/// panic stops neither the scheduler nor the steps of other namespaces.
///
/// A session closes after `idle_session_close_after_ms` without an open,
/// when nothing else is due, its metadata step in the same run found its
/// metadata caught up or it has no position, and no caller has its
/// handle. An open during close waits for its drain. A failing step keeps an
/// idle session held, so the scheduler retries the step, until its backoff
/// reaches one hour. A session that was closed or fenced, or whose namespace
/// is gone, closes once no caller has its handle.
///
/// A round runs at start and then every `round_interval_ms`, beside the
/// session steps. It lists every namespace in the store, including deleted
/// and retired ones. For each one, in a slot of its own, it sends the
/// namespace's operations when the config sets `send_operations`, and it
/// collects the namespace when the config sets `collection_pass`. Then, with
/// the collection pass on, it lists every pool and collects each one. Neither
/// half reads the other's results, so each can be turned off on its own, and
/// a round with both off lists nothing.
///
/// The collection pass makes every collection that the scheduler makes. A
/// collection needs no session and no claim, so the pass opens no session and
/// makes no metadata, index or retention call. The session steps collect
/// nothing, so an object that no manifest references any more is deleted by
/// the first round after it becomes reclaimable.
///
/// The operations of a namespace come from the items of its due report,
/// which the round reads as the maintenance API's due report does, with
/// [`Maintenance::due_maintenance`] for the fold, compaction and retention
/// items and [`GrepIndexing::index_due`] for the index item. The round reads
/// the two parts on their own, so a failure of one read ends only its own
/// part's operations. For each item that is due now, the round sends one operation through the table of sessions, the
/// way the HTTP API sends a request: a `metadata` operation
/// (`maintain_metadata_while_due`) for a fold or a compaction unit, and then
/// an advance of the retention floor under the namespace's window, because an
/// advance reads only folded commits and the metadata operation folds a
/// commit in the tail that is old enough for the window. Index work needs no
/// operation of its own. The round opens the namespace's session and marks
/// its index, so the session stays open and its next index step builds. An
/// operation for a namespace without an open session opens one, which claims
/// the namespace at its first publication, and an operation that another
/// writer fenced is sent once more in a new session, which claims the
/// namespace back. So a host with more than one server on a store turns
/// `send_operations` off on every server. A read that finds the namespace
/// deleted or missing ends the namespace's operations without a failure. An
/// operation keeps no retry state and changes no step's state, so the next
/// round sends a failed operation again.
///
/// The scheduler reads whether the runtime's writer sessions build (see
/// [`LoonFs::writer_builds`](loonfs::LoonFs::writer_builds)) from the runtime
/// that its table of sessions was built from. When they don't, a metadata
/// step folds and runs no compaction unit, no session gets an index step, and
/// a round sends a `metadata` operation only for a fold that is due now and
/// reads no index item, so it opens no session for a compaction unit or index
/// work alone.
///
/// The scheduler starts a session's steps without waiting for the steps
/// that other sessions started at the interval before, so a long step on one
/// session delays no other session's steps. Rounds and session steps share
/// `max_concurrent_maintenance` slots, and the scheduler never runs the
/// steps of one session twice at once. An operation and a step that reach
/// one session at once are both items in the session's publication lane, so
/// neither waits for the other except where the lane orders them. An
/// operation keeps its slot while it waits at the fold lock or for its turn
/// in the lane behind a running step, so a round over namespaces with long
/// steps running can fill the free slots with waiting operations, and other
/// sessions' steps wait for a slot meanwhile. A listing
/// failure stops a round from starting more namespaces or pools, and the
/// namespaces and pools it already started finish before it returns a
/// [`CollectionReport`] that isn't complete.
///
/// The scheduler runs nothing on its own until [`Self::start`] starts its
/// two loops. A host that decides when maintenance runs calls
/// [`Self::run_due_steps`] and [`Self::run_round`] instead, and
/// [`Self::cancel`] stops either way of running it.
#[derive(Clone)]
pub struct Scheduler {
    inner: Arc<SchedulerInner>,
}

/// What the collection pass of one round of the store listed and collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CollectionReport {
    /// The number of namespaces that the round listed, including those listed
    /// before a listing failed.
    pub namespaces: usize,
    /// The number of pools that the round listed, including those listed
    /// before a listing failed.
    pub pools: usize,
    /// The sum of `listed_bytes` over the responses of the round's
    /// collections (see [`GcResponse::listed_bytes`](loonfs::GcResponse::listed_bytes)).
    pub listed_bytes: u64,
    /// Whether the collection pass covered the whole store: both listings
    /// reached their last page, and each listed namespace and pool has a
    /// collection result. A listing that the scheduler's stop cut short didn't
    /// reach its last page. A collection that returned a response, or that
    /// found its namespace or pool gone, is a result. A collection that failed
    /// or didn't run isn't, so a round without the collection pass isn't
    /// complete.
    pub complete: bool,
    /// The earliest `next_reclamation_at_ms` in the responses of the round's
    /// collections, or `None` when no response includes a reclamation time.
    pub next_reclamation_at_ms: Option<u64>,
}

/// The result of the collection of one namespace or pool, or the sum of
/// several. A namespace or pool that the collection found gone adds zero
/// bytes.
#[derive(Debug, Clone, Copy, Default)]
struct Collected {
    listed_bytes: u64,
    next_reclamation_at_ms: Option<u64>,
}

impl Collected {
    /// Returns the sum of the listed bytes and the earlier reclamation time.
    fn add(self, other: Self) -> Self {
        Self {
            listed_bytes: self.listed_bytes.saturating_add(other.listed_bytes),
            next_reclamation_at_ms: self
                .next_reclamation_at_ms
                .into_iter()
                .chain(other.next_reclamation_at_ms)
                .min(),
        }
    }
}

/// What one listing of a round covered: whether the listing reached its last
/// page, the number of IDs that it listed, how many of them have a collection
/// result, and the sum of those results. A listing that failed or that the
/// scheduler's stop cut short didn't reach its last page.
#[derive(Debug, Default)]
struct Covered {
    finished: bool,
    listed: usize,
    collected: usize,
    sum: Collected,
}

/// The default of [`SchedulerConfig::max_concurrent_maintenance`], which the
/// reference server's config uses.
pub const DEFAULT_MAX_CONCURRENT_MAINTENANCE: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// The default of [`SchedulerConfig::maintenance_interval_ms`], which the
/// reference server's config uses.
pub const DEFAULT_MAINTENANCE_INTERVAL_MS: NonZeroU64 = NonZeroU64::new(5_000).unwrap();
/// The default of [`SchedulerConfig::metadata_retry_interval_ms`], which the
/// reference server's config uses.
pub const DEFAULT_METADATA_RETRY_INTERVAL_MS: NonZeroU64 = NonZeroU64::new(300_000).unwrap();
/// The default of [`SchedulerConfig::round_interval_ms`], which the
/// reference server's config uses.
pub const DEFAULT_ROUND_INTERVAL_MS: NonZeroU64 = NonZeroU64::new(86_400_000).unwrap();
/// The default of [`SchedulerConfig::idle_session_close_after_ms`], which the
/// reference server's config uses.
pub const DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS: NonZeroU64 = NonZeroU64::new(1_800_000).unwrap();

/// The cadence and limits of the scheduler, under the names of the
/// reference server's config settings.
#[derive(Debug, Clone, Copy)]
pub struct SchedulerConfig {
    /// How many namespaces the scheduler runs steps on at once, shared by
    /// rounds and session steps.
    pub max_concurrent_maintenance: NonZeroUsize,
    /// Milliseconds between the scheduler's runs of each held session's due
    /// steps, and the backoff after a step's first failure.
    pub maintenance_interval_ms: NonZeroU64,
    /// Milliseconds before a metadata step that left work runs again.
    pub metadata_retry_interval_ms: NonZeroU64,
    /// Milliseconds between rounds, after the round at start.
    pub round_interval_ms: NonZeroU64,
    /// How long, in milliseconds, after a held session's last open the
    /// scheduler waits before it closes the session, when the session has
    /// nothing due and no caller.
    pub idle_session_close_after_ms: NonZeroU64,
    /// Whether each round makes the collection pass, which makes every
    /// collection that the scheduler makes. A host that leaves the store's
    /// collection to another process sets this to `false`.
    pub collection_pass: bool,
    /// Whether each round sends every listed namespace the operations that
    /// its due report shows due, which claims a namespace that another
    /// server writes. A host with more than one server on a store sets this
    /// to `false` on every server.
    pub send_operations: bool,
}

impl Default for SchedulerConfig {
    /// Returns the `DEFAULT_*` constants of this crate, with both halves of
    /// the round on, which is the setting of a store with one host.
    ///
    /// A deployment of several nodes turns `send_operations` off on every
    /// node, because a node that sends operations claims the namespaces that
    /// other nodes write, and leaves `collection_pass` on in at most one
    /// process, because a second pass doubles the pass's requests.
    fn default() -> Self {
        Self {
            max_concurrent_maintenance: DEFAULT_MAX_CONCURRENT_MAINTENANCE,
            maintenance_interval_ms: DEFAULT_MAINTENANCE_INTERVAL_MS,
            metadata_retry_interval_ms: DEFAULT_METADATA_RETRY_INTERVAL_MS,
            round_interval_ms: DEFAULT_ROUND_INTERVAL_MS,
            idle_session_close_after_ms: DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS,
            collection_pass: true,
            send_operations: true,
        }
    }
}

struct SchedulerInner {
    store: SharedObjectStore,
    /// The maintenance of the runtime that `namespaces` was built from, which
    /// reads what maintenance is due and collects garbage.
    maintenance: Maintenance,
    grep: Option<GrepIndexing>,
    namespaces: Arc<Namespaces<SchedulerState>>,
    timer: Arc<dyn MonotonicTimer>,
    config: SchedulerConfig,
    /// The namespaces whose steps are running, so that two runs of
    /// [`Scheduler::run_due_steps`] never run one session's steps at once.
    running_steps: Mutex<HashSet<NamespaceId>>,
    slots: Semaphore,
    page_limit: EffectiveLimit,
    stop: MaintenanceCancellation,
    metrics: SchedulerMetrics,
}

/// The grep worker of a host that builds the grep index of the namespaces
/// that it writes, and the build policy of its steps.
///
/// The host passes one `GrepIndexing` value to its [`Scheduler`], whose index steps run
/// under the policy, and to its HTTP API ([`HttpHandles::grep_indexing`](crate::HttpHandles::grep_indexing)),
/// whose grep index routes run on the worker and whose due report checks
/// index work under the same policy.
#[derive(Clone)]
pub struct GrepIndexing {
    worker: GrepWorker<SharedObjectStore>,
    policy: GramIndexBuildPolicy,
}

impl GrepIndexing {
    /// Builds the indexing of `worker`, whose steps run under `policy`.
    pub fn new(worker: GrepWorker<SharedObjectStore>, policy: GramIndexBuildPolicy) -> Self {
        Self { worker, policy }
    }

    /// Returns the worker that builds the index.
    pub fn worker(&self) -> &GrepWorker<SharedObjectStore> {
        &self.worker
    }

    /// Returns whether the namespace's grep index has work that an index
    /// step under this indexing's policy would do (see
    /// [`GrepWorker::index_due`]). The check reads the namespace's newest
    /// manifest, and for an active index the change feed above the index,
    /// and writes nothing.
    ///
    /// The method returns the worker's future itself rather than awaiting it
    /// in a future of its own, because one more nested future takes the
    /// round's future past the compiler's recursion limit for its `Send`
    /// check.
    pub fn index_due<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
    ) -> impl std::future::Future<Output = loonfs_grep::Result<bool>> + Send + 'a {
        self.worker.index_due(namespace_id, self.policy)
    }
}

impl Scheduler {
    /// Builds a scheduler over the sessions of `namespaces`, with the cadence
    /// and limits in `config`, and starts no loop. The scheduler reads the
    /// store and the monotonic timer of the runtime that `namespaces` was
    /// built from, and it runs maintenance through that runtime too, on the
    /// writable handles of the table's sessions. `grep` is the indexing of a
    /// host that builds the grep index of the namespaces that it writes, and
    /// `None` otherwise. The scheduler registers its metrics with
    /// `recorder`.
    pub fn new(
        config: SchedulerConfig,
        namespaces: Arc<Namespaces<SchedulerState>>,
        grep: Option<GrepIndexing>,
        recorder: &dyn MetricsRecorder,
    ) -> Self {
        let runtime = namespaces.runtime();
        Self {
            inner: Arc::new(SchedulerInner {
                store: runtime.object_store(),
                timer: runtime.monotonic_timer(),
                maintenance: runtime.maintenance(),
                grep,
                namespaces,
                config,
                running_steps: Mutex::default(),
                slots: Semaphore::new(config.max_concurrent_maintenance.get()),
                page_limit: EffectiveLimit::new(MAX_NAMESPACE_IDS_PER_PAGE),
                stop: MaintenanceCancellation::new(),
                metrics: SchedulerMetrics::register(recorder),
            }),
        }
    }

    /// Stops the scheduler from starting new steps, and stops a running
    /// compaction unit at its next block. Returns at once.
    pub fn cancel(&self) {
        self.inner.stop.cancel();
    }

    /// Lists `page_limit` namespace ids per store request instead of the
    /// most a provider returns, so a test can cross a page boundary.
    #[cfg(test)]
    pub(crate) fn page_limit(mut self, page_limit: EffectiveLimit) -> Self {
        Arc::get_mut(&mut self.inner)
            .expect("a new scheduler should have one owner")
            .page_limit = page_limit;
        self
    }

    /// Runs one round: the operations and the collection of every namespace
    /// that the store lists, as the config sets them, and then, with the
    /// collection pass on, a collection of every pool that the store lists.
    ///
    /// Returns what the round listed and collected, once the operations and
    /// collections it had started finished. A failed call on one namespace or
    /// pool doesn't stop the round, and a listing failure stops it from
    /// starting more namespaces or pools. The report isn't complete after a
    /// failed listing, a listing that the stop cut short, a failed
    /// collection, or a round without the collection pass.
    /// After the [`Scheduler`] is stopped, no namespace starts its operations
    /// or its collection, no pool starts its collection, and a running
    /// compaction unit stops at its next block.
    /// A scheduler whose config sets neither `collection_pass` nor
    /// `send_operations` lists nothing and returns a report of zero
    /// namespaces and pools that isn't complete.
    ///
    /// A session that the round opens for index work is built for and closed
    /// only by the session steps, so a host that calls this itself also calls
    /// [`Self::run_due_steps`].
    pub async fn run_round(&self) -> CollectionReport {
        let inner = &self.inner;
        let config = &inner.config;
        if !config.collection_pass && !config.send_operations {
            return CollectionReport {
                namespaces: 0,
                pools: 0,
                listed_bytes: 0,
                complete: false,
                next_reclamation_at_ms: None,
            };
        }
        let started_at_ms = inner.timer.monotonic_now_ms();
        let (namespaces, mut listing) = self.run_on_every_namespace().await;
        // A pool listing that doesn't run didn't reach its last page, so a
        // round without the collection pass isn't complete.
        let mut pools = Covered::default();
        if config.collection_pass && listing.is_ok() {
            (pools, listing) = self.collect_every_pool().await;
        }
        let sum = namespaces.sum.add(pools.sum);
        let report = CollectionReport {
            namespaces: namespaces.listed,
            pools: pools.listed,
            listed_bytes: sum.listed_bytes,
            complete: [&namespaces, &pools]
                .iter()
                .all(|covered| covered.finished && covered.collected == covered.listed),
            next_reclamation_at_ms: sum.next_reclamation_at_ms,
        };
        let elapsed_ms = inner.timer.monotonic_now_ms().saturating_sub(started_at_ms);
        inner
            .metrics
            .round_seconds
            .record(Duration::from_millis(elapsed_ms).as_secs_f64());
        match listing {
            Ok(()) => {
                inner.metrics.rounds_ok.increment(1);
                inner
                    .metrics
                    .namespaces
                    .set(i64::try_from(report.namespaces).unwrap_or(i64::MAX));
                tracing::info!(
                    namespaces = report.namespaces,
                    pools = report.pools,
                    listed_bytes = report.listed_bytes,
                    complete = report.complete,
                    elapsed_ms,
                    "maintenance round finished"
                );
            }
            Err(error) => {
                inner.metrics.rounds_failed.increment(1);
                tracing::warn!(
                    error = %error,
                    elapsed_ms,
                    "namespace or pool listing failed; the next round lists again"
                );
            }
        }
        report
    }

    /// Collects every pool that the store lists, with the concurrency of the
    /// round's namespaces, and returns what it covered and whether its
    /// listing failed, once the collections it had started returned.
    async fn collect_every_pool(&self) -> (Covered, Result<(), ObjectStoreError>) {
        let inner = &self.inner;
        self.run_on_listed_ids(
            |start_after| async move {
                let page =
                    list_pool_ids(&*inner.store, start_after.as_ref(), inner.page_limit).await?;
                Ok((page.pool_ids, page.next_cursor))
            },
            |pool_id| async move { self.gc_pool(&pool_id).await },
        )
        .await
    }

    /// Runs the round's work on every namespace that the store lists (see
    /// [`Self::run_on_namespace`]), and returns what it covered and whether
    /// its listing failed.
    async fn run_on_every_namespace(&self) -> (Covered, Result<(), ObjectStoreError>) {
        let inner = &self.inner;
        self.run_on_listed_ids(
            |start_after| async move {
                let page =
                    list_namespace_ids(&*inner.store, start_after.as_ref(), inner.page_limit)
                        .await?;
                Ok((page.namespace_ids, page.next_cursor))
            },
            |namespace_id| self.run_on_namespace(namespace_id),
        )
        .await
    }

    /// Takes a slot, sends the namespace's operations when the config sets
    /// `send_operations`, and collects the namespace when it sets
    /// `collection_pass`. Returns the collection's result, or `None` when the
    /// collection failed or didn't run.
    async fn run_on_namespace(&self, namespace_id: NamespaceId) -> Option<Collected> {
        let inner = &self.inner;
        let _permit = tokio::select! {
            biased;
            () = inner.stop.cancelled() => return None,
            permit = inner.slots.acquire() => permit.ok()?,
        };
        if inner.config.send_operations {
            self.send_operations(&namespace_id).await;
        }
        if !inner.config.collection_pass {
            return None;
        }
        self.collect(&namespace_id).await
    }

    /// Runs `work` on every ID that `list_page` lists, with
    /// `max_concurrent_maintenance` at once, and returns what it covered and
    /// whether the listing failed, once the work it had started returned.
    /// `work` returns the ID's collection result, or `None` when the
    /// collection failed or didn't run.
    ///
    /// `list_page` lists the page after a cursor, or the first page for
    /// `None`, and returns the page's IDs and the next page's cursor. The
    /// round lists a page when a slot is free, and starts no more work after
    /// a listing failure or after the [`Scheduler`] is stopped.
    async fn run_on_listed_ids<Id, Cursor, Page, Work>(
        &self,
        list_page: impl Fn(Option<Cursor>) -> Page + Send + Sync,
        work: impl Fn(Id) -> Work + Send + Sync,
    ) -> (Covered, Result<(), ObjectStoreError>)
    where
        Id: Send,
        Cursor: Send,
        Page: Future<Output = Result<(Vec<Id>, Option<Cursor>), ObjectStoreError>> + Send,
        Work: Future<Output = Option<Collected>> + Send,
    {
        let inner = &self.inner;
        let list_page = &list_page;
        // Boxed for the same reason as the work on each ID: the spawned
        // scheduler's `Send` check fails on the unboxed listing future.
        let pages = futures::stream::try_unfold(Some(None), move |start_after| async move {
            let Some(start_after) = start_after else {
                return Ok(None);
            };
            let (ids, next_cursor) = list_page(start_after).await?;
            Ok(Some(((ids, next_cursor.is_none()), next_cursor.map(Some))))
        })
        .boxed();
        let mut finished = false;
        let mut listed = 0;
        let mut listing = Ok(());
        let (collected, sum) = pages
            .filter_map(|page| {
                let ids = match page {
                    Ok((ids, last)) => {
                        finished = last;
                        listed += ids.len();
                        Some(futures::stream::iter(ids))
                    }
                    Err(error) => {
                        listing = Err(error);
                        None
                    }
                };
                futures::future::ready(ids)
            })
            .flatten()
            .take_until(inner.stop.cancelled())
            // Boxed so the spawned scheduler's `Send` check does not recurse
            // through every engine future that the work awaits.
            .map(|id| work(id).boxed())
            .buffer_unordered(inner.config.max_concurrent_maintenance.get())
            .filter_map(futures::future::ready)
            .fold((0, Collected::default()), |(collected, sum), id_result| {
                futures::future::ready((collected + 1, sum.add(id_result)))
            })
            .await;
        (
            Covered {
                finished,
                listed,
                collected,
                sum,
            },
            listing,
        )
    }
}

/// Runs one call on a namespace, and contains a panic in it as a
/// `server_error` failure, so the call backs off and is retried like any
/// failed call, and the scheduler goes on with its other calls and
/// namespaces.
async fn contain<T>(work: impl Future<Output = Result<T, CallFailure>>) -> Result<T, CallFailure> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .unwrap_or_else(|payload| {
            Err(CallFailure::Panic {
                panic: panic_message(payload.as_ref()).to_owned(),
            })
        })
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .expect("a maintenance scheduler lock should not be poisoned")
}

/// The loops of a scheduler that [`Scheduler::start`] started. Stop them
/// with [`Self::stop`] before the runtime shuts down.
///
/// Dropping this value aborts the loops, which drops the steps still
/// running, as a stop at its deadline does. So a host whose serving future
/// is dropped, such as a listener that its process stops and starts again,
/// leaves no loop running. The drop doesn't cancel the scheduler, so
/// [`Scheduler::start`] can start its loops again.
pub struct RunningScheduler {
    scheduler: Scheduler,
    task: JoinHandle<()>,
}

impl Drop for RunningScheduler {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl RunningScheduler {
    /// Cancels the scheduler and waits for the calls it is running to
    /// return, until `deadline`. When the deadline ends first, aborts the
    /// scheduler, which drops the steps still running, and logs a warning
    /// that includes `shutdown_deadline_ms`. A dropped step leaves what a
    /// crash leaves. Like an expired request drain, that is not an error.
    pub async fn stop(
        mut self,
        deadline: Pin<&mut Sleep>,
        shutdown_deadline_ms: u64,
    ) -> loonfs::Result<()> {
        self.scheduler.cancel();
        tokio::select! {
            biased;
            joined = &mut self.task => joined.map_err(|error| {
                loonfs::Error::RuntimeTask(format!("maintenance scheduler failed: {error}"))
            }),
            () = deadline => {
                self.task.abort();
                // The dropped steps are gone before the runtime shuts down.
                let _ = (&mut self.task).await;
                tracing::warn!(
                    shutdown_deadline_ms,
                    "shutdown deadline passed before the scheduler stopped; its running steps \
                     are abandoned"
                );
                Ok(())
            }
        }
    }
}

#[cfg(test)]
mod tests;
