//! Runtime publication service for namespace mutations.
//!
//! Each namespace writer session has two serial queues: the commit queue,
//! which sends its WAL puts, and the publication lane, which sends its
//! manifest puts. Concurrent commits may share a WAL object and head update.
//! A request with the commit ID of a queued request goes into a later batch,
//! even when it is the same request, so every request gets its own result. A
//! namespace deletion and a retention advance run in their caller's task,
//! and pause the commit queue only for the fold of what arrived and their
//! last manifest: the tombstone, or the advance's manifest.
//! Every manifest publication of the session other than an acquisition (a fold, a
//! compaction unit, an extension entry, a window change, a retention
//! advance's manifest, a deletion's manifests, and a snapshot's record put
//! with its verification) takes its turn in the lane, and an acquisition keeps the
//! lane and the commit queue while it runs. A commit of a session that has
//! its writer epoch never waits for a manifest put.
//!
//! A new commit that reaches the write stop waits at the front of the queue
//! for the session's fold, for at most the publication policy's write-stop
//! wait. The worker releases its publication slot while the commit waits.
//!
//! Admitted work continues if its caller is cancelled. Shutdown closes
//! admission, closes every session with its fold, and drains the queues
//! through [`LoonFs::shutdown`](crate::LoonFs::shutdown).
//! [`LoonFs::drain`](crate::LoonFs::drain) drains them without closing
//! admission.
//!
//! The registry keeps one table of live sessions, for two reasons: an open
//! returns the session a handle already has, and shutdown closes every
//! session. The host sets how long a session stays open by keeping its
//! writable [`Namespace`](crate::Namespace).

mod admission;
mod compaction;
mod deletion;
mod folds;
mod install;
mod maintenance;
pub(crate) mod metrics;
mod position;
mod queue;
mod registry;
mod retention_advance;
mod session_tasks;
mod two_folds;
mod worker;
mod write_stop;

use crate::runtime_core::{HeadPositions, ReadPositionSlot, RuntimeCore};
use crate::{CoreError, SharedObjectStore, WriterState};
use admission::PublicationAdmission;
#[cfg(test)]
pub(crate) use compaction::MAX_COMPACTION_UNITS_PER_CALL;
use folds::NamespaceTurns;
pub(crate) use folds::{fold_due, FoldWhen, NamespaceFold, WalTailState, WhenStopped};
use loonfs_core::control::{Held, LoadedManifest};
use loonfs_core::publish::{
    LaneGuard, LockedWriterSessionStatus, NamespaceCommitEngine, PublicationLane,
    WriterSessionStatus,
};
use loonfs_core::time::Observation;
use loonfs_core::MaintenanceCancellation;
use loonfs_types::{CommitSeq, NamespaceId, WriterId};
pub(crate) use maintenance::AdmittedMaintenance;
use queue::{OpenBatch, RequestWaiter};
use registry::RegistryShared;
pub use registry::{CloseNamespaceReport, ClosedSession, NamespaceSessionStatus, SessionEnd};
pub(crate) use registry::{MergeReservation, NamespaceSession, PublisherRegistry};
use session_tasks::{SessionTask, WorkerHandle};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::runtime::Handle;
use tokio::sync::watch;
use tokio::sync::Mutex as AsyncMutex;
use worker::elapsed_ms_from;

/// What every namespace publisher of one runtime shares: the runtime core,
/// the writer and its ID, the Tokio runtime that runs the publisher tasks,
/// and the publication admission.
struct PublisherContext {
    /// Strong: the runtime core owns neither the registry nor the writer, so
    /// keeping it here cannot cycle. Publications read through its caches,
    /// and the core keeps only a weak reference back (see
    /// [`PublisherRegistry::head_positions`]).
    runtime_core: RuntimeCore,
    /// Weak: the state belongs to the writer, and a publication is the
    /// writer's work. Publish work upgrades per unit and reports
    /// `shutting_down` once the writer is gone, so dropping the writer stops
    /// new work without ever leaving the caches or store dangling.
    writer: Weak<WriterState>,
    /// The writer ID that each publisher's engine commits as.
    writer_id: WriterId,
    runtime: Handle,
    admission: Arc<PublicationAdmission>,
}

/// The commit queue, the publication lane and the publication worker for one
/// namespace's writer session.
///
/// The session's locks are taken in one order: the namespace's fold lock,
/// then the publication lane, then the namespace's head gate, then the
/// engine, which is the commit queue (see [`Self::lock_engine`]). No task takes
/// the lane while it has the engine, so an acquisition, which keeps the lane
/// and the engine, can't wait for an item of the lane that waits for the
/// engine.
#[derive(Clone)]
struct NamespacePublisher {
    context: Arc<PublisherContext>,
    namespace_id: NamespaceId,
    state: Arc<Mutex<NamespacePublisherState>>,
    /// Admission keeps this lock locked until it reserves bytes against the observed
    /// tail, so a publication cannot change that tail before the reservation.
    /// Lock it through [`Self::lock_engine`].
    ///
    /// The publisher builds the engine when the publisher is created and
    /// keeps it for its whole life, because the engine's writer session
    /// status (the acquired epoch and terminal fencing state) describes this
    /// process and can't be reconstructed from object storage. Invalidation
    /// drops only the engine's position and the position's WAL tail.
    engine: Arc<AsyncMutex<NamespaceCommitEngine<SharedObjectStore>>>,
    /// The session's publication lane, through which every manifest
    /// publication of the session goes, from the engine (see
    /// [`PublicationLane`]). The lane also keeps the session's status, which
    /// admission reads while another task has the engine locked. A unit of
    /// the commit queue never waits for the lane, so a commit never waits
    /// for a manifest put. Lock it through [`Self::lock_lane`].
    lane: PublicationLane,
    /// The engine's position as of the last release of the engine, brought
    /// up to the newest manifest that this runtime published for the
    /// namespace, which reads in this runtime start from. A publication
    /// records its manifest here without locking the engine.
    read_position: Arc<ReadPositionSlot>,
    /// The namespace's head gate, which every turn of the engine keeps
    /// exclusively (see [`Self::lock_engine`]). Strong, so every session of the namespace in
    /// this runtime and every read of it finds the same gate while this
    /// session exists (see [`HeadPositions::head_gate`]).
    head_gate: Arc<tokio::sync::RwLock<()>>,
    /// Weak: the session table owns its publishers, and a strong reference
    /// back would cycle the whole structure into a leak. The registry is
    /// dropped with the runtime's last handle, so the session's running
    /// tasks and the drop of its last handle can find no table entry to
    /// remove.
    shared: Weak<RegistryShared>,
    /// The session's stop, set once the session stops admitting work, is
    /// fenced, or finds its namespace deleted. A session never compacts again
    /// after that, and a host's fold, unit or snapshot that waits for a lock
    /// or a permit stops waiting.
    stop: MaintenanceCancellation,

    /// Set by the first release of the engine or of the lane after the
    /// session's status ended it (see [`Self::record_session_end`]), so the
    /// session records its end once.
    session_end_recorded: Arc<AtomicBool>,
    /// The number of the newest manifest of this session whose document
    /// bytes the session recorded in a metric (see
    /// [`Self::record_published_manifest`]), or 0 before the first.
    recorded_manifest_no: Arc<AtomicU64>,
    /// Signals each fold of this session's namespace that publishes, so a
    /// worker waiting at the write stop wakes once that fold frees room,
    /// even when the fold task goes on to fold again.
    fold_published: watch::Sender<()>,
    /// The namespace's fold and compaction locks, which the session's clones
    /// share. A later session of the namespace in this runtime has locks of
    /// its own, because only the session's fold and compaction tasks and the
    /// maintenance it admitted take these locks, and the registry removes a
    /// session only after all of them have ended and the session can't start
    /// another (see `NamespacePublisherState::has_ended`).
    turns: Arc<NamespaceTurns>,
}

/// The engine of one publisher, locked through
/// [`NamespacePublisher::lock_engine`].
///
/// Releasing it stores the engine's position where reads start from it (see
/// [`NamespacePublisher::release_engine`]). Every task that locks the engine
/// goes through this guard, so the stored position matches the engine as of
/// its last release.
struct LockedEngine<'a> {
    publisher: &'a NamespacePublisher,
    /// `None` only while `drop` runs.
    guard: Option<tokio::sync::MutexGuard<'a, NamespaceCommitEngine<SharedObjectStore>>>,
    /// The namespace's head gate, kept exclusively for the whole turn and
    /// taken before the engine. Fields drop after `drop` runs, so the gate is
    /// released after the release of the engine has stored the position.
    _gate: tokio::sync::RwLockWriteGuard<'a, ()>,
}

impl std::ops::Deref for LockedEngine<'_> {
    type Target = NamespaceCommitEngine<SharedObjectStore>;

    fn deref(&self) -> &NamespaceCommitEngine<SharedObjectStore> {
        self.guard
            .as_ref()
            .expect("a locked engine keeps its guard")
    }
}

impl std::ops::DerefMut for LockedEngine<'_> {
    fn deref_mut(&mut self) -> &mut NamespaceCommitEngine<SharedObjectStore> {
        self.guard
            .as_mut()
            .expect("a locked engine keeps its guard")
    }
}

impl Drop for LockedEngine<'_> {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            self.publisher.release_engine(guard);
        }
    }
}

/// The publication lane of one publisher, kept through
/// [`NamespacePublisher::lock_lane`].
///
/// Releasing it finishes the lane's turn (see
/// [`NamespacePublisher::release_lane`]).
pub(crate) struct KeptLane<'a> {
    publisher: &'a NamespacePublisher,
    /// `None` only while `drop` runs.
    guard: Option<LaneGuard<'a>>,
}

impl<'a> std::ops::Deref for KeptLane<'a> {
    type Target = LaneGuard<'a>;

    fn deref(&self) -> &LaneGuard<'a> {
        self.guard.as_ref().expect("a kept lane keeps its guard")
    }
}

impl<'a> std::ops::DerefMut for KeptLane<'a> {
    fn deref_mut(&mut self) -> &mut LaneGuard<'a> {
        self.guard.as_mut().expect("a kept lane keeps its guard")
    }
}

impl Drop for KeptLane<'_> {
    fn drop(&mut self) {
        drop(self.guard.take());
        self.publisher.release_lane();
    }
}

/// Whether the runtime admits a session's work. The session's writer status
/// ends a session too, with a fence, a deleted namespace or a put whose
/// outcome is unknown, and [`NamespacePublisherState::end`] reads the two
/// together.
enum PublisherAdmissionStatus {
    Open,
    /// Set by the registry's admission close. Everything already queued
    /// keeps publishing, and every close of the session is admitted, so
    /// shutdown's close folds the tail (see
    /// [`NamespaceSession::admit_close`]).
    ShutDown,
    /// Set by [`NamespaceSession::close`]. Everything already queued keeps
    /// publishing.
    Closed,
}

struct NamespacePublisherState {
    /// Admitted commits in admission order, which coalesce into the tail
    /// batch.
    queue: VecDeque<OpenBatch>,
    /// The caller of each request that is queued or being published, by the
    /// request's number in admission order.
    in_flight: HashMap<u64, RequestWaiter>,
    /// The number of requests admitted so far, which numbers the next one.
    admissions: u64,
    admission: PublisherAdmissionStatus,
    /// The worker draining `queue`, while one is running. A live entry is
    /// what makes the loop single-flight: a worker installs itself under
    /// the admission lock and releases the slot under the same lock that
    /// finds the queue empty. That single flight is what makes the queue's
    /// admission order deterministic.
    worker: Option<WorkerHandle>,
    fold: Option<SessionTask>,
    /// One metadata compaction at a time, started when a fold publishes.
    compaction: Option<SessionTask>,
    /// The number of maintenance calls that hosts run on the session now
    /// (see [`maintenance::AdmittedMaintenance`]), which the session's close
    /// and the runtime's drain wait to reach zero. It's at most the number
    /// of the session's handles' calls in flight.
    maintenance: watch::Sender<usize>,
    next_task_id: u64,
    /// The last reserved WAL put. `None` is an idle namespace: nothing was
    /// queued when its last batch settled, so the next request publishes
    /// immediately.
    last_publish: Option<Observation>,
    /// The seq of the newest commit this session published, and `None`
    /// before its first.
    last_published_seq: Option<CommitSeq>,
    /// The candidates of this namespace that the queue depth metric counts,
    /// which [`NamespacePublisher::count_queued`] keeps equal to the
    /// candidates in `queue`.
    counted_candidates: usize,
}

impl NamespacePublisherState {
    /// Why the session admits no more work, or `None` while it's open. Every
    /// reader of the session's lifecycle goes through this one reading of
    /// the session's writer status, `session`, and the runtime's admission.
    /// The writer status comes first, so a fenced session that is closed
    /// stays fenced.
    fn end(&self, session: &WriterSessionStatus) -> Option<SessionEnd> {
        SessionEnd::of_writer(session).or(match self.admission {
            PublisherAdmissionStatus::Open => None,
            PublisherAdmissionStatus::ShutDown => Some(SessionEnd::ShutDown),
            PublisherAdmissionStatus::Closed => Some(SessionEnd::Closed),
        })
    }

    /// Whether any of the session's work is running: its worker, its fold
    /// task, its compaction task, or a maintenance call.
    fn has_running_work(&self) -> bool {
        self.worker.as_ref().is_some_and(WorkerHandle::is_running)
            || self.fold.as_ref().is_some_and(SessionTask::is_running)
            || self
                .compaction
                .as_ref()
                .is_some_and(SessionTask::is_running)
            || *self.maintenance.borrow() > 0
    }
}

impl NamespacePublisher {
    pub(super) fn new(namespace_id: NamespaceId, shared: &Arc<RegistryShared>) -> Self {
        let engine = NamespaceCommitEngine::new(
            shared.context.runtime_core.namespace_store(&namespace_id),
            shared.context.writer_id.clone(),
        );
        let lane = engine.publication_lane();
        let read_position = Arc::new(ReadPositionSlot::new(
            namespace_id.clone(),
            shared.context.runtime_core.head_and_wal_tail_cache(),
            lane.session_status().clone(),
        ));
        let head_gate = shared.head_gate(&namespace_id);
        Self {
            context: Arc::clone(&shared.context),
            namespace_id,
            state: Arc::new(Mutex::new(NamespacePublisherState {
                queue: VecDeque::new(),
                in_flight: HashMap::new(),
                admissions: 0,
                admission: PublisherAdmissionStatus::Open,
                worker: None,
                fold: None,
                compaction: None,
                maintenance: watch::Sender::new(0),
                next_task_id: 0,
                last_publish: None,
                last_published_seq: None,
                counted_candidates: 0,
            })),
            engine: Arc::new(AsyncMutex::new(engine)),
            lane,
            read_position,
            head_gate,
            shared: Arc::downgrade(shared),
            stop: MaintenanceCancellation::default(),
            session_end_recorded: Arc::new(AtomicBool::new(false)),
            recorded_manifest_no: Arc::new(AtomicU64::new(0)),
            fold_published: watch::Sender::new(()),
            turns: Arc::default(),
        }
    }

    fn lock_state(&self) -> std::sync::MutexGuard<'_, NamespacePublisherState> {
        lock_state(&self.state)
    }

    /// Open becomes closed, and the session's compaction is cancelled.
    pub(super) fn close_admission(&self) {
        let mut state = self.lock_state();
        if matches!(state.admission, PublisherAdmissionStatus::Open) {
            state.admission = PublisherAdmissionStatus::ShutDown;
        }
        self.stop.cancel();
    }

    /// Returns where the session is in its lifecycle.
    pub(super) fn status(&self) -> NamespaceSessionStatus {
        let state = self.lock_state();
        match state.end(&self.lane.session_status().lock()) {
            None => NamespaceSessionStatus::Open,
            Some(end) if state.has_running_work() => NamespaceSessionStatus::Closing(end),
            Some(end) => NamespaceSessionStatus::Ended(end),
        }
    }

    /// Claims the namespace for this session and loads its position, which
    /// a session does once, when it opens (format spec, "Writer ownership").
    /// Nothing else in the session acquires an epoch. A claim puts a
    /// manifest and a fence, so it takes one of the runtime's publication
    /// slots, as a commit batch does, and it keeps the publication lane and
    /// the engine, in the order of the session's locks.
    ///
    /// A session that has its epoch claims nothing. An open of a session
    /// that another open is claiming waits for that claim at the publication
    /// lane, and finds the session's epoch. The claim that acquired the
    /// epoch can have failed to load the position, so an open that finds the
    /// epoch makes sure of the position too (see [`Self::writer_position`]),
    /// and returns that load's error. So an open returns a session that has
    /// had its epoch and its position, whichever open claimed.
    pub(super) async fn claim(&self) -> crate::Result<()> {
        if !self.has_writer_epoch() && self.claim_when_new().await? {
            return Ok(());
        }
        self.writer_position().await.map(drop)
    }

    /// Claims the namespace when the session has no epoch, and returns
    /// whether this call claimed. A call that waited for another open's
    /// claim returns `false`.
    async fn claim_when_new(&self) -> crate::Result<bool> {
        let _publication = self.context.admission.publication_permit().await;
        let lane = self.lock_lane().await;
        let mut engine = self.lock_engine().await;
        if self.has_writer_epoch() {
            return Ok(false);
        }
        // A claim that another open made can have found the session fenced
        // or its namespace deleted.
        drop(self.live_session()?);
        engine.claim(&lane).await?;
        Ok(true)
    }

    /// Removes this session from the table once it has ended and nothing it
    /// admitted is still running. Dropping the last handle, the worker's
    /// exit, the fold's exit, a close, and the end of a maintenance call each
    /// call this, so whichever of them comes last removes the session (see
    /// [`Self::is_over`]).
    /// A session the registry has removed never starts a task and never
    /// has queued work. Admission and task starts keep the writer-session
    /// lock through their decision, so fencing prevents both before removal.
    pub(super) fn forget_if_ended(&self) {
        let Some(shared) = self.shared.upgrade() else {
            return;
        };
        let mut registry = shared.lock_state();
        let held = match registry.sessions.get(&self.namespace_id) {
            Some(live) if Arc::ptr_eq(&live.publisher.state, &self.state) => live.is_held(),
            _ => return,
        };
        if !self.is_over(held) {
            return;
        }
        // Reads stop finding the session once it's removed, so its position
        // ends here and becomes the namespace's cached head.
        self.read_position.end_as_cached_head();
        registry.sessions.remove(&self.namespace_id);
        drop(registry);
        shared.sessions_open.add(-1);
    }

    /// Whether the table drops the session, which a handle refers to when
    /// `held`. The table keeps a session while any of its work is running.
    /// It keeps an open session that a handle refers to, because the handle
    /// can submit work. It keeps a fenced session that a handle refers to,
    /// so that a fold that the runtime starts by itself finds the fence (see
    /// [`PublisherRegistry::open_session_for_fold`]). It keeps a session that
    /// the runtime's shutdown stopped and a handle refers to, so that
    /// shutdown's close finds the session and folds its tail.
    pub(super) fn is_over(&self, held: bool) -> bool {
        let state = self.lock_state();
        if state.has_running_work() {
            return false;
        }
        match state.end(&self.lane.session_status().lock()) {
            None | Some(SessionEnd::Fenced(_) | SessionEnd::ShutDown) => !held,
            Some(SessionEnd::NamespaceGone | SessionEnd::OutcomeUnknown | SessionEnd::Closed) => {
                true
            }
        }
    }

    /// Returns the session's writer status when the session admits work, or
    /// the refusal of its end (see [`SessionEnd::refusal`]). The status is
    /// locked so that it can't end the session while the caller decides on
    /// admission or a task start.
    pub(super) fn admitted_session(
        &self,
        state: &NamespacePublisherState,
    ) -> std::result::Result<LockedWriterSessionStatus<'_>, CoreError> {
        let session = self.lane.session_status().lock();
        match state.end(&session) {
            None => Ok(session),
            Some(end) => Err(end.refusal(&self.namespace_id)),
        }
    }

    /// Returns the session's writer status, locked as
    /// [`Self::admitted_session`] returns it, when the session can still
    /// publish, or the refusal of the end that its writer status records.
    /// A session that was closed, or that the runtime's shutdown stopped,
    /// still publishes the work that it admitted.
    pub(super) fn live_session(
        &self,
    ) -> std::result::Result<LockedWriterSessionStatus<'_>, CoreError> {
        let session = self.lane.session_status().lock();
        match SessionEnd::of_writer(&session) {
            None => Ok(session),
            Some(end) => Err(end.refusal(&self.namespace_id)),
        }
    }

    pub(super) fn has_writer_epoch(&self) -> bool {
        matches!(
            *self.lane.session_status().lock(),
            WriterSessionStatus::Acquired { .. }
        )
    }

    /// Waits for the namespace's head gate exclusively, takes the session's
    /// engine, and keeps both until the caller drops the guard, whose drop
    /// stores the engine's position for reads (see
    /// [`Self::release_engine`]). Every task that locks the engine goes
    /// through this guard, except the synchronous `try_lock` of
    /// [`Self::follow_published`].
    ///
    /// The guard keeps the gate until its release has stored the position,
    /// so every turn (an open's claim, a commit unit, a load of the writer
    /// position, a settle, a retention advance and a deletion) has the gate
    /// before its first store request. A read loads the namespace's head
    /// only while it keeps the gate shared (see [`HeadPositions::head_gate`]),
    /// so no read's load is in flight when a position appears. While the
    /// slot has a position no read loads, so the gate is uncontended.
    ///
    /// A read can remove the slot's position when the position can't follow
    /// the session's newest published manifest (see
    /// [`ReadPositionSlot::current`]), and the engine keeps its own copy
    /// until a turn has the engine. So when the slot has no position once the
    /// call has the gate, the call drops the engine's position, and a
    /// position that enters an empty slot was always loaded inside the turn
    /// that stores it, after every read's load that came before.
    ///
    /// The gate comes before the engine in the session's order: the fold
    /// lock, the permits, the lane, the gate, the engine. The gate is the
    /// call's only wait. Every other task that locks the engine has the gate,
    /// and `follow_published` locks the engine only with the session's
    /// status locked, so with the status locked the engine is free, and the
    /// call takes it without waiting and builds the guard at once. So a call
    /// cancelled while it waits leaves the engine untouched, and every task
    /// that had the engine runs the release.
    ///
    /// A task that keeps the gate doesn't wait for a read permit, a
    /// publication permit, a fold permit or the lane. A read keeps the gate
    /// only for its look at the slot and its load, and nothing that runs
    /// under the engine reads a namespace through the read cache. Under the
    /// engine a turn waits for the store, short synchronous locks, and the
    /// waits that planning and a fold have in any case: the SSD cache's read
    /// permits, another task's segment-block load, and a content-write
    /// permit. An upload (`stage_owned_stream` and `upload_content_stream`,
    /// which the server's upload handler calls with the request body) keeps
    /// its content-write permit while the caller's body streams, and a read
    /// that waits for the gate keeps its read permit. So when every
    /// content-write permit is kept by an upload whose caller is itself
    /// waiting for a read that needs this gate or a read permit, the turn,
    /// the uploads and the reads wait for each other.
    pub(super) async fn lock_engine(&self) -> LockedEngine<'_> {
        let gate = self.head_gate.write().await;
        let status = self.lane.session_status().lock();
        let mut guard = self
            .engine
            .try_lock()
            .expect("every task that locks the engine has the gate or the session's status");
        drop(status);
        if self.read_position.is_empty() {
            guard.invalidate_projection();
        }
        LockedEngine {
            publisher: self,
            guard: Some(guard),
            _gate: gate,
        }
    }

    /// Waits for the session's publication lane, and keeps it until the
    /// caller drops the guard, whose drop finishes the turn (see
    /// [`Self::release_lane`]). Every task that keeps the lane goes through
    /// this guard.
    pub(super) async fn lock_lane(&self) -> KeptLane<'_> {
        KeptLane {
            publisher: self,
            guard: Some(self.lane.lock().await),
        }
    }

    /// Finishes a turn of the session's publication lane once the lane is
    /// released: records the session's end when the turn found a fence or a
    /// deleted namespace, or published the tombstone (see
    /// [`Self::record_session_end`]), and brings the session's
    /// positions and the namespace's cached head up to the session's newest
    /// published manifest.
    ///
    /// Every publication of the lane passes here. A publication of the lane
    /// runs without the engine, so a fence or a tombstone that it finds is
    /// recorded here. The engine's release records one that a unit of the
    /// commit queue found. The positions follow the newest
    /// published manifest at once when no task has the engine (see
    /// [`Self::follow_published`]), and the cached head stays when it's
    /// against that manifest or a later one and is dropped otherwise (see
    /// [`HeadAndWalTailCache::confirm_or_drop_head`](loonfs_core::cache::HeadAndWalTailCache::confirm_or_drop_head)).
    fn release_lane(&self) {
        self.record_session_end();
        self.follow_published();
        let published = match &*self.lane.session_status().lock() {
            WriterSessionStatus::Acquired { published, .. } => published.clone(),
            _ => return,
        };
        self.record_published_manifest(&published);
        self.context
            .runtime_core
            .head_and_wal_tail_cache()
            .confirm_or_drop_head(&self.namespace_id, &published);
    }

    /// Records the document bytes of `published`, the session's newest
    /// published manifest, in the `loonfs.publisher.manifest_document_bytes`
    /// metric, unless the session recorded that manifest or a later one
    /// already.
    ///
    /// The releases of the lane and of the engine call this, so every
    /// manifest that the session publishes is recorded once, at the first
    /// release after its publication: a fold, an install, an extension
    /// entry, a window change, a retention advance and a claim. A turn that
    /// publishes two manifests (a claim before the turn's own publication,
    /// or a deletion's fold before its tombstone) records the later one,
    /// which lists what the earlier one lists, and a tombstone ends the
    /// session's epoch, so it isn't recorded.
    fn record_published_manifest(&self, published: &Held<LoadedManifest>) {
        let manifest_no = published.manifest_no().0;
        if self
            .recorded_manifest_no
            .fetch_max(manifest_no, Ordering::Relaxed)
            < manifest_no
        {
            self.context
                .runtime_core
                .instruments()
                .publisher
                .manifest_document_bytes(published.manifest().envelope().document_bytes());
        }
    }

    /// Stores the engine's position for reads, and releases the engine. The
    /// first release after the engine found the session fenced or its
    /// namespace deleted records the session's end (see
    /// [`Self::record_session_end`]). A publication of the lane records what
    /// it finds when it releases the lane (see [`Self::release_lane`]).
    ///
    /// Reads have one source at a time. Every release that stores a position
    /// drops the namespace's cached head first, because the cached head can
    /// be older than the position, such as a head cached before the open's
    /// claim. While a position is visible nothing installs a cached head:
    /// reads don't load (see [`HeadPositions::head_gate`]), a healthy end of
    /// the session installs the position itself as it removes it (see
    /// [`ReadPositionSlot::end_as_cached_head`]), and a discard installs
    /// nothing (see [`ReadPositionSlot::discard`]). So when the position goes
    /// away, such as at a fence, a read that finds no position finds no head
    /// older than the position either.
    pub(super) fn release_engine(
        &self,
        mut engine: tokio::sync::MutexGuard<'_, NamespaceCommitEngine<SharedObjectStore>>,
    ) {
        self.record_session_end();
        // A panic can stop any holder of the engine, in any task, partway
        // through its work, after a put whose outcome the engine hasn't
        // recorded (a commit's WAL put or a deletion's tombstone put).
        if std::thread::panicking() {
            self.drop_view_after_panic(&mut engine);
            return;
        }
        let position = self.read_position.prepare(engine.writer_position());
        match position {
            Some(position) => {
                self.context
                    .runtime_core
                    .invalidate_namespace_read_cache(&self.namespace_id);
                self.read_position.store(position);
            }
            None => {
                // When the slot had a position, the engine found a change it
                // can't follow, such as another writer's claim, so the position
                // may be out of date, and the slot discards it. (A put of
                // either queue that ends while the session has no epoch drops
                // the cached head itself before its caller hears the outcome,
                // whether or not the slot had a position, see `SessionEpoch`
                // in core, and so does every commit batch that wrote a
                // sequence, see `publish_once`.)
                self.read_position.discard();
            }
        }
        // The engine is unlocked with the session's status locked, after
        // both positions follow the session's newest published manifest (see
        // `Self::follow_published`).
        let recorded = self.lane.session_status().lock();
        let replaced = engine.follow_published(&recorded);
        let followed = self.read_position.follow_stored(&recorded);
        let published = match &*recorded {
            WriterSessionStatus::Acquired { published, .. } => Some(published.clone()),
            _ => None,
        };
        drop(engine);
        drop(recorded);
        drop(replaced);
        self.read_position.finish_follow(followed);
        if let Some(published) = &published {
            self.record_published_manifest(published);
        }
    }

    /// Ends the session the first time this finds that its status ended it,
    /// whichever unit found out: cancels the session's stop, and so its
    /// compaction, and records a fence in the `loonfs.publisher.sessions_fenced`
    /// metric, or drops the namespace's cached reads for a deleted
    /// namespace.
    ///
    /// A fenced session, and one whose namespace is gone, publishes nothing
    /// more and refuses new work (see [`Self::live_session`]). Its drain ends
    /// once its admitted work and a running fold end, instead of waiting for
    /// a compaction whose result it can't publish, and every unit still
    /// queued returns the session's refusal at its start without a request
    /// to the store.
    fn record_session_end(&self) {
        let fenced = match self.live_session() {
            Ok(_) => return,
            Err(error) => matches!(error, CoreError::WriterFenced(_)),
        };
        if self.session_end_recorded.swap(true, Ordering::SeqCst) {
            return;
        }
        self.stop.cancel();
        if fenced {
            self.context
                .runtime_core
                .instruments()
                .publisher
                .session_fenced();
        } else {
            self.context
                .runtime_core
                .invalidate_namespace_read_cache(&self.namespace_id);
        }
    }

    /// Brings the engine's position and the position that reads start from
    /// up to the session's newest published manifest, which an item of the
    /// publication lane recorded, without waiting for the engine. When no
    /// task has the engine locked, both positions move onto the manifest at
    /// once, and otherwise the engine's release moves both.
    ///
    /// Either way neither position keeps the tail that the manifest folded,
    /// whatever the order of events. The record came before this call, and
    /// the attempt to lock the engine runs with the session's status
    /// locked, and so does the release's move of both positions and its
    /// unlock of the engine. So either the record comes before the release's
    /// move, which then follows the manifest, or the release comes before
    /// this attempt, which then finds the engine free, or locked by a later
    /// task, whose release comes after the record. A task has the engine
    /// only inside [`Self::lock_engine`]'s guard, which the call builds in
    /// the same poll that takes the engine, so every task that had the engine
    /// runs the release.
    ///
    /// The engine's `try_lock` here doesn't take the namespace's head gate,
    /// because a follow never puts a position into an empty slot: it moves
    /// a stored position onto the manifest, or removes it (see
    /// [`ReadPositionSlot::follow_stored`]).
    ///
    /// Only the two follows with their stores, and the unlock of the engine,
    /// run while the session's status is locked. Dropping the positions
    /// that the follows replaced, which can free a large WAL tail, and
    /// handing a removed read position's tail to the read cache run after the
    /// unlock.
    pub(super) fn follow_published(&self) {
        let recorded = self.lane.session_status().lock();
        let Ok(mut engine) = self.engine.try_lock() else {
            return;
        };
        let replaced = engine.follow_published(&recorded);
        let followed = self.read_position.follow_stored(&recorded);
        drop(engine);
        drop(recorded);
        drop(replaced);
        self.read_position.finish_follow(followed);
    }

    /// Drops the session's view of the namespace after a panic: the engine's
    /// position, the position that reads start from, and the namespace's
    /// cached head, even when the slot had no position.
    ///
    /// The work that panicked may have stopped after a put whose outcome the
    /// session hasn't recorded, so the put may have committed. After this,
    /// the session's next unit of work loads the namespace from the store,
    /// and the next read loads it by discovery. The engine's release calls
    /// this for a panic in any holder of the engine, and
    /// [`Self::contain_panic`] calls it for a panic in publisher work that
    /// puts without the engine locked, which is a fold or a compaction.
    fn drop_view_after_panic(&self, engine: &mut NamespaceCommitEngine<SharedObjectStore>) {
        engine.invalidate_projection();
        self.read_position.discard();
        self.context
            .runtime_core
            .invalidate_namespace_read_cache(&self.namespace_id);
    }

    /// Records a panic that the publisher or the core contained, in the log
    /// at error level, in the count of panicked tasks that a drain reports,
    /// and in the `loonfs.publisher.panics` metric. `unit` identifies the work that
    /// panicked, and `panic` is the panic's message.
    pub(super) fn record_panic(&self, unit: &'static str, panic: &str) {
        tracing::error!(
            namespace_id = %self.namespace_id,
            unit,
            panic,
            "publisher task panicked"
        );
        if let Some(shared) = self.shared.upgrade() {
            shared.panicked_units.fetch_add(1, Ordering::SeqCst);
        }
        self.context.runtime_core.instruments().publisher.panic();
    }

    /// Counts the candidates in this namespace's queue, and returns the
    /// change since the last count. Call it with the state locked after a
    /// change to the queue, and pass the change to
    /// [`Self::report_queued`] once the lock is released, because the
    /// report runs host code.
    #[must_use = "the queue depth metric misses a change that isn't reported"]
    pub(super) fn count_queued(&self, state: &mut NamespacePublisherState) -> i64 {
        let queued = queue::queued_candidates(state);
        let change = i64::try_from(queued).unwrap_or(i64::MAX)
            - i64::try_from(state.counted_candidates).unwrap_or(i64::MAX);
        state.counted_candidates = queued;
        change
    }

    /// Reports a change that [`Self::count_queued`] returned. A session
    /// whose table is gone reports nothing, because the table's drop took
    /// the table's whole share back.
    pub(super) fn report_queued(&self, change: i64) {
        if let Some(shared) = self.shared.upgrade() {
            shared.queued_candidates.add(change);
        }
    }

    pub(super) fn elapsed_ms_since(&self, started_at_ms: u64) -> u64 {
        elapsed_ms_from(
            started_at_ms,
            self.context.runtime_core.timer().monotonic_now_ms(),
        )
    }
}

/// Locks registry and publisher state, recovering a lock that a contained
/// panic poisoned.
///
/// The publisher contains panics by design: after a publication, fold,
/// or compaction panics, the worker, the table, the other sessions,
/// and the drain must keep working. Every critical section under these locks
/// only updates fields.
fn lock_state<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests;
