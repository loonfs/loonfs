//! The table of live writer sessions, and the cached heads that mutations
//! outside the sessions leave out of date.

use super::admission::{AdmissionPermit, PublicationAdmission};
use super::maintenance::AdmittedClose;
use super::{lock_state, NamespacePublisher, PublisherContext};
use crate::metrics::CountShare;
use crate::publish::CommitCandidate;
use crate::runtime_core::{HeadPositions, ReadPositionSlot, RuntimeCore};
use crate::trace::phase_event;
use crate::{CoreError, Error, Result, WriterFence, WriterState};
use futures::future::BoxFuture;
use loonfs_core::publish::RecordedCommit;
use loonfs_core::publish::{WriterPosition, WriterSessionStatus};
use loonfs_core::Phase;
use loonfs_types::Commit;
use loonfs_types::{CommitSeq, ManifestNo, NamespaceId};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::runtime::Handle;

/// Result of closing one namespace writer session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CloseNamespaceReport {
    /// What the close did to the session, or `None` when an earlier close
    /// had already closed the session outside the runtime's shutdown.
    pub closed: Option<ClosedSession>,
    /// Whether the closed session had been fenced.
    pub fenced: bool,
}

/// What one close did to the session that it closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClosedSession {
    /// The commit requests that were outstanding when the close was admitted,
    /// which the close waited for.
    pub drained_commits: usize,
    /// Whether the close left the namespace's WAL tail folded, which is when
    /// the close's fold published the commits above the manifest of the
    /// session's position, or when that tail had no commit. `false` when the
    /// fold failed, when the session had no position or lost its writer
    /// epoch to a put whose outcome is unknown, and when the session was
    /// fenced or found its namespace deleted.
    pub tail_folded: bool,
}

/// Where one namespace writer session is in its lifecycle.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NamespaceSessionStatus {
    /// The session has its writer epoch, and it admits work.
    Open,
    /// The session admits nothing more, and work that it admitted is
    /// running.
    Closing(SessionEnd),
    /// The session admits nothing more, and none of its work is running.
    Ended(SessionEnd),
}

impl NamespaceSessionStatus {
    /// Returns why the session admits no more work, or `None` while the
    /// session is open.
    pub fn end(&self) -> Option<&SessionEnd> {
        match self {
            Self::Open => None,
            Self::Closing(end) | Self::Ended(end) => Some(end),
        }
    }
}

/// Why a writer session admits no more work. Work that a caller sends
/// through the session after its end fails with the error of that end.
///
/// A fence, a deleted namespace and an unknown outcome come from the store,
/// and a session that has one of them reports it whether or not the session
/// was closed or the runtime is shutting down.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SessionEnd {
    /// Another writer acquired a later epoch. Calls fail with
    /// `writer_fenced`, which names that writer.
    Fenced(WriterFence),
    /// The session deleted its namespace or found it deleted. Calls fail
    /// with `namespace_deleted`.
    NamespaceGone,
    /// A put of the session had an unknown outcome, which ended the
    /// session's writer epoch. Calls fail with `writer_session_closed`.
    OutcomeUnknown,
    /// A caller closed the session. Calls fail with `writer_session_closed`.
    Closed,
    /// The runtime is shutting down. Calls fail with `shutting_down`, and a
    /// close of the session folds what is left of its tail.
    ShutDown,
}

impl SessionEnd {
    /// Returns the end that the session's writer status records, or `None`
    /// for a session that can still publish.
    pub(super) fn of_writer(session: &WriterSessionStatus) -> Option<Self> {
        match session {
            WriterSessionStatus::Fenced(fence) => Some(Self::Fenced(fence.clone())),
            WriterSessionStatus::NamespaceGone => Some(Self::NamespaceGone),
            WriterSessionStatus::EpochEnded => Some(Self::OutcomeUnknown),
            WriterSessionStatus::Unacquired | WriterSessionStatus::Acquired { .. } => None,
        }
    }

    /// Returns the error of a call that the session of `namespace_id`
    /// refuses because of this end.
    pub(super) fn refusal(self, namespace_id: &NamespaceId) -> CoreError {
        match self {
            Self::Fenced(fence) => CoreError::WriterFenced(fence),
            Self::NamespaceGone => CoreError::NamespaceDeleted {
                namespace_id: namespace_id.clone(),
            },
            Self::OutcomeUnknown | Self::Closed => CoreError::WriterSessionClosed {
                namespace_id: namespace_id.clone(),
            },
            Self::ShutDown => CoreError::ShuttingDown,
        }
    }
}

/// The live writer sessions of one writer, and the publication admission
/// they share.
///
/// Clones share the same sessions and worker tasks. The table keeps a
/// session while a writable [`Namespace`](crate::Namespace) refers to it or
/// while work it admitted is still running. A fenced session stays under
/// the same rule until a caller's open starts a new session over it.
/// Nothing here sets how many sessions exist or how long they live.
#[derive(Clone)]
pub(crate) struct PublisherRegistry {
    pub(super) shared: Arc<RegistryShared>,
}

/// The head gates of a runtime's namespaces, kept weakly, so a gate that
/// nothing keeps is dropped.
///
/// A lookup that finds a live gate is one hash probe. A lookup that creates
/// a gate removes the entries of dropped gates only once the table has twice
/// the entries it had after the last removal, so creating N gates costs
/// O(N) in all, and the table has at most twice the live gates that it had
/// at the last removal, or two entries.
#[derive(Default)]
struct HeadGates {
    gates: HashMap<NamespaceId, Weak<tokio::sync::RwLock<()>>>,
    /// The number of entries after the last removal of dropped gates.
    pruned_len: usize,
}

impl HeadGates {
    fn get_or_create(&mut self, namespace_id: &NamespaceId) -> Arc<tokio::sync::RwLock<()>> {
        if let Some(gate) = self.gates.get(namespace_id).and_then(Weak::upgrade) {
            return gate;
        }
        if self.gates.len() >= 2 * self.pruned_len.max(1) {
            self.gates.retain(|_, gate| gate.strong_count() > 0);
            self.pruned_len = self.gates.len();
        }
        let gate = Arc::default();
        self.gates
            .insert(namespace_id.clone(), Arc::downgrade(&gate));
        gate
    }
}

/// State shared by all publishers in this registry: their context, the
/// session table, the table's shares of the publisher's counts, and the
/// count of contained panics.
pub(super) struct RegistryShared {
    pub(super) context: Arc<PublisherContext>,
    state: Mutex<RegistryState>,
    /// The head gate of each namespace that a read or a session of this
    /// runtime keeps (see [`HeadPositions::head_gate`]).
    head_gates: Mutex<HeadGates>,
    /// The sessions in this table, as its share of the open sessions of
    /// every runtime on the recorder. The share is here and not with the
    /// runtime's instruments, which a read-only view of the runtime keeps
    /// after the table is gone.
    pub(super) sessions_open: CountShare,
    /// The candidates queued at this table's sessions and not yet taken, as
    /// its share of those of every runtime on the recorder. Changes from
    /// different threads reach the counter in any order, so a reading can be
    /// briefly without a change that is on its way.
    pub(super) queued_candidates: CountShare,
    /// Publication and deletion units whose panic a task survived. Tasks
    /// contain panics to keep the registry usable, so this (not a task
    /// join error) is what a drain reports.
    pub(super) panicked_units: AtomicUsize,
    /// A narrowed per-segment row budget for the sessions' compaction units,
    /// for the tests that need many compacted segments (see
    /// [`PublisherRegistry::narrow_segment_row_budget`]).
    #[cfg(test)]
    segment_row_budget: Mutex<Option<std::num::NonZeroUsize>>,
}

pub(super) struct RegistryState {
    pub(super) closed: bool,
    pub(super) sessions: HashMap<NamespaceId, LiveSession>,
}

/// One entry in the table of live sessions.
pub(super) struct LiveSession {
    pub(super) publisher: NamespacePublisher,
    /// Weak: the handles own the session, so the table must not keep it
    /// alive.
    pub(super) session: Weak<NamespaceSession>,
}

impl LiveSession {
    /// Whether a handle refers to the session.
    pub(super) fn is_held(&self) -> bool {
        self.session.strong_count() > 0
    }
}

/// What an open finds for its namespace in the table.
enum Entry {
    /// The namespace's session, which the open claims or joins.
    Session(Arc<NamespaceSession>),
    /// A session that admits no more work and whose work is running. The
    /// open waits for that work and looks at the table again.
    Closing(NamespacePublisher),
}

/// One namespace's writer session, shared by every clone of its writable
/// [`Namespace`](crate::Namespace).
///
/// Dropping the last one ends the session. Work it already admitted still
/// publishes, and the table removes the session's entry once that work finishes.
pub(crate) struct NamespaceSession {
    pub(super) publisher: NamespacePublisher,
}

/// A merge's reservation of the merge allowance, which the merge keeps from
/// before its plan until its commit settles, so the allowance covers the
/// merge's planning and its publication. The reservation grows while the
/// merge plans and doesn't shrink.
pub(crate) struct MergeReservation {
    pub(super) permit: Arc<AdmissionPermit>,
}

impl MergeReservation {
    /// Returns the merge allowance with this reservation, which the merge
    /// planner checks and grows.
    pub(crate) fn allowance(&self) -> loonfs_core::MergeAllowance {
        self.permit.merge_allowance()
    }
}

impl Drop for NamespaceSession {
    fn drop(&mut self) {
        self.publisher.forget_if_ended();
    }
}

impl NamespaceSession {
    pub(crate) fn namespace_id(&self) -> &NamespaceId {
        &self.publisher.namespace_id
    }

    /// Submits one already-classified candidate. Admitted work continues if
    /// the caller is cancelled.
    pub(crate) async fn submit_candidate(&self, candidate: CommitCandidate) -> Result<Commit> {
        self.publisher.submit_candidate(candidate).await
    }

    /// Reserves a merge's share of the merge allowance, before the merge is
    /// planned. When the reservations of other merges, into
    /// any namespace that shares the execution budget, leave no room, the
    /// merge gets `server_busy`.
    pub(crate) fn reserve_merge(&self) -> Result<MergeReservation> {
        Ok(self.publisher.reserve_merge()?)
    }

    /// Submits a merge under `reservation`, and returns the commit with the
    /// conflict report of its stored merge record. Admitted work continues if
    /// the caller is cancelled.
    pub(crate) async fn submit_merge(
        &self,
        candidate: CommitCandidate,
        reservation: &MergeReservation,
    ) -> Result<RecordedCommit> {
        self.publisher.submit_merge(candidate, reservation).await
    }

    pub(crate) fn status(&self) -> NamespaceSessionStatus {
        self.publisher.status()
    }

    pub(crate) fn last_published_seq(&self) -> Option<CommitSeq> {
        self.publisher.lock_state().last_published_seq
    }

    pub(crate) async fn wait_for_fold(&self) -> Result<()> {
        self.publisher.wait_for_fold().await
    }

    /// Refuses new work from every handle that shares this session, cancels
    /// its compaction, waits for the admitted commits, folds what is left of
    /// the tail, waits for the rest of the session's work, and removes the
    /// session's entry.
    ///
    /// The close's fold is admitted as the session's maintenance under the
    /// lock that refuses new work (see [`Self::admit_close`]), so the
    /// session's entry and position last until the fold ends. The fold waits
    /// for a running fold of the session at the fold lock, and it folds only
    /// a tail of the session's position that has a commit (see
    /// [`AdmittedMaintenance::fold_after_close`](super::AdmittedMaintenance::fold_after_close)),
    /// so the close of a session without a position, of a fenced session, of
    /// a deleted namespace, and of a session whose tail has no commit sends
    /// no store request (see
    /// [`FoldWhen::PositionHasCommit`](super::FoldWhen::PositionHasCommit)). A close of a session that an earlier close
    /// closed waits for that close's fold and folds nothing. During the
    /// runtime's shutdown, every close folds what an earlier close left (see
    /// [`Self::admit_close`]).
    ///
    /// The worker, the fold task, the compaction task and the end of the
    /// close's fold remove the session's entry too, so a cancelled close
    /// still leaves the table clean.
    pub(crate) async fn close(&self) -> CloseNamespaceReport {
        let publisher = &self.publisher;
        let admitted = self.admit_close();
        publisher.stop.cancel();
        let closed = match admitted {
            Some(AdmittedClose {
                drained_commits,
                fold,
            }) => {
                publisher.wait_for_worker().await;
                Some(ClosedSession {
                    drained_commits,
                    tail_folded: fold.fold_after_close().await,
                })
            }
            None => None,
        };
        publisher.end_session_work().await;
        CloseNamespaceReport {
            closed,
            fenced: matches!(publisher.status().end(), Some(SessionEnd::Fenced(_))),
        }
    }
}

impl NamespacePublisher {
    /// Waits for the work of a session that admits no more work (its
    /// admitted work, the running fold, and the cancelled compaction), and
    /// removes the session's entry once that work has ended.
    async fn end_session_work(&self) {
        self.forget_if_ended();
        self.wait_for_worker().await;
        self.wait_for_maintenance().await;
        if let Err(error) = self.wait_for_fold().await {
            phase_event!(
                self.context.runtime_core,
                Phase::WalFold,
                self.namespace_id,
                tracing::Level::WARN,
                error = %error.public_message(),
                "wal fold failed while the namespace session ended"
            );
        }
        if let Err(error) = self.wait_for_compaction().await {
            phase_event!(
                self.context.runtime_core,
                Phase::MetadataCompaction,
                self.namespace_id,
                tracing::Level::WARN,
                error = %error.public_message(),
                "metadata compaction failed while the namespace session ended"
            );
        }
        self.forget_if_ended();
    }
}

impl RegistryShared {
    pub(super) fn lock_state(&self) -> std::sync::MutexGuard<'_, RegistryState> {
        lock_state(&self.state)
    }

    /// Returns the narrowed row budget of the sessions' compaction units, if
    /// a test set one.
    #[cfg(test)]
    pub(super) fn segment_row_budget(&self) -> Option<std::num::NonZeroUsize> {
        *lock_state(&self.segment_row_budget)
    }

    fn live_publisher(&self, namespace_id: &NamespaceId) -> Option<NamespacePublisher> {
        self.lock_state()
            .sessions
            .get(namespace_id)
            .map(|live| live.publisher.clone())
    }
}

impl HeadPositions for RegistryShared {
    fn read_position_slot(&self, namespace_id: &NamespaceId) -> Option<Arc<ReadPositionSlot>> {
        self.lock_state()
            .sessions
            .get(namespace_id)
            .map(|live| Arc::clone(&live.publisher.read_position))
    }

    fn head_gate(&self, namespace_id: &NamespaceId) -> Arc<tokio::sync::RwLock<()>> {
        lock_state(&self.head_gates).get_or_create(namespace_id)
    }

    fn settle_replaced_position<'a>(
        &'a self,
        namespace_id: &'a NamespaceId,
        replaced: ManifestNo,
    ) -> BoxFuture<'a, std::result::Result<(), CoreError>> {
        Box::pin(async move {
            match self.live_publisher(namespace_id) {
                Some(publisher) => publisher.settle_replaced_position(replaced).await,
                None => Ok(()),
            }
        })
    }
}

impl PublisherRegistry {
    /// Creates the registry a writer owns. Batches publish through each
    /// publisher's own commit engine and writer session.
    pub(crate) fn new(
        runtime_core: RuntimeCore,
        writer: &Arc<WriterState>,
        runtime: Handle,
    ) -> Self {
        let admission = Arc::new(PublicationAdmission::new(
            runtime_core.config().publication.clone(),
            runtime_core.execution_budget().clone(),
        ));
        let instruments = &runtime_core.instruments().publisher;
        let sessions_open = instruments.sessions_open_share();
        let queued_candidates = instruments.queued_candidates_share();
        Self {
            shared: Arc::new(RegistryShared {
                sessions_open,
                queued_candidates,
                context: Arc::new(PublisherContext {
                    runtime_core,
                    writer: Arc::downgrade(writer),
                    writer_id: writer.writer_id.clone(),
                    runtime,
                    admission,
                }),
                state: Mutex::new(RegistryState {
                    closed: false,
                    sessions: HashMap::new(),
                }),
                head_gates: Mutex::default(),
                panicked_units: AtomicUsize::new(0),
                #[cfg(test)]
                segment_row_budget: Mutex::new(None),
            }),
        }
    }

    /// Returns the session for `namespace_id`, starting one when the table
    /// has none.
    ///
    /// A session whose last handle dropped stays in the table until its
    /// admitted work finishes, and an open before then continues it: a
    /// second session would acquire a new epoch and fence that work. A
    /// session that admits no more work can't continue, so an open waits
    /// for that session's work to end and then starts a new session, even
    /// while old handles still exist. Such a session's compaction is
    /// cancelled (see [`NamespacePublisher::release_engine`]), and it admits
    /// and starts nothing more, so the wait ends once the commits and the
    /// maintenance that it admitted and a running fold end.
    pub(crate) async fn open_session(
        &self,
        namespace_id: &NamespaceId,
    ) -> crate::Result<Arc<NamespaceSession>> {
        self.open(namespace_id, true).await
    }

    /// Opens the namespace's session for a fold that the runtime starts for
    /// another namespace than the caller's: a fork's fold of its source, and
    /// a merge's fold of its fork. The runtime doesn't take a namespace back
    /// by itself. While its session of the namespace admits no more work
    /// and that session's work runs, the open fails with the error of the
    /// session's end (see [`SessionEnd`]) and doesn't wait, because another
    /// writer can claim the namespace during the wait. While its session of
    /// the namespace is fenced and a caller still has a handle to it, the
    /// open fails with the session's `writer_fenced`. Only a caller's own
    /// open waits for a session's work or starts a new session over a
    /// fenced one.
    pub(crate) async fn open_session_for_fold(
        &self,
        namespace_id: &NamespaceId,
    ) -> crate::Result<Arc<NamespaceSession>> {
        self.open(namespace_id, false).await
    }

    /// Returns the namespace's session with its claim made, starting one
    /// when the table has none (see [`Self::session_entry`]).
    ///
    /// A caller's open first waits for the work of a session that admits no
    /// more work, and looks at the table again. A new session claims the
    /// namespace before the open returns its handle, and an open of a
    /// session whose claim is under way waits for that claim. A claim that
    /// fails returns its error, and the session, which has no epoch and no
    /// work, leaves the table when the open drops its handle.
    async fn open(
        &self,
        namespace_id: &NamespaceId,
        by_caller: bool,
    ) -> crate::Result<Arc<NamespaceSession>> {
        let session = loop {
            match self.session_entry(namespace_id, by_caller)? {
                Entry::Session(session) => break session,
                Entry::Closing(publisher) => publisher.end_session_work().await,
            }
        };
        session.publisher.claim().await?;
        Ok(session)
    }

    /// Returns what an open finds for the namespace in the table, starting a
    /// session when the table has none. `by_caller` is whether a caller
    /// asked for the session. Only such an open waits for the work of a
    /// session that admits no more work, and starts a new session over a
    /// fenced one that a caller still has a handle to.
    fn session_entry(
        &self,
        namespace_id: &NamespaceId,
        by_caller: bool,
    ) -> std::result::Result<Entry, CoreError> {
        let mut state = self.shared.lock_state();
        if state.closed {
            return Err(CoreError::ShuttingDown);
        }
        // An open that replaces an ended session leaves the count as it is.
        let mut replaces = false;
        if let Some(live) = state.sessions.get_mut(namespace_id) {
            match live.publisher.status() {
                NamespaceSessionStatus::Open => {
                    if let Some(session) = live.session.upgrade() {
                        return Ok(Entry::Session(session));
                    }
                    let session = Arc::new(NamespaceSession {
                        publisher: live.publisher.clone(),
                    });
                    live.session = Arc::downgrade(&session);
                    return Ok(Entry::Session(session));
                }
                NamespaceSessionStatus::Closing(end) if !by_caller => {
                    return Err(end.refusal(namespace_id));
                }
                NamespaceSessionStatus::Ended(end @ SessionEnd::Fenced(_))
                    if !by_caller && live.is_held() =>
                {
                    return Err(end.refusal(namespace_id));
                }
                NamespaceSessionStatus::Closing(_) => {
                    return Ok(Entry::Closing(live.publisher.clone()));
                }
                NamespaceSessionStatus::Ended(_) => {
                    live.publisher.read_position.end_as_cached_head();
                    state.sessions.remove(namespace_id);
                    replaces = true;
                }
            }
        }
        let publisher = NamespacePublisher::new(namespace_id.clone(), &self.shared);
        let session = Arc::new(NamespaceSession {
            publisher: publisher.clone(),
        });
        state.sessions.insert(
            namespace_id.clone(),
            LiveSession {
                publisher,
                session: Arc::downgrade(&session),
            },
        );
        drop(state);
        if !replaces {
            self.shared.sessions_open.add(1);
        }
        Ok(Entry::Session(session))
    }

    /// Drops the position of the namespace's writer session and the
    /// namespace's cached head, so the session's next unit and the runtime's
    /// next read load the namespace from the store, for a test of what a
    /// session does without a position. Only the session's own queues drop
    /// its position in a runtime.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) async fn drop_session_view(&self, namespace_id: &NamespaceId) {
        if let Some(publisher) = self.live_publisher(namespace_id) {
            publisher.lock_engine().await.invalidate_projection();
        }
        self.shared
            .context
            .runtime_core
            .invalidate_namespace_read_cache(namespace_id);
    }

    pub(super) fn live_publisher(&self, namespace_id: &NamespaceId) -> Option<NamespacePublisher> {
        self.shared.live_publisher(namespace_id)
    }

    /// Narrows the rows one segment that the sessions' compaction units
    /// write may contain, so a namespace a test can build in seconds
    /// compacts into many segments.
    ///
    /// Test-only: folds keep the shipped segment shape, and planning and
    /// publishing are the shipped path either way.
    #[cfg(test)]
    pub(crate) fn narrow_segment_row_budget(&self, max_rows_per_segment: std::num::NonZeroUsize) {
        *lock_state(&self.shared.segment_row_budget) = Some(max_rows_per_segment);
    }

    /// Returns the writer sessions that this runtime's reads start from.
    pub(crate) fn head_positions(&self) -> Weak<dyn HeadPositions> {
        Arc::downgrade(&self.shared) as Weak<dyn HeadPositions>
    }

    #[cfg(test)]
    pub(crate) async fn wal_tail_inline_bytes(&self, namespace_id: &NamespaceId) -> Option<usize> {
        let publisher = self.live_publisher(namespace_id)?;
        let slot = publisher.lock_engine().await;
        slot.wal_tail_inline_bytes()
    }

    #[cfg(test)]
    pub(crate) async fn wal_tail_bytes(&self, namespace_id: &NamespaceId) -> Option<usize> {
        let publisher = self.live_publisher(namespace_id)?;
        let slot = publisher.lock_engine().await;
        slot.wal_tail_bytes()
    }

    /// Returns the namespace's writer position (see
    /// [`NamespacePublisher::current_position`]), or `None` when this runtime
    /// has no position for the namespace.
    pub(crate) fn current_position(&self, namespace_id: &NamespaceId) -> Option<WriterPosition> {
        self.live_publisher(namespace_id)?.current_position()
    }

    /// Whether [`Self::close_admission`] has run: later submissions fail
    /// with `shutting_down`. Readiness probes report this state.
    pub(crate) fn is_admission_closed(&self) -> bool {
        self.shared.lock_state().closed
    }

    /// Stops accepting new submissions while allowing admitted work to finish.
    ///
    /// Later submissions fail with `shutting_down`, and each session stays
    /// in the table, with its admitted commits, until
    /// [`Self::close_sessions`] closes it. Calling this more than once has no
    /// additional effect.
    pub(crate) fn close_admission(&self) {
        let publishers: Vec<NamespacePublisher> = {
            let mut state = self.shared.lock_state();
            state.closed = true;
            state
                .sessions
                .values()
                .map(|live| live.publisher.clone())
                .collect()
        };
        for publisher in publishers {
            publisher.close_admission();
        }
    }

    /// Closes every session in the table at once, each with its fold (see
    /// [`NamespaceSession::close`]), once [`Self::close_admission`] has run.
    ///
    /// A session whose handles were all dropped stays in the table while
    /// its admitted work runs, so the call closes it through a session of
    /// its own. The folds wait for the fold permits of the runtime's
    /// execution budget, so the budget bounds how many fold at once. A close
    /// that the caller drops leaves the session's tail unfolded.
    pub(crate) async fn close_sessions(&self) {
        let sessions: Vec<NamespaceSession> = self
            .shared
            .lock_state()
            .sessions
            .values()
            .map(|live| NamespaceSession {
                publisher: live.publisher.clone(),
            })
            .collect();
        futures::future::join_all(sessions.iter().map(NamespaceSession::close)).await;
    }

    /// Waits for all current publisher workers, folds, and compactions to
    /// finish.
    ///
    /// Folds are waited for before compactions, because a fold starts its
    /// session's compaction.
    ///
    /// Returns an error if any publication, deletion, fold, or compaction
    /// panicked and its task contained the panic.
    pub(crate) async fn drain(&self) -> Result<()> {
        let publishers: Vec<NamespacePublisher> = self
            .shared
            .lock_state()
            .sessions
            .values()
            .map(|live| live.publisher.clone())
            .collect();
        for publisher in &publishers {
            publisher.wait_for_worker().await;
            publisher.wait_for_maintenance().await;
        }
        let mut task_error = None;
        for publisher in &publishers {
            if let Err(error) = publisher.wait_for_fold().await {
                task_error.get_or_insert(error);
            }
        }
        for publisher in &publishers {
            if let Err(error) = publisher.wait_for_compaction().await {
                task_error.get_or_insert(error);
            }
        }
        let panicked = self.shared.panicked_units.load(Ordering::SeqCst);
        if panicked > 0 {
            return Err(Error::RuntimeTask(format!(
                "{panicked} publisher task(s) panicked"
            )));
        }
        if let Some(error) = task_error {
            return Err(error);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that the gate table doesn't grow without bound when gates are
    /// created and dropped, and keeps the live ones.
    #[test]
    fn the_gate_table_stays_bounded_as_gates_come_and_go() {
        let mut table = HeadGates::default();
        let namespace = |index: usize| NamespaceId::parse(&format!("ns-{index}")).expect("id");
        let live: Vec<_> = (0..10)
            .map(|index| table.get_or_create(&namespace(index)))
            .collect();
        for index in 10..10_000 {
            drop(table.get_or_create(&namespace(index)));
            assert!(
                table.gates.len() <= 2 * live.len() + 1,
                "{}",
                table.gates.len()
            );
        }
        for (index, gate) in live.iter().enumerate() {
            assert!(Arc::ptr_eq(gate, &table.get_or_create(&namespace(index))));
        }
    }
}
