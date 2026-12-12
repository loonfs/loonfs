//! The one fold path of each namespace in a writable runtime, the snapshot
//! that a fold serves, and the locks that keep a namespace's folds apart and
//! its compaction units apart.

use super::position::PositionLocks;
use super::worker::elapsed_ms_from;
use super::{KeptLane, LockedEngine, NamespacePublisher};
use crate::runtime_core::RuntimeCore;
use crate::trace::phase_span;
use crate::{CoreError, Error, FoldDue, FoldWalOutcome, Result};
use loonfs_core::control::{
    Held, LoadedManifest, NamespaceReadAnchor, NamespaceStorageDiagnostics,
};
use loonfs_core::limits::{fold_at_inline_bytes, FOLD_AT_WAL_BYTES, MAX_CONTENTION_ATTEMPTS};
use loonfs_core::publish::{LaneGuard, LaneTurn, WalTailReport, WriterPosition};
use loonfs_core::time::OperationClock;
use loonfs_core::{BudgetPermit, FoldWriteOutcome, FoldedWalTail, Phase};
use std::future::Future;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::Mutex as AsyncMutex;
use tracing::Instrument;

/// The fold lock, the fold rounds, and the compaction lock of one writer
/// session.
///
/// A fold takes the fold lock before LoonFS checks whether the fold is due,
/// and keeps it until it has moved the session's position, so two folds
/// never fold the same tail. The fold lock comes before the session's publication
/// lane, which a fold takes for its publication, and an operation that keeps
/// the lane never waits for the fold lock. The fold rounds record which fold
/// served a request: a fold that took its input after the request arrived
/// covers every commit acknowledged before the request, so the requests
/// that wait for one fold share the next one. A compaction unit takes the
/// compaction lock before it plans, so two units never plan from the same
/// manifest. The fold lock and the compaction lock are `tokio` locks,
/// because a fold and a unit keep them across store requests.
#[derive(Default)]
pub(crate) struct NamespaceTurns {
    pub(super) fold: AsyncMutex<()>,
    rounds: Mutex<FoldRounds>,
    pub(crate) compaction: AsyncMutex<()>,
}

#[derive(Default)]
struct FoldRounds {
    started: u64,
    last: Option<(u64, FoldedWalTail)>,
}

impl NamespaceTurns {
    fn started(&self) -> u64 {
        self.lock_rounds().started
    }

    fn folded_after(&self, arrival: u64) -> Option<FoldedWalTail> {
        self.lock_rounds()
            .last
            .as_ref()
            .filter(|(round, _)| *round > arrival)
            .map(|(_, folded)| folded.clone())
    }

    fn start_round(&self) -> u64 {
        let mut rounds = self.lock_rounds();
        rounds.started += 1;
        rounds.started
    }

    fn record(&self, round: u64, folded: &FoldedWalTail) {
        self.lock_rounds().last = Some((round, folded.clone()));
    }

    fn lock_rounds(&self) -> MutexGuard<'_, FoldRounds> {
        self.rounds
            .lock()
            .expect("the fold rounds lock should not be poisoned")
    }
}

/// Which WAL tails [`NamespacePublisher::fold`] folds.
#[derive(Debug, Clone, Copy)]
pub(crate) enum FoldWhen {
    /// Any tail. A tail that's already folded is reported as
    /// [`FoldWalOutcome::AlreadyCurrent`]. A fold of the namespace in this
    /// runtime that took its input after the call arrived serves the call,
    /// which then returns that fold's result and folds nothing.
    Always,
    /// A tail of at least `max_wal_tail_objects` WAL objects, a tail of at
    /// least `FOLD_AT_WAL_BYTES` unfolded WAL bytes, a tail of at least
    /// `fold_at_inline_bytes` of the inline tail limit in inline content
    /// bytes, or a tail whose oldest commit has reached the runtime's fold
    /// age.
    Due { max_wal_tail_objects: u64 },
    /// A tail of the session's position that has a commit, which a closing
    /// session folds. A tail of only fences counts as empty. The fold starts
    /// only from the position that the session keeps and publishes only in a
    /// turn of the lane under the session's writer epoch, and when either is
    /// missing (the session dropped its position, or a put whose outcome is
    /// unknown ended the session) it returns the session's
    /// refusal of new work without a store request, so this fold never loads
    /// a position.
    PositionHasCommit,
}

/// Whether the session's stop ends the waits of a
/// [`NamespacePublisher::fold`] for the fold lock and a fold permit.
#[derive(Debug, Clone, Copy)]
pub(crate) enum WhenStopped {
    /// The stop ends the waits with the session's refusal (see
    /// [`NamespacePublisher::unless_stopped`]), as it does for a host's fold.
    Refuse,
    /// The waits continue after the stop. The session's own fold uses this,
    /// because commits that a close drains can be waiting at the write stop
    /// for that fold.
    Continue,
}

/// The size of a WAL tail and the time of its oldest commit, which decide
/// whether a fold of the tail is due (see [`fold_due`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct WalTailState {
    /// Unfolded WAL objects, including fences.
    objects: u64,
    /// Stored bytes of the unfolded WAL objects with commits.
    wal_bytes: usize,
    /// Inline content bytes of the unfolded WAL objects.
    inline_bytes: usize,
    /// The earliest `committed_at_ms` of the tail's commits, or `None` for a
    /// tail without a commit.
    oldest_commit_at_ms: Option<u64>,
}

impl WalTailState {
    /// Returns whether the tail has a commit. A tail of only fences has
    /// none, so the manifest below it covers the namespace's head.
    pub(crate) fn has_commit(&self) -> bool {
        self.oldest_commit_at_ms.is_some()
    }
}

impl From<&WriterPosition> for WalTailState {
    fn from(position: &WriterPosition) -> Self {
        Self {
            objects: position.wal_tail_objects(),
            wal_bytes: position.wal_tail_bytes(),
            inline_bytes: position.wal_tail_inline_bytes(),
            oldest_commit_at_ms: position.wal_tail_oldest_commit_at_ms(),
        }
    }
}

impl From<&WalTailReport> for WalTailState {
    fn from(report: &WalTailReport) -> Self {
        Self {
            objects: report.objects,
            wal_bytes: report.wal_bytes,
            inline_bytes: report.inline_bytes,
            oldest_commit_at_ms: report.oldest_commit_at_ms,
        }
    }
}

impl From<&NamespaceReadAnchor> for WalTailState {
    fn from(anchor: &NamespaceReadAnchor) -> Self {
        let status = NamespaceStorageDiagnostics::from(anchor);
        Self {
            objects: status.wal_tail_objects,
            wal_bytes: anchor.wal_tail_bytes(),
            inline_bytes: anchor.wal_tail_inline_bytes(),
            oldest_commit_at_ms: status.wal_tail_oldest_commit_at_ms,
        }
    }
}

/// Returns when a fold of `tail` is due at `now_ms`, on the runtime's wall
/// clock: once the tail reaches `max_wal_tail_objects` WAL objects,
/// `FOLD_AT_WAL_BYTES`, or the inline fold trigger of the runtime's inline
/// tail limit (see `fold_at_inline_bytes`), once its oldest commit is the
/// runtime's fold age old.
///
/// The writer session's check after each publication and every maintenance
/// check use this one rule, with their own object threshold.
pub(crate) fn fold_due(
    core: &RuntimeCore,
    max_wal_tail_objects: u64,
    tail: &WalTailState,
    now_ms: u64,
) -> FoldDue {
    let due_now = tail.objects >= max_wal_tail_objects
        || tail.wal_bytes >= FOLD_AT_WAL_BYTES
        || tail.inline_bytes
            >= fold_at_inline_bytes(core.config().inline_content.inline_content_tail_limit_bytes);
    let due_at_ms = tail
        .oldest_commit_at_ms
        .map(|committed_at_ms| committed_at_ms.saturating_add(core.config().fold_age_ms.get()));
    match due_at_ms {
        _ if due_now => FoldDue::Now,
        Some(due_at_ms) if now_ms >= due_at_ms => FoldDue::Now,
        Some(due_at_ms) => FoldDue::At { due_at_ms },
        None => FoldDue::OnWalGrowth,
    }
}

/// What one [`NamespacePublisher::fold`] call did.
pub(crate) enum NamespaceFold {
    /// No fold was due.
    NotDue {
        /// When the tail's oldest commit reaches the fold age, so that a fold
        /// becomes due without another commit, as a Unix time in
        /// milliseconds on the runtime's wall clock. `None` for a tail
        /// without a commit, such as a tail of fences alone.
        fold_due_at_ms: Option<u64>,
    },
    /// The call folded the tail, or found it folded.
    Folded(Box<FoldedWalTail>),
}

impl NamespaceFold {
    /// Returns the fold, or `None` when no fold was due.
    pub(crate) fn folded(self) -> Option<FoldedWalTail> {
        match self {
            Self::NotDue { .. } => None,
            Self::Folded(folded) => Some(*folded),
        }
    }
}

impl NamespacePublisher {
    /// Folds the WAL tail of this session's namespace when `when` finds a
    /// fold due.
    ///
    /// Every fold of a namespace in this runtime runs here, as a fold of the
    /// namespace's writer session, with the session's fold lock, so a fold
    /// waits for a fold in progress instead of folding the same tail, except
    /// the folds of a deletion and a retention advance, which keep a fold
    /// turn and fold under it (see [`Self::fold_turn`] and
    /// [`Self::fold_under_turn`]). Under
    /// [`FoldWhen::Always`], a fold that took its input after the call
    /// arrived serves the call. A fenced session returns `writer_fenced`
    /// before it checks anything.
    ///
    /// The check of whether a fold is due reads the session's position (see
    /// [`Self::writer_position`]), which a session that keeps none loads
    /// first, with a read permit that it releases before the fold waits for
    /// its fold permit. The check takes no fold lock and no fold permit
    /// when nothing is due, and the check runs again under the fold lock,
    /// because a fold that had the lock may have folded the tail. A fold
    /// that is due is an item of the session's
    /// publication lane, which starts from the session's position (see
    /// [`Self::run_from_position`] and [`Self::lane_turn`]). Under
    /// [`FoldWhen::PositionHasCommit`], a session without a position
    /// returns its refusal of new work instead of loading
    /// it (see [`Self::fold_under_turn`]).
    ///
    /// The fold waits for a fold permit, and a fold that publishes records
    /// its manifest in the lane as the session's newest published manifest
    /// and then wakes the commits that wait at the write stop. A fold that
    /// finds the tail folded records nothing. Under [`WhenStopped::Refuse`],
    /// the session's stop ends the waits for the fold lock and the fold
    /// permit.
    pub(super) async fn fold(
        &self,
        when: FoldWhen,
        when_stopped: WhenStopped,
    ) -> Result<NamespaceFold> {
        drop(self.live_session()?);
        let turns = &self.turns;
        let arrival = turns.started();
        if let Some(not_due) = self.fold_not_due(when).await? {
            return Ok(not_due);
        }
        let _turn = self
            .wait_unless_refused(
                when_stopped,
                turns.fold.lock().instrument(phase_span!(
                    self.context.runtime_core,
                    Phase::WaitForFoldLock,
                    self.namespace_id
                )),
            )
            .await?;
        if let FoldWhen::Always = when {
            if let Some(folded) = turns.folded_after(arrival) {
                return Ok(NamespaceFold::Folded(Box::new(folded)));
            }
        }
        if let Some(not_due) = self.fold_not_due(when).await? {
            return Ok(not_due);
        }
        let _permit = self
            .wait_unless_refused(when_stopped, self.fold_permit())
            .await?;
        self.fold_under_turn(when, PositionLocks::Taken)
            .await
            .map(|folded| NamespaceFold::Folded(Box::new(folded)))
    }

    /// Waits for `wait`, a lock or a permit that a host's maintenance waits
    /// for, or returns the session's refusal of new work (see
    /// [`Self::stopped_refusal`]) once the session's stop is set, so that a
    /// host's work that hasn't started doesn't keep the session's close or
    /// the runtime's drain waiting.
    pub(super) async fn unless_stopped<T>(&self, wait: impl Future<Output = T>) -> Result<T> {
        tokio::select! {
            biased;
            () = self.stop.cancelled() => Err(self.stopped_refusal()),
            value = wait => Ok(value),
        }
    }

    /// Waits for `wait` as [`Self::unless_stopped`] does under
    /// [`WhenStopped::Refuse`], and waits for `wait` to finish under
    /// [`WhenStopped::Continue`].
    async fn wait_unless_refused<T>(
        &self,
        when_stopped: WhenStopped,
        wait: impl Future<Output = T>,
    ) -> Result<T> {
        match when_stopped {
            WhenStopped::Refuse => self.unless_stopped(wait).await,
            WhenStopped::Continue => Ok(wait.await),
        }
    }

    /// Returns the wait for a fold permit, traced as `WaitForFoldPermit`.
    /// Every fold takes one before it folds, and so does a deletion or a
    /// retention advance, which keeps one until it ends (see
    /// [`Self::fold_turn`]).
    pub(super) fn fold_permit(&self) -> impl Future<Output = BudgetPermit<'_>> + '_ {
        let core = &self.context.runtime_core;
        core.fold_permit().instrument(phase_span!(
            core,
            Phase::WaitForFoldPermit,
            self.namespace_id
        ))
    }

    /// Folds the tail from the session's position, with the fold lock and
    /// the fold permit that the caller has. Every fold of the session runs
    /// here, the fold of a deletion too.
    ///
    /// Under [`PositionLocks::Taken`], the fold writes its content objects
    /// and segments from the session's position before it takes the
    /// session's publication lane (see
    /// [`NamespaceStore::write_fold_segments`](loonfs_core::NamespaceStore::write_fold_segments)),
    /// and then publishes them in one turn of the lane, over the session's
    /// newest published manifest, which has the head that the fold started
    /// from (see
    /// [`NamespaceStore::publish_fold_in_turn`](loonfs_core::NamespaceStore::publish_fold_in_turn)).
    /// So the fold keeps the lane only for its put and the boundary read
    /// after it. The lane comes after the fold lock and the fold permit, and
    /// before the engine, which the fold locks only to load a position that
    /// the session doesn't keep. A fold that has its permit runs to its end,
    /// so the session's stop doesn't end its wait for the lane. Under
    /// [`PositionLocks::Paused`], a deletion's pause, the caller keeps the
    /// lane and the engine for the whole fold, so the fold starts from the
    /// engine's position, which is exact, and commits wait for it.
    ///
    /// Either way a position found replaced is settled (see
    /// [`Self::run_from_position_under`]), the fold's duration is recorded,
    /// and a fold that publishes wakes the commits that wait at the write
    /// stop when it records its manifest, before the caller releases the
    /// lane or the engine.
    ///
    /// Under [`FoldWhen::PositionHasCommit`], the fold starts only from the
    /// position that the session keeps, and returns the session's refusal of
    /// new work (see [`Self::stopped_refusal`]) when the session keeps none,
    /// so it loads no position.
    pub(super) async fn fold_under_turn<'p>(
        &'p self,
        when: FoldWhen,
        mut locks: PositionLocks<'_, 'p>,
    ) -> Result<FoldedWalTail> {
        let core = &self.context.runtime_core;
        let namespace_id = &self.namespace_id;
        let round = self.turns.start_round();
        let started_at_ms = core.timer().monotonic_now_ms();
        let fold_span = phase_span!(
            core,
            Phase::WalFold,
            namespace_id,
            outcome = tracing::field::Empty
        );
        // Commits that the session published while the fold waited for its
        // permit are in the position now, so the fold folds them too.
        let namespace = core.namespace_store(namespace_id);
        let clock = OperationClock::start(core.now_ms(), Arc::clone(core.timer()));
        let result: Result<FoldedWalTail> = async {
            let writes = match when {
                FoldWhen::PositionHasCommit => {
                    let position = self
                        .current_position()
                        .ok_or_else(|| self.stopped_refusal())?;
                    namespace.write_fold_segments(&position, &clock).await?
                }
                FoldWhen::Always | FoldWhen::Due { .. } => {
                    self.run_from_position_under(&mut locks, |position| {
                        let (namespace, clock) = (&namespace, &clock);
                        async move { namespace.write_fold_segments(&position, clock).await }
                    })
                    .await?
                }
            };
            let writes = match writes {
                FoldWriteOutcome::AlreadyFolded(folded) => return Ok(folded),
                FoldWriteOutcome::Written(writes) => writes,
            };
            let mut taken;
            let lane = match locks {
                PositionLocks::Taken => {
                    taken = self.lock_lane().await;
                    &mut taken
                }
                PositionLocks::Paused(paused) => &mut paused.lane,
            };
            let turn = self.lane_turn(lane)?;
            Ok(namespace.publish_fold_in_turn(turn, writes, &clock).await?)
        }
        .instrument(fold_span.clone())
        .await;
        if let Ok(folded) = &result {
            fold_span.record("outcome", tracing::field::debug(folded.response.outcome));
        }
        core.instruments()
            .publisher
            .wal_fold_duration(elapsed_ms_from(
                started_at_ms,
                core.timer().monotonic_now_ms(),
            ));
        let folded = result?;
        self.turns.record(round, &folded);
        if folded.response.outcome == FoldWalOutcome::Published {
            self.fold_published.send_replace(());
        }
        Ok(folded)
    }

    /// Runs `create` at the manifest that covers the tail of this session's
    /// namespace, as one item of the session's publication lane, and repeats
    /// it while the snapshot finds that manifest replaced before its
    /// verification, for at most `MAX_CONTENTION_ATTEMPTS` snapshots (format
    /// spec, "Creating and verifying a snapshot").
    ///
    /// The manifest that covers the tail is a fold's, so a snapshot folds.
    /// Each attempt uses a fold that took its input after the attempt
    /// arrived, and folds only when no such fold has completed (see
    /// [`Self::fold`]).
    ///
    /// The attempt then keeps the session's publication lane while `create`
    /// writes the snapshot's record and verifies it, and takes the newer of
    /// that manifest and the newest manifest that the session published,
    /// which also covers the tail (see
    /// [`LaneGuard::basis_over`](loonfs_core::publish::LaneGuard::basis_over)).
    /// So no publication of the session replaces the snapshot's manifest
    /// before the snapshot is verified, and snapshots take their turns in the
    /// lane. Another process can still replace the manifest. An attempt that
    /// finds its manifest replaced drops the namespace's cached head, and the
    /// session settles its position (see [`Self::settle_replaced_position`]),
    /// which returns `writer_fenced` when another writer claimed the
    /// namespace, so the next attempt reads the newest manifest.
    pub(super) async fn snapshot_after_fold<T, SnapshotFuture>(
        &self,
        mut create: impl FnMut(Held<LoadedManifest>) -> SnapshotFuture,
    ) -> Result<T>
    where
        SnapshotFuture: Future<Output = loonfs_core::Result<T>>,
    {
        let mut attempts = 1;
        loop {
            let arrival = self.turns.started();
            let basis = self.snapshot_basis(arrival).await?;
            let lane = self.unless_stopped(self.lock_lane()).await?;
            let basis = lane.basis_over(basis);
            let replaced = basis.manifest_no();
            let created = create(basis).await.map_err(Error::from);
            drop(lane);
            match created {
                Err(Error::Core(CoreError::HeadMoved(_))) if attempts < MAX_CONTENTION_ATTEMPTS => {
                    attempts += 1;
                    self.context
                        .runtime_core
                        .invalidate_namespace_read_cache(&self.namespace_id);
                    self.settle_replaced_position(replaced).await?;
                }
                created => return created,
            }
        }
    }

    /// Returns the manifest that covers the tail for a snapshot attempt that
    /// arrived at `arrival` (see [`Self::snapshot_after_fold`]), under the
    /// namespace's fold lock, which the call releases before the snapshot
    /// takes the publication lane. The session's stop ends the waits for the
    /// fold lock and for a fold permit, as it does for a host's
    /// [`Self::fold`].
    async fn snapshot_basis(&self, arrival: u64) -> Result<Held<LoadedManifest>> {
        let turns = &self.turns;
        let _turn = self.unless_stopped(turns.fold.lock()).await?;
        if let Some(folded) = turns.folded_after(arrival) {
            return Ok(folded.current);
        }
        drop(self.live_session()?);
        // A session that keeps no position loads it before the wait for a
        // fold permit, because the load takes a read permit.
        self.writer_position().await?;
        let _permit = self.unless_stopped(self.fold_permit()).await?;
        Ok(self
            .fold_under_turn(FoldWhen::Always, PositionLocks::Taken)
            .await?
            .current)
    }

    /// Returns what a fold under `when` reports without folding, or `None`
    /// when a fold is due.
    ///
    /// The tail is the position's. A session that keeps no position loads
    /// it for the check under [`FoldWhen::Due`] and [`FoldWhen::Always`],
    /// so that the fold that follows starts from it, and the check under
    /// [`FoldWhen::PositionHasCommit`] returns the session's refusal of new
    /// work. Either way, the
    /// check dates the tail's oldest commit by its `committed_at_ms`, on the
    /// runtime's wall clock.
    async fn fold_not_due(&self, when: FoldWhen) -> Result<Option<NamespaceFold>> {
        let max_wal_tail_objects = match when {
            FoldWhen::Always => {
                self.writer_position().await?;
                return Ok(None);
            }
            FoldWhen::PositionHasCommit => {
                let position = self
                    .current_position()
                    .ok_or_else(|| self.stopped_refusal())?;
                let has_commit = position.wal_tail_oldest_commit_at_ms().is_some();
                return Ok((!has_commit).then_some(NamespaceFold::NotDue {
                    fold_due_at_ms: None,
                }));
            }
            FoldWhen::Due {
                max_wal_tail_objects,
            } => max_wal_tail_objects,
        };
        let core = &self.context.runtime_core;
        let tail = WalTailState::from(&self.writer_position().await?);
        let now_ms = core.now_ms();
        let fold_due_at_ms = match fold_due(core, max_wal_tail_objects, &tail, now_ms) {
            FoldDue::Now => return Ok(None),
            FoldDue::At { due_at_ms } => Some(due_at_ms),
            // The runtime's own check never returns the state of a newer
            // server, which a client decodes.
            FoldDue::OnWalGrowth | FoldDue::Unknown => None,
        };
        Ok(Some(NamespaceFold::NotDue { fold_due_at_ms }))
    }

    /// Returns the turn of a publication of the session's lane, which the
    /// caller keeps as `lane`, over the session's newest published manifest.
    /// A fenced session returns `writer_fenced`, and a session whose epoch
    /// ended returns `writer_session_closed`. Every publication of the lane
    /// starts its turn here, so each checks the session's epoch in this one
    /// place.
    pub(super) fn lane_turn<'g>(&self, lane: &'g mut LaneGuard<'_>) -> Result<LaneTurn<'g>> {
        drop(self.live_session()?);
        lane.turn().ok_or_else(|| {
            // The session's status ended it since the check above.
            let refusal = self.live_session().err();
            Error::from(refusal.unwrap_or_else(|| CoreError::WriterSessionClosed {
                namespace_id: self.namespace_id.clone(),
            }))
        })
    }

    /// Returns the position that the writes of a publication of the session
    /// start from outside its publication lane, such as a fold's segments or
    /// a compaction unit's output segments, before the publication takes the lane for
    /// its put: the position that the session keeps, or,
    /// when it keeps none, the position that the engine loads as a commit
    /// loads its view. The load publishes nothing, so it takes the engine
    /// alone. It reads the manifest and the WAL tail from the store, so it
    /// takes a read permit from the runtime's execution budget first, as a
    /// read that settles a position does, and a session that keeps its
    /// position takes none. A call that waited for the engine while another
    /// task loaded the position returns that position. A fenced session
    /// returns `writer_fenced`.
    pub(super) async fn writer_position(&self) -> Result<WriterPosition> {
        drop(self.live_session()?);
        if let Some(position) = self.current_position() {
            return Ok(position);
        }
        let _permit = self.context.runtime_core.read_permit().await;
        let mut engine = self.lock_engine().await;
        if let Some(position) = engine.writer_position() {
            return Ok(position);
        }
        engine.load_position().await.map_err(Error::from)
    }

    /// Returns the position that reads in this runtime start from.
    ///
    /// The position is the engine's as of the engine's last release, brought
    /// up to the newest manifest that this runtime published, so a fold from
    /// it doesn't wait for a publication that the engine is running, and that
    /// publication's commits stay in the tail above the fold's manifest.
    pub(super) fn current_position(&self) -> Option<WriterPosition> {
        self.read_position
            .current()
            .map(|position| WriterPosition::clone(&position))
    }
}

/// The namespace's fold lock and a fold permit, which a deletion and a
/// retention advance keep until they end (see
/// [`NamespacePublisher::fold_turn`]).
pub(super) struct FoldTurn<'a> {
    publisher: &'a NamespacePublisher,
    _lock: tokio::sync::MutexGuard<'a, ()>,
    _permit: BudgetPermit<'a>,
}

/// The session's publication lane and its engine, which is the commit
/// queue, kept together under a fold turn (see [`FoldTurn::pause`]).
pub(super) struct Paused<'a> {
    pub(super) lane: KeptLane<'a>,
    pub(super) engine: LockedEngine<'a>,
}

impl NamespacePublisher {
    /// Takes the namespace's fold lock and then a fold permit, the first
    /// step of a deletion and of a retention advance (format spec, "Deleting
    /// a namespace" and "Advancing the retention floor"). The returned turn
    /// keeps both, so no other fold of the namespace runs until the
    /// operation ends, and commits continue. The session's stop ends the
    /// waits for the lock and the permit with the session's refusal.
    pub(super) async fn fold_turn(&self) -> Result<FoldTurn<'_>> {
        let core = &self.context.runtime_core;
        let lock = self
            .unless_stopped(self.turns.fold.lock().instrument(phase_span!(
                core,
                Phase::WaitForFoldLock,
                self.namespace_id
            )))
            .await?;
        // A session that keeps no position loads it before the wait for a
        // fold permit, because the load takes a read permit.
        self.writer_position().await?;
        let permit = self.unless_stopped(self.fold_permit()).await?;
        Ok(FoldTurn {
            publisher: self,
            _lock: lock,
            _permit: permit,
        })
    }
}

impl<'a> FoldTurn<'a> {
    /// Keeps the session's publication lane and locks the engine, which is
    /// the commit queue, in the lock order (the fold lock, the lane, the
    /// engine): the lock waits for the unit in flight, whose WAL put is then
    /// settled, and no commit is written until the returned guards drop, the
    /// pause. A fold under the pause is [`NamespacePublisher::fold_under_turn`]
    /// with [`PositionLocks::Paused`].
    pub(super) async fn pause(&self) -> Paused<'a> {
        let lane = self.publisher.lock_lane().await;
        let engine = self.publisher.lock_engine().await;
        Paused { lane, engine }
    }
}
