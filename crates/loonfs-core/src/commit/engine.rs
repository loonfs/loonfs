//! [`NamespaceCommitEngine`] publishes a batch of validated mutation
//! candidates as one numbered WAL put, then returns
//! one result per candidate.

use super::publication_lane::{LaneGuard, LaneTurn, PublicationLane};
use super::publish_view::WriterPosition;
use super::session_status::{KeptPosition, LockedWriterSessionStatus, ReplacedPositions};
use super::unit_report::{UnitBasis, UnitReport};
use crate::error::{CoreError, Result, WriterFence};
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::namespace::writer_epoch::{AcquiredWriter, WriterAcquisition};
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::{Commit, CommitSeq, WriterId};

#[cfg(any(test, feature = "test-support"))]
mod alone;
mod candidate;
mod deletion;
mod position_state;

pub use self::candidate::{CommitCandidate, ContentPreparationError};
pub(crate) use self::candidate::{ContentPreparation, MergeIntent, TemporaryMove};
use self::position_state::PositionState;

#[derive(Debug, Clone)]
pub struct NamespaceCommitEnginePublishOutcome {
    pub results: Vec<Result<Commit>>,
    /// The WAL tail this attempt loaded, for opportunistic maintenance
    /// scheduling, or `None` when it loaded no projection.
    pub wal_tail: Option<WalTailReport>,
    /// What the results rest on, which says whether the session confirms
    /// its position before it returns them (see [`UnitReport`]).
    pub basis: UnitBasis,
}

/// The WAL tail one publish attempt loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WalTailReport {
    /// Unfolded WAL objects.
    pub objects: u64,
    /// Stored bytes of the unfolded WAL objects with commits that the
    /// position records, leaving out a put whose outcome is unknown.
    pub wal_bytes: usize,
    /// Inline content bytes of the unfolded WAL objects that the position
    /// records, leaving out a put whose outcome is unknown.
    pub inline_bytes: usize,
    /// The earliest `committed_at_ms` of the commits that the position
    /// records, or `None` when the tail has no commit, such as a tail of
    /// fences alone.
    pub oldest_commit_at_ms: Option<u64>,
    /// Where the attempt found the tail.
    pub source: TailSource,
}

/// Where a publish attempt found the WAL tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TailSource {
    /// The engine's position, which kept the tail from an earlier
    /// publication unit.
    Cached,
    /// The store.
    Store,
}

/// Tracks writer state for one namespace session: unacquired, acquired,
/// without its epoch after a put whose outcome is unknown, permanently
/// fenced, or without a namespace that the store still has.
///
/// Object storage can't reconstruct whether the current session was fenced,
/// so a runtime keeps the session's engine for as long as the session
/// stays open. Each engine creates its own status, which the session's
/// [`SharedWriterSessionStatus`](crate::commit::session_status::SharedWriterSessionStatus) keeps.
#[derive(Debug, Default)]
pub enum WriterSessionStatus {
    /// No epoch yet: a new session starts here, and acquires its epoch once,
    /// with a claim and a fence, before its first unit.
    #[default]
    Unacquired,
    /// Writer epoch acquired by a claim and a fence, and reused for the
    /// session's later publishes until a put of the session has an unknown
    /// outcome.
    Acquired {
        writer: AcquiredWriter,
        /// The newest manifest that the session published under the epoch,
        /// the claim's or a later one, which every copy of the session's
        /// position follows (see [`SharedWriterSessionStatus::follow`](crate::commit::session_status::SharedWriterSessionStatus::follow)).
        published: Held<LoadedManifest>,
    },
    /// A put of either of the session's queues had an unknown outcome, which
    /// ended the session's epoch (format spec, "Failed and unknown
    /// outcomes"). A session acquires once, so every later unit of the
    /// session returns `writer_session_closed` without a request to the
    /// store, and a new session acquires the next epoch.
    EpochEnded,
    /// Permanent fencing record for this session. Later publishes return
    /// `writer_fenced` without accessing the store. Acquiring a new writer epoch
    /// requires an explicit caller action.
    Fenced(WriterFence),
    /// The session published its namespace's tombstone, or a read or a put
    /// of the session found the namespace deleted. A tombstone ends a
    /// namespace, so every later unit of the session returns
    /// `namespace_deleted` without a request to the store, and a runtime
    /// that keeps sessions open reads this record to end the session.
    NamespaceGone,
}

impl WriterSessionStatus {
    /// Returns the session's writer epoch and its newest published manifest,
    /// or `None` when the session doesn't have its epoch.
    pub(crate) fn acquired(&self) -> Option<(&AcquiredWriter, &Held<LoadedManifest>)> {
        match self {
            Self::Acquired { writer, published } => Some((writer, published)),
            _ => None,
        }
    }
}

/// A writer session for one namespace: it publishes batches of candidates
/// through numbered WAL puts, and keeps the position each batch leaves.
#[derive(Debug)]
pub struct NamespaceCommitEngine<S> {
    /// The namespace's components, which never change. A publication unit's
    /// view borrows the store and the segment cache from here while the unit
    /// moves `position`.
    namespace: NamespaceStore<S>,
    /// The writer that the session acquires its epoch for.
    writer_id: WriterId,
    /// The session's publication lane, through which every manifest
    /// publication of the session goes, with the newest manifest that the
    /// session published, which `position` follows.
    lane: PublicationLane,
    position: PositionState,
}

impl<S: ObjectStore> NamespaceCommitEngine<S> {
    /// Returns a commit engine over `namespace` that commits as `writer_id`,
    /// with a new writer session. Building the engine sends no request to
    /// the store, and the session acquires its writer epoch on its first
    /// publish.
    pub fn new(namespace: NamespaceStore<S>, writer_id: WriterId) -> Self {
        let lane = PublicationLane::new();
        Self {
            namespace,
            writer_id,
            position: PositionState {
                current: KeptPosition::new(lane.clone()),
            },
            lane,
        }
    }

    /// Returns the session's publication lane, through which the session's
    /// runtime publishes every manifest of the session (see
    /// [`PublicationLane`]).
    pub fn publication_lane(&self) -> PublicationLane {
        self.lane.clone()
    }

    /// Brings the position up to the manifest that `status` (the locked
    /// status of this engine's session, see
    /// [`PublicationLane::session_status`]) records, and stores it, so it
    /// doesn't keep the part of the tail that a publication folded. A
    /// session without its writer epoch keeps no position. The session's
    /// runtime calls this after each publication, and when it releases the
    /// engine. Returns the position that the call replaced, which the caller
    /// drops once it has unlocked `status`.
    pub fn follow_published(
        &mut self,
        status: &LockedWriterSessionStatus<'_>,
    ) -> ReplacedPositions {
        self.position.current.follow_stored(status)
    }

    /// Drops the position and its tail, so the next unit reads the tail from
    /// the store. Writer epoch and fencing remain in session state and are
    /// not reset.
    pub fn invalidate_projection(&mut self) {
        self.position.invalidate_projection();
    }

    /// Unfolded WAL objects as of the last publication unit, or `None` when
    /// the engine has no position.
    pub fn wal_tail_objects(&self) -> Option<u64> {
        self.writer_position()
            .as_ref()
            .map(WriterPosition::wal_tail_objects)
    }

    /// Inline content bytes in the unfolded WAL tail as of the last
    /// publication unit, or `None` when the engine has no position.
    pub fn wal_tail_inline_bytes(&self) -> Option<usize> {
        self.writer_position()
            .as_ref()
            .map(WriterPosition::wal_tail_inline_bytes)
    }

    /// Unfolded WAL bytes as of the last publication unit, or `None` when
    /// the engine has no position.
    pub fn wal_tail_bytes(&self) -> Option<usize> {
        self.writer_position()
            .as_ref()
            .map(WriterPosition::wal_tail_bytes)
    }

    /// Returns the engine's position, brought up to the newest manifest that
    /// the session's runtime published, which reads in this runtime start
    /// from, or `None` when the engine has no position or the session
    /// doesn't have its writer epoch.
    ///
    /// A fenced session publishes nothing more, so its position would stay
    /// on a head that the new writer has moved past, and after a put whose
    /// outcome is unknown the position could be one manifest or one WAL
    /// object behind a written put.
    pub fn writer_position(&self) -> Option<WriterPosition> {
        self.position.current.get()
    }

    /// Returns the engine's position as it's stored, without bringing it up
    /// to the session's newest published manifest, for a test of what the
    /// engine keeps in memory.
    #[cfg(any(test, feature = "test-support"))]
    pub fn stored_position(&self) -> Option<WriterPosition> {
        self.position.current.stored().cloned()
    }

    /// Returns the session's position, loaded while the caller keeps `lane`,
    /// the session's publication lane, and the engine: the position that the
    /// session keeps, or the position from the load of the namespace from
    /// the store under the session's writer epoch, or, for a session without
    /// its epoch, the position of the discovery of an acquisition in `lane` (see
    /// [`Self::load_position`]). A deletion starts from it, and so does a
    /// publication of the lane that loads its position again after a check
    /// found it behind.
    pub async fn load_position_in_lane(&mut self, lane: &LaneGuard<'_>) -> Result<WriterPosition> {
        let start = self.unit_start(lane).await?;
        self.load_position(start).await
    }

    /// Returns where the session's next unit of the commit queue or of the
    /// publication lane starts when the session has its writer epoch, or
    /// `None` when the session hasn't acquired one yet, so the unit acquires
    /// first (see [`Self::acquire`]). A fenced session returns
    /// `writer_fenced`, a session whose namespace is gone returns
    /// `namespace_deleted`, and a session whose epoch ended returns
    /// `writer_session_closed`, each without a request to the store.
    pub fn kept_start(&self) -> Result<Option<UnitStart>> {
        match &*self.position.lock_session() {
            WriterSessionStatus::Acquired { writer, .. } => {
                Ok(Some(UnitStart::Kept(writer.clone())))
            }
            WriterSessionStatus::Fenced(fence) => Err(CoreError::WriterFenced(fence.clone())),
            WriterSessionStatus::NamespaceGone => Err(CoreError::NamespaceDeleted {
                namespace_id: self.namespace.namespace_id.clone(),
            }),
            WriterSessionStatus::EpochEnded => Err(CoreError::WriterSessionClosed {
                namespace_id: self.namespace.namespace_id.clone(),
            }),
            WriterSessionStatus::Unacquired => Ok(None),
        }
    }

    /// Returns where the session's next unit starts (see
    /// [`Self::kept_start`]), after an acquisition in `lane`, the session's
    /// publication lane, when the session has no writer epoch. The caller
    /// keeps `lane` and the engine, as [`Self::acquire`] requires.
    pub async fn unit_start(&mut self, lane: &LaneGuard<'_>) -> Result<UnitStart> {
        match self.kept_start()? {
            Some(start) => Ok(start),
            None => Ok(UnitStart::Acquired(self.acquire(lane).await?)),
        }
    }

    /// Acquires a writer epoch for a session that has none (see
    /// [`Self::kept_start`]) with a claim and a fence, and returns the
    /// acquisition for the next unit to start from. The acquisition doesn't
    /// compare the newest manifest's epoch with the epoch the session used
    /// before, and an acquisition that returns `writer_fenced` records the
    /// session as fenced.
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// engine, so the acquisition keeps both queues while it runs, and no put
    /// of the session is in flight. A put whose future was dropped can still
    /// reach the store, but its drop ended the epoch before its queue was
    /// released, and the acquisition's own puts either collide with it or
    /// take its number first (format spec, "Failed and unknown outcomes").
    /// The acquisition records the claim's manifest as the session's newest
    /// published manifest, which a publication that planned before the
    /// acquisition then builds on. A position of the session's earlier epoch
    /// never follows it, and the next unit starts from the acquisition's
    /// discovery.
    pub async fn acquire(&mut self, lane: &LaneGuard<'_>) -> Result<WriterAcquisition> {
        assert!(
            lane.is_guard_of(&self.lane),
            "a session acquires in its own publication lane"
        );
        assert!(
            matches!(self.kept_start(), Ok(None)),
            "a session acquires only without an epoch"
        );
        let acquisition = self
            .namespace
            .acquire_writer(&self.writer_id)
            .await
            .inspect_err(|error| self.position.record_session_error(error))?;
        self.position.lock_session().acquire(
            acquisition.writer.clone(),
            acquisition.anchor.held().clone(),
        );
        Ok(acquisition)
    }

    /// Returns this session's position, loaded as a commit loads its view
    /// from `start`: the acquisition's discovery, the engine's position once the
    /// store shows that it's still current, or the writer's load. The engine
    /// keeps the position, and a failed load drops it.
    ///
    /// The load publishes nothing, so a session that has its epoch loads
    /// with the engine alone. While the session has its epoch, a load can't
    /// find a manifest above the session's newest published manifest except
    /// another writer's claim, which fences the load, and the loaded position
    /// follows the newest published manifest as every copy of the position
    /// does. Every publication of the session that runs beside its commits,
    /// such as a fold or a compaction unit, starts from a position that this
    /// stored, so it publishes only while the session has its epoch.
    pub async fn load_position(&mut self, start: UnitStart) -> Result<WriterPosition> {
        let clock = self.namespace.start_clock();
        let Self {
            namespace,
            position,
            ..
        } = self;
        let held = position
            .load_publish_view(namespace, &clock, start)
            .await?
            .view
            .into_position();
        position.current.set(held.clone());
        Ok(held)
    }

    /// Returns the turn of a publication of the session's lane, which `lane`
    /// keeps (see [`LaneGuard::turn`]), after an acquisition when the session
    /// has no writer epoch. The engine keeps the position of the
    /// acquisition's discovery. A fenced session returns `writer_fenced`.
    pub async fn lane_turn<'g>(&mut self, lane: &'g mut LaneGuard<'_>) -> Result<LaneTurn<'g>> {
        assert!(
            lane.is_guard_of(&self.lane),
            "a publication takes its turn in its own session's lane"
        );
        if self.kept_start()?.is_none() {
            let acquisition = self.acquire(lane).await?;
            self.load_position(UnitStart::Acquired(acquisition)).await?;
        }
        Ok(lane.acquired_turn())
    }

    /// Raises the retention floor to `target` in the manifest of the fold of
    /// what arrived, the last step of a retention advance (format spec,
    /// "Advancing the retention floor").
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// engine for this whole step, after the advance's ordinary fold (see
    /// the runtime's `fold_then_pause`), so the WAL put in flight is settled
    /// and no commit is written until the step ends. The step loads the
    /// session's position (see [`Self::load_position_in_lane`]), so a
    /// session without its writer epoch acquires it here and folds from the
    /// acquisition's position, and then publishes one manifest that includes the
    /// fold of the position's tail and whose floor is the higher of the old
    /// floor and `target` (see [`NamespaceStore::raise_retention_floor`]).
    /// Every commit after the step is validated against that floor, because
    /// the position follows the manifest.
    ///
    /// The value is the floor of the session's newest published manifest. A
    /// step that publishes nothing, because nothing arrived and the floor is
    /// already at or above `target`, is computed from the session's own state, under
    /// the session's writer epoch ([`UnitBasis::Session`]), so the session
    /// confirms its position before it returns the floor. A `target` above
    /// the position's head returns `invalid_request` and writes nothing.
    pub async fn raise_retention_floor(
        &mut self,
        lane: &mut LaneGuard<'_>,
        target: CommitSeq,
    ) -> UnitReport<Result<CommitSeq>> {
        let clock = self.namespace.start_clock();
        let raised = async {
            let position = self.load_position_in_lane(lane).await?;
            self.namespace
                .raise_retention_floor(&position, lane, target, &clock)
                .await
        }
        .await;
        match raised {
            Ok(report) => UnitReport {
                value: Ok(report.value),
                basis: report.basis,
            },
            // An error needs no check of the position. A target above the
            // head depends only on the caller's argument and on the position
            // that the session loaded with both queues kept.
            Err(error) => {
                self.position.record_session_error(&error);
                UnitReport::from_store(Err(error))
            }
        }
    }

    /// Publishes `candidates` as one batch from `start`. Retries share
    /// `clock`, so the batch keeps one commit time, and content evidence
    /// continues aging.
    ///
    /// The caller takes `start` from [`Self::kept_start`], which returns
    /// `writer_fenced` for a fenced session, or, for a session without its
    /// writer epoch, from an acquisition (see [`Self::acquire`]). An acquired
    /// unit starts from the acquisition's discovery, and any other unit starts from the
    /// session's position, or from the writer's load, with the engine alone.
    pub async fn publish_batch(
        &mut self,
        start: UnitStart,
        candidates: impl AsRef<[CommitCandidate]>,
        clock: &OperationClock,
    ) -> NamespaceCommitEnginePublishOutcome {
        let candidates = candidates.as_ref();
        if candidates.is_empty() {
            return NamespaceCommitEnginePublishOutcome {
                results: Vec::new(),
                wal_tail: None,
                basis: UnitBasis::Store,
            };
        }
        let Self {
            namespace,
            position,
            ..
        } = self;
        match position.load_publish_view(namespace, clock, start).await {
            Ok(loaded) => {
                position
                    .publish_against(namespace, loaded, candidates, clock)
                    .await
            }
            Err(error) => failed_publication(candidates.len(), error),
        }
    }
}

/// Where a unit of the session's commit queue, or a publication that loads
/// the session's position, starts its view.
#[derive(Debug)]
pub enum UnitStart {
    /// The session has this writer epoch, and the unit starts from the
    /// session's position or from the writer's load (see
    /// [`NamespaceCommitEngine::kept_start`]).
    Kept(AcquiredWriter),
    /// The caller acquired the writer epoch for the unit, which starts from
    /// the acquisition's discovery.
    Acquired(WriterAcquisition),
}

fn repeated_error(count: usize, error: CoreError) -> Vec<Result<Commit>> {
    (0..count).map(|_| Err(error.clone())).collect()
}

/// The result of a unit that failed before it published anything.
fn failed_publication(count: usize, error: CoreError) -> NamespaceCommitEnginePublishOutcome {
    NamespaceCommitEnginePublishOutcome {
        results: repeated_error(count, error),
        wal_tail: None,
        basis: UnitBasis::Store,
    }
}

#[cfg(test)]
mod tests;
