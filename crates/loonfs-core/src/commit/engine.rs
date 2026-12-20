//! [`NamespaceCommitEngine`] publishes a batch of validated mutation
//! candidates as one numbered WAL put, then returns
//! one result per candidate.

use super::publication_lane::{LaneGuard, PublicationLane};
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
use loonfs_types::format::wal::WalCommitPayload;
use loonfs_types::{Commit, CommitSeq, MergeConflict, NamespaceId, WriterId};

#[cfg(any(test, feature = "test-support"))]
mod alone;
mod candidate;
mod deletion;
mod position_state;

pub use self::candidate::{CommitCandidate, ContentPreparationError};
pub(crate) use self::candidate::{ContentPreparation, MergeIntent, TemporaryMove};
use self::position_state::PositionState;

/// A commit that publication returned, with its stored conflict report.
///
/// The report comes from the stored record that built the commit. A merge's
/// commit can come from another request's plan under the same commit ID, so
/// a caller reads the report here and not from its own plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedCommit {
    commit: Commit,
    conflicts: Vec<MergeConflict>,
}

impl RecordedCommit {
    /// Returns the commit.
    pub fn commit(&self) -> &Commit {
        &self.commit
    }

    /// Returns the conflict report that the commit's merge record stores:
    /// the changes that a rebase's replay commit left out, and empty for
    /// every other commit.
    pub fn conflicts(&self) -> &[MergeConflict] {
        &self.conflicts
    }

    /// Returns the commit without its conflict report.
    pub fn into_commit(self) -> Commit {
        self.commit
    }

    /// Returns the commit and its conflict report.
    pub fn into_parts(self) -> (Commit, Vec<MergeConflict>) {
        (self.commit, self.conflicts)
    }

    /// Builds the commit that `record` stores in `namespace_id`, with the
    /// conflict report of its merge record. A conflict report that doesn't
    /// decode returns `namespace_corrupt`.
    pub(crate) fn from_wal_record(
        namespace_id: &NamespaceId,
        record: &WalCommitPayload,
    ) -> Result<Self> {
        let conflicts = match &record.merge {
            Some(merge) => merge.conflicts().map_err(|error| {
                CoreError::NamespaceCorrupt(format!(
                    "the conflict report of commit {} of namespace `{namespace_id}` doesn't \
                     decode: {error}",
                    record.committed_seq
                ))
            })?,
            None => Vec::new(),
        };
        Ok(Self {
            commit: crate::changes::committed_change_from_wal_record(namespace_id, record)?,
            conflicts,
        })
    }
}

#[derive(Debug, Clone)]
pub struct NamespaceCommitEnginePublishOutcome {
    pub results: Vec<Result<RecordedCommit>>,
    /// The WAL tail this attempt loaded, for opportunistic maintenance
    /// scheduling, or `None` when it loaded no projection.
    pub wal_tail: Option<WalTailReport>,
    /// What the results rest on, which says whether the session confirms
    /// its position before it returns them (see [`UnitReport`]).
    pub basis: UnitBasis,
    /// The sequence of the last commit in the WAL object that this attempt
    /// wrote, or `None` when it wrote none, such as when every result is a
    /// refusal or a replay of an earlier commit.
    pub published_seq: Option<CommitSeq>,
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
        let lane = PublicationLane::new(&namespace);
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

    /// Returns the writer epoch that the session's units and publications
    /// run under. A fenced session returns `writer_fenced`, a session whose
    /// namespace is gone returns `namespace_deleted`, and a session whose
    /// epoch ended returns `writer_session_closed`, each without a request
    /// to the store. A session claims before its first unit (see
    /// [`Self::claim`]), so a session that hasn't claimed starts none, and
    /// returns `writer_session_closed` too.
    fn writer(&self) -> Result<AcquiredWriter> {
        match &*self.position.lock_session() {
            WriterSessionStatus::Acquired { writer, .. } => Ok(writer.clone()),
            WriterSessionStatus::Fenced(fence) => Err(CoreError::WriterFenced(fence.clone())),
            WriterSessionStatus::NamespaceGone => Err(CoreError::NamespaceDeleted {
                namespace_id: self.namespace.namespace_id.clone(),
            }),
            WriterSessionStatus::EpochEnded | WriterSessionStatus::Unacquired => {
                Err(CoreError::WriterSessionClosed {
                    namespace_id: self.namespace.namespace_id.clone(),
                })
            }
        }
    }

    /// Claims the namespace for this session: acquires its writer epoch with
    /// a claim and a fence, and loads the session's position from the
    /// acquisition's discovery. A session claims once, before its first
    /// unit, and nothing else in the session acquires (format spec, "Writer
    /// ownership"). A claim that returns `writer_fenced` records the session
    /// as fenced.
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// engine, so the claim keeps both queues while it runs. The claim
    /// records its manifest as the session's newest published manifest.
    ///
    /// # Panics
    ///
    /// Panics if the session has claimed before, or if `lane` is another
    /// session's.
    pub async fn claim(&mut self, lane: &LaneGuard<'_>) -> Result<WriterPosition> {
        assert!(
            lane.is_guard_of(&self.lane),
            "a session claims in its own publication lane"
        );
        assert!(
            matches!(
                *self.position.lock_session(),
                WriterSessionStatus::Unacquired
            ),
            "a session claims once"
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
        self.load_from(UnitStart::Acquired(acquisition)).await
    }

    /// Returns this session's position, loaded as a commit loads its view:
    /// the engine's position once the store shows that it's still current,
    /// or the writer's load. The engine keeps the position, and a failed
    /// load drops it.
    ///
    /// The load publishes nothing, so it needs the engine alone. While the
    /// session has its epoch, a load can't find a manifest above the
    /// session's newest published manifest except another writer's claim,
    /// which fences the load, and the loaded position follows the newest
    /// published manifest as every copy of the position does. Every
    /// publication of the session that runs beside its commits, such as a
    /// fold or a compaction unit, starts from a position that this stored,
    /// so it publishes only while the session has its epoch.
    pub async fn load_position(&mut self) -> Result<WriterPosition> {
        let writer = self.writer()?;
        self.load_from(UnitStart::Kept(writer)).await
    }

    /// Loads the session's position from `start` and keeps it (see
    /// [`Self::load_position`]).
    async fn load_from(&mut self, start: UnitStart) -> Result<WriterPosition> {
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

    /// Raises the retention floor to `target` in the manifest of the fold of
    /// what arrived, the last step of a retention advance (format spec,
    /// "Advancing the retention floor").
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// engine for this whole step, after the advance's ordinary fold (see
    /// the runtime's `fold_then_pause`), so the WAL put in flight is settled
    /// and no commit is written until the step ends. The step loads the
    /// session's position (see [`Self::load_position`]), and then publishes
    /// one manifest that includes the
    /// fold of the position's tail and whose floor is the higher of the old
    /// floor and `target` (see [`NamespaceStore::raise_retention_floor`]).
    /// Every commit after the step is validated against that floor, because
    /// the position follows the manifest.
    ///
    /// The value is the floor of the session's newest published manifest. A
    /// step that publishes nothing, because nothing arrived and the floor is
    /// already at or above `target`, is computed from the session's own
    /// state ([`UnitBasis::Session`]), so the session confirms its position
    /// before it returns the floor. A `target` above the position's head
    /// returns `invalid_request` and writes nothing.
    pub async fn raise_retention_floor(
        &mut self,
        lane: &mut LaneGuard<'_>,
        target: CommitSeq,
    ) -> UnitReport<Result<CommitSeq>> {
        let clock = self.namespace.start_clock();
        let raised = async {
            let position = self.load_position().await?;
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

    /// Publishes `candidates` as one batch. Retries share
    /// `clock`, so the batch keeps one commit time, and content evidence
    /// continues aging.
    ///
    /// The batch starts from the session's position, or from the writer's
    /// load, with the engine alone. A session that can't start a unit (see
    /// [`Self::writer`]) returns its refusal for every candidate, without a
    /// request to the store.
    ///
    /// A candidate whose plan doesn't fit in the WAL object behind the
    /// candidates accepted ahead of it fails with
    /// [`CoreError::LeftForNextBatch`], and so does each later candidate. So
    /// does every candidate whose result depends on the batch when an
    /// accepted candidate's content evidence expires before the put, and the
    /// batch then sends no put. A candidate left out of a batch whose put
    /// fails, that stops at the publication budget, or that sends no put and
    /// finds its view replaced gets that batch's error instead (see the order
    /// of precedence in `docs/specs/format.md`, "Publication and group
    /// commit"). The caller sends the candidates that
    /// fail with `LeftForNextBatch` again, in their order, in a later batch
    /// that the first of them leads.
    ///
    /// # Panics
    ///
    /// Panics if a commit ID appears more than once in `candidates`.
    pub async fn publish_batch(
        &mut self,
        candidates: impl AsRef<[CommitCandidate]>,
        clock: &OperationClock,
    ) -> NamespaceCommitEnginePublishOutcome {
        let candidates = candidates.as_ref();
        if candidates.is_empty() {
            return NamespaceCommitEnginePublishOutcome {
                results: Vec::new(),
                wal_tail: None,
                basis: UnitBasis::Store,
                published_seq: None,
            };
        }
        let start = match self.writer() {
            Ok(writer) => UnitStart::Kept(writer),
            Err(error) => return failed_publication(candidates.len(), error),
        };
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

/// Where a unit of the session's commit queue, or a load of the session's
/// position, starts its view.
#[derive(Debug)]
enum UnitStart {
    /// The session has this writer epoch, and the unit starts from the
    /// session's position or from the writer's load.
    Kept(AcquiredWriter),
    /// The session's claim, whose position starts from the acquisition's
    /// discovery.
    Acquired(WriterAcquisition),
}

fn repeated_error(count: usize, error: CoreError) -> Vec<Result<RecordedCommit>> {
    (0..count).map(|_| Err(error.clone())).collect()
}

/// The result of a unit that failed before it published anything.
fn failed_publication(count: usize, error: CoreError) -> NamespaceCommitEnginePublishOutcome {
    NamespaceCommitEnginePublishOutcome {
        results: repeated_error(count, error),
        wal_tail: None,
        basis: UnitBasis::Store,
        published_seq: None,
    }
}

#[cfg(test)]
mod tests;
