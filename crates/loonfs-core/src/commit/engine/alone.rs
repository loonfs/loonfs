//! The test-only forms of [`NamespaceCommitEngine`], for a test whose engine
//! no other task uses.

use super::CommitCandidate;
use super::{
    failed_publication, NamespaceCommitEngine, NamespaceCommitEnginePublishOutcome,
    WriterSessionStatus,
};
use crate::commit::publication_lane::{LaneGuard, LaneTurn};
use crate::commit::publish_view::WriterPosition;
use crate::commit::session_status::SharedWriterSessionStatus;
use crate::commit::unit_report::UnitReport;
use crate::engine::Administrator;
use crate::error::Result;
use crate::namespace::control::LoadedManifest;
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::options::DeleteNamespaceOptions;
use loonfs_types::{CommitSeq, DeleteNamespaceResponse};

/// The forms that a test uses whose engine no other task uses. Each claims
/// the namespace first when the session hasn't claimed, in the session's own
/// publication lane, as the runtime's open of a session does.
impl<S: ObjectStore> NamespaceCommitEngine<S> {
    /// Returns the session's status, for a test that reads the status or
    /// records a manifest in it (see [`SharedWriterSessionStatus`]).
    pub fn session_status(&self) -> SharedWriterSessionStatus {
        self.lane.session_status().clone()
    }

    /// Claims the namespace in `lane`, the session's publication lane, when
    /// the session hasn't claimed yet (see [`Self::claim`]).
    async fn claim_when_new(&mut self, lane: &LaneGuard<'_>) -> Result<()> {
        let new = matches!(
            *self.position.lock_session(),
            WriterSessionStatus::Unacquired
        );
        if new {
            self.claim(lane).await?;
        }
        Ok(())
    }

    /// Claims the namespace in the session's own publication lane when the
    /// session hasn't claimed yet.
    pub async fn claim_alone(&mut self) -> Result<()> {
        let lane = self.publication_lane();
        let guard = lane.lock().await;
        self.claim_when_new(&guard).await
    }

    /// Returns the session's position: the position that the claim of a new
    /// session loads (see [`Self::claim`]), or a load under the session's
    /// epoch (see [`Self::load_position`]).
    pub async fn load_position_alone(&mut self) -> Result<WriterPosition> {
        let new = matches!(
            *self.position.lock_session(),
            WriterSessionStatus::Unacquired
        );
        if new {
            let lane = self.publication_lane();
            let guard = lane.lock().await;
            return self.claim(&guard).await;
        }
        self.load_position().await
    }

    /// Publishes `candidates` as one batch, after the session's claim when
    /// the session is new (see [`Self::publish_batch`]).
    pub async fn publish_batch_alone(
        &mut self,
        candidates: impl AsRef<[CommitCandidate]>,
        clock: &OperationClock,
    ) -> NamespaceCommitEnginePublishOutcome {
        let candidates = candidates.as_ref();
        match self.claim_alone().await {
            // Boxing keeps the futures of the tests that call this from
            // exceeding rustc's type-recursion depth, as the runtime's worker
            // boxes its publish.
            Ok(()) => Box::pin(self.publish_batch(candidates, clock)).await,
            Err(error) => failed_publication(candidates.len(), error),
        }
    }

    /// Returns the turn of a publication of the session's lane, which `lane`
    /// keeps (see [`LaneGuard::turn`]), after the session's claim when the
    /// session is new. A session that can't publish returns its refusal.
    pub async fn lane_turn<'g>(&mut self, lane: &'g mut LaneGuard<'_>) -> Result<LaneTurn<'g>> {
        assert!(
            lane.is_guard_of(&self.lane),
            "a publication takes its turn in its own session's lane"
        );
        self.claim_when_new(lane).await?;
        self.writer()?;
        Ok(lane.acquired_turn())
    }

    /// Advances the retention floor to `target`, planned from `planned`, in
    /// the steps that the runtime takes: checks the segments of `planned`,
    /// folds the tail as an ordinary fold, and then raises the floor in the
    /// manifest of the fold of what arrived, in the session's own
    /// publication lane (see [`Self::raise_retention_floor`]).
    pub async fn advance_retention_floor_alone(
        &mut self,
        planned: &LoadedManifest,
        target: CommitSeq,
    ) -> Result<UnitReport<CommitSeq>> {
        self.namespace.verify_planned_segments(planned).await?;
        self.fold().await?;
        let lane = self.publication_lane();
        let mut guard = lane.lock().await;
        self.claim_when_new(&guard).await?;
        let raised = self.raise_retention_floor(&mut guard, target).await;
        let retention_floor_seq = raised.value?;
        drop(guard);
        self.follow_alone();
        Ok(UnitReport {
            value: retention_floor_seq,
            basis: raised.basis,
        })
    }

    /// Deletes the namespace in `lane`, the session's publication lane, in
    /// the steps that the runtime takes while it keeps the fold lock, the
    /// lane and the engine: checks the expected head (see
    /// [`Self::start_deletion`]), folds the position's tail, and publishes
    /// the tombstone (see [`Self::publish_tombstone`]).
    pub async fn delete_namespace(
        &mut self,
        lane: &mut LaneGuard<'_>,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
    ) -> UnitReport<Result<DeleteNamespaceResponse>> {
        let clock = self.namespace.start_clock();
        let started = self.start_deletion(administrator, options, &clock).await;
        if let Err(error) = started.value {
            return UnitReport {
                value: Err(error),
                basis: started.basis,
            };
        }
        let deleted = async {
            let position = self.load_position().await?;
            let writes = self
                .namespace
                .write_fold_segments(&position, &clock)
                .await?;
            if let crate::manifest::FoldWriteOutcome::Written(writes) = writes {
                self.namespace
                    .publish_fold_in_turn(lane.acquired_turn(), writes, &clock)
                    .await?;
            }
            self.publish_tombstone(lane, &clock).await
        }
        .await;
        UnitReport::from_store(
            deleted.inspect_err(|error| self.position.record_session_error(error)),
        )
    }

    /// Deletes the namespace in the session's own publication lane (see
    /// [`Self::delete_namespace`]).
    pub async fn delete_namespace_alone(
        &mut self,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
    ) -> Result<DeleteNamespaceResponse> {
        let lane = self.publication_lane();
        let mut guard = lane.lock().await;
        self.claim_when_new(&guard).await?;
        self.delete_namespace(&mut guard, administrator, options)
            .await
            .value
    }

    /// Brings the stored position up to the manifest that a publication of
    /// the session's lane recorded, as the runtime's release of the engine
    /// does, so the engine keeps no part of the tail that the publication
    /// folded.
    fn follow_alone(&mut self) {
        let status = self.lane.session_status().clone();
        let recorded = status.lock();
        let replaced = self.follow_published(&recorded);
        drop(recorded);
        drop(replaced);
    }

    /// Folds the WAL tail from this session's position, and publishes the
    /// next manifest as one publication of its lane (format spec,
    /// "Publishing a manifest").
    ///
    /// A new session claims first. The fold writes
    /// its segments from the session's position (see
    /// [`NamespaceStore::write_fold_segments`](crate::namespace::store::NamespaceStore::write_fold_segments)), and then publishes in its
    /// turn (see [`NamespaceStore::publish_fold_in_turn`](crate::namespace::store::NamespaceStore::publish_fold_in_turn)), which records the
    /// manifest as the session's newest published manifest, so the position
    /// moves onto it and later commits plan against it. A failed fold drops
    /// the position. The stored position follows the manifest at once, so
    /// the engine keeps no part of the tail that the fold covered.
    pub async fn fold(&mut self) -> Result<crate::manifest::FoldedWalTail> {
        let clock = self.namespace.start_clock();
        let lane = self.publication_lane();
        let folded = async {
            let position = self.load_position_alone().await?;
            match self
                .namespace
                .write_fold_segments(&position, &clock)
                .await?
            {
                crate::manifest::FoldWriteOutcome::AlreadyFolded(folded) => Ok(folded),
                crate::manifest::FoldWriteOutcome::Written(writes) => {
                    let mut guard = lane.lock().await;
                    let turn = self.lane_turn(&mut guard).await?;
                    self.namespace
                        .publish_fold_in_turn(turn, writes, &clock)
                        .await
                }
            }
        }
        .await;
        let folded = folded.inspect_err(|error| {
            self.position.record_session_error(error);
            self.position.invalidate_projection();
        })?;
        self.follow_alone();
        Ok(folded)
    }

    /// Sets the retention window as one publication of this session's lane
    /// (see [`NamespaceStore::set_retention_window_in_turn`](crate::namespace::store::NamespaceStore::set_retention_window_in_turn)).
    pub async fn set_retention_window(
        &mut self,
        retention_window_ms: Option<loonfs_types::RetentionWindow>,
    ) -> crate::Result<UnitReport<loonfs_types::SetRetentionWindowResponse>> {
        let lane = self.publication_lane();
        let mut guard = lane.lock().await;
        let turn = self.lane_turn(&mut guard).await?;
        let report = self
            .namespace
            .set_retention_window_in_turn(turn, retention_window_ms)
            .await?;
        drop(guard);
        self.follow_alone();
        Ok(report)
    }

    /// Installs `build`, a build result of either kind. The install checks
    /// its outputs with their HEADs (see
    /// [`NamespaceStore::verify_build`](crate::namespace::store::NamespaceStore::verify_build)),
    /// and publishes its change as one publication of this session's lane
    /// (see [`NamespaceStore::install_in_turn`](crate::namespace::store::NamespaceStore::install_in_turn)).
    /// A build of another namespace returns `invalid_request` from the check
    /// of its outputs, before the session acquires anything.
    pub async fn install(
        &mut self,
        build: crate::Build,
    ) -> crate::Result<UnitReport<crate::InstallTurnOutcome>> {
        let verified = match self.namespace.verify_build(build).await? {
            Ok(verified) => verified,
            Err(refusal) => {
                return Ok(UnitReport::from_store(crate::InstallTurnOutcome::Refused(
                    refusal,
                )))
            }
        };
        let lane = self.publication_lane();
        let mut guard = lane.lock().await;
        let turn = self.lane_turn(&mut guard).await?;
        let report = self.namespace.install_in_turn(turn, &verified).await?;
        drop(guard);
        self.follow_alone();
        Ok(report)
    }
}
