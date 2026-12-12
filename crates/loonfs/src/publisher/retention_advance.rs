//! A retention floor advance through the namespace's writer session, which
//! runs in its caller's task as admitted maintenance.

use super::{FoldWhen, NamespacePublisher};
use crate::{CommitSeq, CoreError, FoldWalOutcome, Result};
use loonfs_core::control::LoadedManifest;
use loonfs_core::publish::{UnitBasis, UnitReport, WriterSessionStatus};

impl NamespacePublisher {
    /// Raises the retention floor to `target`, planned from `planned`,
    /// through the session's own commit engine, so the floor is recorded in
    /// a manifest of the session (format spec, "Advancing the retention
    /// floor").
    ///
    /// The advance takes the namespace's fold lock and a fold permit (see
    /// [`Self::fold_turn`]), and then checks that every segment of `planned`
    /// exists, so a fold of the namespace waits for the check, and commits
    /// don't. When the session's newest published manifest already has a
    /// floor at or above `target` once the advance has the lock, such as
    /// after another advance that this one waited for, the advance sends no
    /// segment request and writes nothing, and returns that floor once the
    /// session's check confirms the position (see [`Self::run_confirmed`]).
    /// Otherwise it raises the floor that the session validates its commits
    /// against (see `FoldTurn::raise_retention_floor`), which waits for the
    /// commit in flight, and then folds (see [`Self::fold_under_turn`]),
    /// which publishes the higher of the old floor and `target` in the
    /// fold's manifest while commits continue. So a commit acknowledged
    /// before the raise, such as a restore that was validated against the
    /// old floor, is in that manifest, and a commit validated after it is
    /// validated against the new floor.
    ///
    /// The advance returns the floor of the manifest that its fold
    /// published, even when the session ended after the put, and the fold's
    /// error when the fold failed. A fold that failed for a known reason
    /// leaves the session's floor raised, so commits are still validated
    /// against it, and the session's next fold publishes it.
    pub(super) async fn advance_retention_floor(
        &self,
        planned: &LoadedManifest,
        target: CommitSeq,
    ) -> Result<CommitSeq> {
        let Some(_writer) = self.context.writer.upgrade() else {
            return Err(CoreError::ShuttingDown.into());
        };
        let namespace = self
            .context
            .runtime_core
            .namespace_store(&self.namespace_id);
        let namespace = &namespace;
        self.run_confirmed(move || async move {
            let turn = self.fold_turn().await?;
            // The session's newest published manifest is the manifest that
            // its position follows, so its floor is the position's floor,
            // read without a request.
            let reached = match &*self.lane.session_status().lock() {
                WriterSessionStatus::Acquired { published, .. } => {
                    let retention_floor_seq = published.manifest().retention_floor_seq();
                    (retention_floor_seq >= target).then_some(retention_floor_seq)
                }
                _ => None,
            };
            if let Some(retention_floor_seq) = reached {
                return Ok(UnitReport {
                    value: retention_floor_seq,
                    basis: UnitBasis::Session,
                });
            }
            namespace.verify_planned_segments(planned).await?;
            turn.raise_retention_floor(target).await?;
            let folded = self.fold_under_turn(FoldWhen::Always).await?;
            Ok(UnitReport {
                value: folded.current.manifest().retention_floor_seq(),
                basis: match folded.response.outcome {
                    FoldWalOutcome::Published => UnitBasis::Store,
                    FoldWalOutcome::AlreadyCurrent => UnitBasis::Session,
                },
            })
        })
        .await
    }
}
