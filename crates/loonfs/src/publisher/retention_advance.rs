//! A retention floor advance through the namespace's writer session, which
//! runs in its caller's task as admitted maintenance.

use super::NamespacePublisher;
use crate::{CommitSeq, CoreError, Error, Result};
use loonfs_core::control::LoadedManifest;
use loonfs_core::publish::{UnitBasis, UnitReport};

impl NamespacePublisher {
    /// Raises the retention floor to `target`, planned from `planned`,
    /// through the session's own commit engine, so the floor is recorded in
    /// a manifest of the session (format spec, "Advancing the retention
    /// floor").
    ///
    /// The advance takes the namespace's fold lock and a fold permit (see
    /// [`Self::fold_turn`]), and then checks that every segment of `planned`
    /// exists, so a fold of the namespace waits for the check, and commits
    /// don't. When the session's position already has a floor at or above
    /// `target` once the advance has the lock, such as after another advance
    /// that this one waited for, the advance sends no segment request and
    /// writes nothing, and returns that floor once the session's check
    /// confirms the position (see [`Self::run_confirmed`]). Otherwise it
    /// folds the tail as an ordinary fold while commits continue, and then,
    /// with the session's publication lane and its commit queue kept, folds
    /// what arrived and publishes the advance's manifest, whose floor is the
    /// higher of the old floor and `target` (see `FoldTurn::fold_then_pause`
    /// and
    /// [`NamespaceCommitEngine::raise_retention_floor`](loonfs_core::publish::NamespaceCommitEngine::raise_retention_floor)).
    /// So a commit acknowledged before the pause, such as a restore that was
    /// validated against the old floor, is in that manifest, and a commit
    /// that is still queued at the pause is validated against the new floor.
    ///
    /// An advance that publishes nothing, because nothing arrived and the
    /// floor is already at or above `target`, returns the floor of the
    /// session's newest published manifest, which the session's check
    /// confirms first.
    pub(super) async fn advance_retention_floor(
        &self,
        planned: &LoadedManifest,
        target: CommitSeq,
    ) -> Result<CommitSeq> {
        let Some(_writer) = self.context.writer.upgrade() else {
            return Err(CoreError::ShuttingDown.into());
        };
        let stop = &self.stop;
        let namespace = self
            .context
            .runtime_core
            .namespace_store(&self.namespace_id);
        let namespace = &namespace;
        self.run_confirmed(move || async move {
            let turn = self.fold_turn(stop).await?;
            if let Some(position) = self.current_position() {
                let retention_floor_seq = position.retention_floor_seq();
                if retention_floor_seq >= target {
                    return Ok(UnitReport {
                        value: Ok(retention_floor_seq),
                        basis: UnitBasis::Session {
                            writer_epoch: position.read_basis().head().writer_epoch,
                        },
                    });
                }
            }
            namespace.verify_planned_segments(planned).await?;
            turn.fold_then_pause(async move |lane, engine| {
                engine.raise_retention_floor(lane, target).await
            })
            .await
        })
        .await
        .and_then(|raised| raised.map_err(Error::from))
    }
}
