//! A namespace deletion through the namespace's writer session, which runs
//! in its caller's task as admitted maintenance.

use super::folds::Paused;
use super::position::PositionLocks;
use super::{FoldWhen, NamespacePublisher};
use crate::{CoreError, DeleteNamespaceOptions, DeleteNamespaceResponse, Error, Result};
use loonfs_core::publish::UnitReport;
use loonfs_core::time::OperationClock;
use loonfs_core::Administrator;
use std::sync::Arc;

impl NamespacePublisher {
    /// Deletes the namespace through the session's own commit engine, so
    /// the session epoch and fencing that govern this namespace's
    /// publications govern its tombstone too (format spec, "Deleting a
    /// namespace").
    ///
    /// The deletion takes the namespace's fold lock and a fold permit (see
    /// [`Self::fold_turn`]), and then keeps the session's publication lane
    /// and locks the engine, which is the commit queue, so it waits for the
    /// unit in flight, and no commit is written until the deletion ends (the
    /// pause, see [`FoldTurn::pause`](super::folds::FoldTurn::pause)). Under
    /// the pause it checks the expected head against the session's position
    /// (see
    /// [`NamespaceCommitEngine::start_deletion`](loonfs_core::publish::NamespaceCommitEngine::start_deletion)),
    /// folds the tail with the fold that every fold of the session runs (see
    /// [`Self::fold_under_turn`]), which wakes the commits that wait at the
    /// write stop once it publishes, and publishes the tombstone (see
    /// [`NamespaceCommitEngine::publish_tombstone`](loonfs_core::publish::NamespaceCommitEngine::publish_tombstone)).
    /// So a commit acknowledged before the pause is covered by the
    /// tombstone, or, with an expected head, moves the head, so the deletion
    /// returns `stale_head`. A commit that is still queued at the pause
    /// starts after the tombstone and returns `namespace_deleted`.
    ///
    /// A deletion whose expected head doesn't match the session's kept
    /// position sends no put, so the session's check confirms the position
    /// before the deletion returns the refusal (see [`Self::run_confirmed`]),
    /// and a session that another writer displaced returns `writer_fenced`.
    ///
    /// The tombstone ends the session, whichever unit of the session
    /// publishes or finds it (see [`Self::record_session_end`]).
    pub(super) async fn delete_namespace(
        &self,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
    ) -> Result<DeleteNamespaceResponse> {
        let Some(_writer) = self.context.writer.upgrade() else {
            return Err(CoreError::ShuttingDown.into());
        };
        self.run_confirmed(move || async move {
            let turn = self.fold_turn().await?;
            let mut paused = turn.pause().await;
            let core = &self.context.runtime_core;
            let clock = OperationClock::start(core.now_ms(), Arc::clone(core.timer()));
            let started = paused
                .engine
                .start_deletion(administrator, options, &clock)
                .await;
            if let Err(refused) = started.value {
                return Ok(UnitReport {
                    value: Err(refused.into()),
                    basis: started.basis,
                });
            }
            self.fold_under_turn(FoldWhen::Always, PositionLocks::Paused(&mut paused))
                .await?;
            let Paused {
                mut lane,
                mut engine,
            } = paused;
            let deleted = engine.publish_tombstone(&mut lane, &clock).await;
            Ok(UnitReport::from_store(deleted.map_err(Error::from)))
        })
        .await
        .and_then(|deleted| deleted)
    }
}
