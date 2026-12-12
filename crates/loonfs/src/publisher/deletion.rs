//! A namespace deletion through the namespace's writer session, which runs
//! in its caller's task as admitted maintenance.

use super::NamespacePublisher;
use crate::{CoreError, DeleteNamespaceOptions, DeleteNamespaceResponse, Error, Result};
use loonfs_core::Administrator;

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
    /// pause). Under the pause it checks the expected head against the
    /// session's position, folds the tail, and publishes the tombstone (see
    /// [`NamespaceCommitEngine::delete_namespace`](loonfs_core::publish::NamespaceCommitEngine::delete_namespace)).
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
            let _turn = self.fold_turn().await?;
            let mut lane = self.lock_lane().await;
            let mut engine = self.lock_engine().await;
            let deleted = engine
                .delete_namespace(&mut lane, administrator, options)
                .await;
            // Wakes the commits that wait at the write stop, whether or not
            // the deletion's fold published, because a woken commit that
            // still finds the stop waits again.
            self.fold_published.send_replace(());
            Ok(deleted)
        })
        .await
        .and_then(|deleted| deleted.map_err(Error::from))
    }
}
