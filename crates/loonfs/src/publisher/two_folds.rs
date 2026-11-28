//! The two folds of an operation that ends with a manifest that has to
//! cover every commit written before it, a namespace deletion or a retention
//! advance: an ordinary fold while commits continue, then a short pause of
//! the commit queue for the fold of what arrived and the last manifest.

use super::{KeptLane, LockedEngine, NamespacePublisher};
use crate::trace::phase_span;
use crate::{CoreError, Error, MaintenanceCancellation, Result};
use loonfs_core::{BudgetPermit, Phase};
use tracing::Instrument;

/// The namespace's fold lock and a fold permit, which an operation with two
/// folds keeps from before its ordinary fold until its pause ends (see
/// [`NamespacePublisher::fold_turn`]).
pub(super) struct FoldTurn<'a> {
    publisher: &'a NamespacePublisher,
    _lock: tokio::sync::MutexGuard<'a, ()>,
    _permit: BudgetPermit<'a>,
}

impl NamespacePublisher {
    /// Takes the namespace's fold lock and then a fold permit, the first
    /// step of a deletion and of a retention advance (format spec, "Deleting
    /// a namespace" and "Advancing the retention floor"). The returned turn
    /// keeps both, so no other fold of the namespace runs until the
    /// operation ends, and commits continue. `stop`, the session's stop,
    /// ends the waits for the lock and the permit with the session's
    /// refusal.
    pub(super) async fn fold_turn(&self, stop: &MaintenanceCancellation) -> Result<FoldTurn<'_>> {
        let core = &self.context.runtime_core;
        let lock = self
            .unless_stopped(
                stop,
                self.turns.fold.lock().instrument(phase_span!(
                    core,
                    Phase::WaitForFoldLock,
                    self.namespace_id
                )),
            )
            .await?;
        let permit = self.fold_permit(stop).await?;
        Ok(FoldTurn {
            publisher: self,
            _lock: lock,
            _permit: permit,
        })
    }
}

impl FoldTurn<'_> {
    /// Folds the tail as an ordinary fold, and then runs `paused` with the
    /// session's publication lane and its commit queue kept, the pause, and
    /// releases the fold lock and the permit at the end.
    ///
    /// The ordinary fold is a publication of the lane like every other fold
    /// (see [`NamespacePublisher::fold_under_turn`]), and commits continue
    /// while it runs. Then the call keeps the lane and locks the engine,
    /// which is the commit queue: the lock waits for the unit in flight,
    /// whose WAL put is then settled, and no commit is written until
    /// `paused` returns. `paused` is the operation's last step in the
    /// session's commit engine, which loads the session's position (exact,
    /// because the call keeps the lane and the commit queue) and checks what
    /// its caller requires, and which folds what arrived during the ordinary
    /// fold with core's `NamespaceStore::fold_while_paused`, which publishes
    /// that fold with the operation's change as one manifest. A deletion
    /// publishes its tombstone after that manifest, and an advance raises
    /// the floor in it. So commits pause only for that fold and the
    /// operation's last manifest.
    ///
    /// An ordinary fold that fails returns its error, and `paused` doesn't
    /// run. A namespace that the ordinary fold doesn't find
    /// (`namespace_not_found`, such as an initializing namespace) has no
    /// tail to fold, so `paused` runs and loads the namespace again with the
    /// lane and the commit queue kept. A session that loses its writer epoch
    /// after the ordinary fold's publication claims at the start of
    /// `paused`, which keeps the lane and the commit queue as a claim
    /// requires.
    pub(super) async fn fold_then_pause<T>(
        self,
        paused: impl AsyncFnOnce(&KeptLane<'_>, &mut LockedEngine<'_>) -> T,
    ) -> Result<T> {
        let publisher = self.publisher;
        match publisher.fold_under_turn().await {
            Ok(_) | Err(Error::Core(CoreError::NamespaceNotFound { .. })) => {}
            Err(error) => return Err(error),
        }
        let lane = publisher.lock_lane().await;
        let mut engine = publisher.lock_engine().await;
        let ended = paused(&lane, &mut engine).await;
        // Wakes the commits that wait at the write stop after the fold of what
        // arrived, whether or not it published, because a woken commit that
        // still finds the stop waits again.
        publisher.fold_published.send_replace(());
        Ok(ended)
    }
}
