//! The wait of a namespace's queue at the write stop, for the session's fold.

use super::queue::OpenBatch;
use super::session_tasks::wait_for_exit;
use super::worker::{elapsed_ms_from, sleep_ms};
use super::NamespacePublisher;
use crate::{CoreError, Error};
use loonfs_types::u64_from_usize;
use tokio::sync::watch;

impl NamespacePublisher {
    /// Keeps the commits that the engine refused at the write stop at the
    /// front of the queue, and waits until a fold of this session publishes,
    /// the fold task exits, or the oldest of the commits reaches the
    /// write-stop wait.
    ///
    /// A fold that fails, or finds its tail already folded, publishes
    /// nothing, so the fold task's exit also ends the wait. The worker then
    /// publishes the queue again, and a refusal at the write stop starts the
    /// next fold.
    pub(super) async fn wait_at_write_stop(
        &self,
        waiting: OpenBatch,
        mut fold_published: watch::Receiver<()>,
    ) {
        let oldest_enqueued_at = waiting.candidates[0].enqueued_at;
        let (fold_task, change) = {
            let mut state = self.lock_state();
            state.queue.push_front(waiting);
            let change = self.count_queued(&mut state);
            (
                state.fold.as_ref().map(|fold| fold.liveness.clone()),
                change,
            )
        };
        self.report_queued(change);
        let started_at_ms = self.context.runtime_core.timer().monotonic_now_ms();
        let remaining_ms = oldest_enqueued_at
            .saturating_add(self.context.admission.write_stop_wait_budget_ms())
            .saturating_sub(started_at_ms);
        let woken = tokio::select! {
            changed = fold_published.changed() => changed.is_ok(),
            () = wait_for_fold_task_exit(fold_task) => false,
            () = sleep_ms(remaining_ms) => false,
        };
        self.context
            .runtime_core
            .instruments()
            .publisher
            .write_stop_wait_duration(self.elapsed_ms_since(started_at_ms));
        // A fold that published since the publish freed room, so a stop that
        // the engine found before it is no reason to refuse a commit, even
        // when the wait ended at its deadline.
        let published = woken || fold_published.has_changed().unwrap_or(false);
        self.end_write_stop_wait(published);
    }

    /// Records each queued commit that waited at the write stop for the first
    /// time, and returns `maintenance_required` to each commit that the
    /// engine refused at the write stop and that has waited for the whole
    /// write-stop wait, measured from when it entered the queue.
    ///
    /// A commit queued behind those publishes next, so the engine examines
    /// it before it can be refused. When a fold `published` after the
    /// engine's refusals, no commit is refused: the worker publishes them
    /// again, and the engine examines them against the fold's manifest.
    pub(super) fn end_write_stop_wait(&self, published: bool) {
        let budget_ms = self.context.admission.write_stop_wait_budget_ms();
        let now_ms = self.context.runtime_core.timer().monotonic_now_ms();
        let mut first_waits = 0;
        let mut refused = Vec::new();
        let mut reasons = Vec::new();
        let change = {
            let mut state = self.lock_state();
            for batch in &mut state.queue {
                batch.candidates.retain_mut(|candidate| {
                    if !candidate.write_stop_wait_recorded {
                        candidate.write_stop_wait_recorded = true;
                        first_waits += 1;
                    }
                    let past = elapsed_ms_from(candidate.enqueued_at, now_ms) >= budget_ms;
                    match &candidate.write_stop_reason {
                        Some(reason) if past && !published => {
                            refused.push(candidate.request.clone());
                            reasons.push(reason.clone());
                            false
                        }
                        _ => true,
                    }
                });
            }
            state.queue.retain(|batch| !batch.candidates.is_empty());
            self.count_queued(&mut state)
        };
        self.report_queued(change);
        let instruments = self.context.runtime_core.instruments();
        instruments
            .publisher
            .write_stop_wait(u64_from_usize(first_waits));
        if refused.is_empty() {
            return;
        }
        instruments
            .publisher
            .write_stop_refusal(u64_from_usize(refused.len()));
        let results = reasons
            .into_iter()
            .map(|reason| {
                Err(Error::Core(CoreError::MaintenanceRequired {
                    namespace_id: self.namespace_id.clone(),
                    reason: format!("the write-stop wait of {budget_ms} ms passed: {reason}"),
                }))
            })
            .collect();
        self.deliver_batch_results(refused, results, now_ms);
    }
}

/// Waits until the fold task that `liveness` reports on exits, and returns at
/// once when the session has no fold task.
async fn wait_for_fold_task_exit(liveness: Option<watch::Receiver<bool>>) {
    if let Some(liveness) = liveness {
        wait_for_exit(liveness).await;
    }
}
