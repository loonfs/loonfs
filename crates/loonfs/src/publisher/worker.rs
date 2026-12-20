//! The worker that drains a namespace's queue in admission order, publishes
//! each batch, delivers the results, and paces the publications.

use super::folds::{fold_due, WalTailState};
use super::metrics::PublishOutcome;
use super::queue::{queued_candidates, BatchCandidate, OpenBatch};
use super::session_tasks::WorkerHandle;
use super::{NamespacePublisher, NamespacePublisherState};
use crate::metrics::RESULT_OK;
use crate::publish::CommitCandidate;
use crate::trace::{phase_event, phase_span};
use crate::FoldDue;
use crate::{CoreError, Error, Result};
use loonfs_core::limits::MAX_CONTENTION_ATTEMPTS;
use loonfs_core::publish::{
    is_retryable_wal_publish, stands_without_confirmation, RecordedCommit, TailSource, UnitBasis,
    UnitReport, WalPublishError,
};
use loonfs_core::time::OperationClock;
use loonfs_core::Phase;
use loonfs_types::u64_from_usize;
use std::sync::Arc;
use tokio::sync::oneshot;
use tracing::Instrument;

impl NamespacePublisher {
    /// Makes sure a worker owns this publisher's queue.
    ///
    /// Callers keep the state lock locked, so admitting work and installing the
    /// task that owns it is atomic: no second worker takes the same queue,
    /// and a shutdown drain that finds no worker cannot miss work an
    /// admission is about to queue.
    pub(super) fn spawn_worker_if_idle(&self, state: &mut NamespacePublisherState) {
        if state.worker.as_ref().is_some_and(WorkerHandle::is_running) {
            return;
        }
        let publisher = self.clone();
        state.worker = Some(self.spawn_worker(async move {
            publisher.run_worker().await;
        }));
    }

    /// Drains the queue in admission order, then exits.
    ///
    /// The worker contains a panic in each unit it takes (see
    /// [`Self::contain_panic`]), returns `outcome_unknown` to every caller of
    /// that unit, and goes on to the next unit.
    pub(super) async fn run_worker(self) {
        loop {
            let collect_started = self.context.runtime_core.timer().monotonic_now_ms();
            let queue_depth_start = queued_candidates(&self.lock_state());
            if self.clear_worker_if_idle() {
                self.forget_if_ended();
                return;
            }
            // Do not add a separate batching delay. A request for an idle namespace
            // publishes immediately; requests that queue during a publish or its
            // pacing interval form the next batch.
            self.await_publish_slot().await;
            // Queue ownership and admission remain intact while another
            // namespace uses the shared publication slots. No engine is kept.
            let publication = self.context.admission.publication_permit().await;
            let batch = self.take_next_batch();
            // Subscribed before the publish, so a fold that publishes
            // after the engine refuses commits at the write stop still
            // wakes the wait below.
            let fold_published = self.fold_published.subscribe();
            self.context
                .runtime_core
                .instruments()
                .publisher
                .batch(batch.candidates.len());
            phase_event!(
                self.context.runtime_core,
                Phase::BatchCollect,
                self.namespace_id,
                tracing::Level::INFO,
                batch_size = u64_from_usize(batch.candidates.len()),
                queue_depth_start = u64_from_usize(queue_depth_start),
                queue_depth_end = u64_from_usize(batch.candidates.len()),
                collect_ms = self.elapsed_ms_since(collect_started)
            );
            let OpenBatch {
                candidates,
                wal_record_bytes_upper_bound,
                inline_content_bytes,
            } = batch;
            let requests = candidates
                .iter()
                .map(|candidate| candidate.admission_no)
                .collect::<Vec<_>>();
            let returned = match self
                .contain_panic("publish", self.publish_taken_batch(candidates))
                .await
            {
                Some(returned) => returned,
                None => {
                    self.fail_panicked_commits(requests);
                    Vec::new()
                }
            };
            drop(publication);
            if !returned.is_empty() {
                let returned = OpenBatch {
                    candidates: returned,
                    wal_record_bytes_upper_bound,
                    inline_content_bytes,
                };
                // A commit behind one that the engine refused at the write
                // stop would be refused too, so they all wait. When the wait
                // passes, only a commit with a write-stop reason is refused,
                // and the others are published next. When no commit was
                // refused at the write stop, the commits are the next batch.
                if returned
                    .candidates
                    .iter()
                    .any(|candidate| candidate.write_stop_reason.is_some())
                {
                    self.wait_at_write_stop(returned, fold_published).await;
                } else {
                    self.queue_at_front(returned);
                }
            }
        }
    }

    /// Clears the session's worker when the queue is empty, and returns
    /// whether the queue was empty.
    ///
    /// The worker clears the session's worker under the same state lock as
    /// its check of the queue, so an admission that races with the check
    /// either queued its commit before the check, and this worker publishes
    /// the commit, or sees no worker and starts one. The worker checks before
    /// it waits for a publication permit, so while the session's state has no
    /// worker, the worker task has no publication permit.
    fn clear_worker_if_idle(&self) -> bool {
        let mut state = self.lock_state();
        if !state.queue.is_empty() {
            return false;
        }
        state.worker = None;
        true
    }

    /// Takes the next batch, from a queue that the worker found not empty.
    pub(super) fn take_next_batch(&self) -> OpenBatch {
        let mut state = self.lock_state();
        // Only the worker removes batches from the queue (here and in
        // `end_write_stop_wait`), so the queue that it found not empty still
        // has a batch.
        let batch = state
            .queue
            .pop_front()
            .expect("a queue that the worker found not empty should still have a batch");
        self.reserve_next_publish_slot(&mut state);
        let change = self.count_queued(&mut state);
        drop(state);
        self.report_queued(change);
        batch
    }

    /// Puts `batch`, the commits that the worker took and that a full WAL
    /// object left out, back at the front of the queue, so the worker takes
    /// them as its next batch, ahead of every commit that arrived after them.
    fn queue_at_front(&self, batch: OpenBatch) {
        let change = {
            let mut state = self.lock_state();
            state.queue.push_front(batch);
            self.count_queued(&mut state)
        };
        self.report_queued(change);
    }

    /// Returns `outcome_unknown` to every caller that still waits for one of
    /// `requests`, the commits of a batch whose publication panicked.
    ///
    /// A caller can retry with the same commit ID, and LoonFS returns the
    /// original result from the durable receipt. (A panic in one commit's preparation doesn't
    /// reach the worker, because the core fails only that commit, before the
    /// WAL put.)
    fn fail_panicked_commits(&self, requests: Vec<u64>) {
        let waiters = {
            let mut state = self.lock_state();
            requests
                .into_iter()
                .filter_map(|request| state.in_flight.remove(&request))
                .collect::<Vec<_>>()
        };
        for waiter in waiters {
            let _ = waiter.send(panicked_outcome());
        }
    }

    /// Publishes one batch and delivers each result, except to the commits
    /// that go back to the queue (see `attempt_steps`): the new commits that
    /// the engine refused at the write stop, and the commits that the
    /// batch's full WAL object left out, with the retryable commits behind
    /// them.
    ///
    /// Returns those commits in arrival order, to go back to the front of
    /// the queue.
    pub(super) async fn publish_taken_batch(
        &self,
        candidates: Vec<BatchCandidate>,
    ) -> Vec<BatchCandidate> {
        let selected_at = self.context.runtime_core.timer().monotonic_now_ms();
        for candidate in &candidates {
            phase_event!(
                self.context.runtime_core,
                Phase::WaitForBatch,
                self.namespace_id,
                tracing::Level::DEBUG,
                result = RESULT_OK,
                wait_ms = elapsed_ms_from(candidate.enqueued_at, selected_at)
            );
        }
        let queued: Vec<_> = candidates
            .iter()
            .map(|candidate| (candidate.enqueued_at, candidate.write_stop_wait_recorded))
            .collect();
        let (requests, candidates): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .map(|candidate| (candidate.admission_no, candidate.candidate))
            .unzip();

        let publish_span = phase_span!(
            self.context.runtime_core,
            Phase::BatchPublish,
            self.namespace_id,
            batch_size = u64_from_usize(candidates.len()),
            result = tracing::field::Empty,
            retry_count = tracing::field::Empty,
        );
        let (outcomes, retry_count) = self
            .publish_attempts(candidates)
            .instrument(publish_span.clone())
            .await;
        let (returned, delivered_requests, delivered) =
            split_returned_commits(requests, outcomes, &queued);
        // A commit that goes back to the queue has no result yet, so the
        // label comes from the delivered results.
        publish_span.record("result", batch_result_label(&delivered).as_str());
        publish_span.record("retry_count", retry_count);
        drop(publish_span);
        self.deliver_batch_results(delivered_requests, delivered, selected_at);
        returned
    }

    /// Publishes through the publisher-owned engine: one namespace, one
    /// engine, one writer session, for the publisher's whole life.
    ///
    /// A batch that sends no put from the session's kept position, such as
    /// one whose commits were all refused, is confirmed by the session's check
    /// before its results are returned (see [`Self::run_confirmed`]), so a
    /// session that another writer displaced returns `writer_fenced` for the
    /// batch's requests instead of refusals computed from a replaced manifest.
    /// A result that stands without confirmation (see
    /// [`stands_without_confirmation`]) is final: a second run publishes only
    /// the other candidates, and a check that fails replaces only their
    /// results, so a commit whose preparation panicked is never prepared again.
    pub(super) async fn publish_through_engine(
        &self,
        candidates: &[CommitCandidate],
        clock: &OperationClock,
    ) -> Vec<std::result::Result<RecordedCommit, CoreError>> {
        // The runs share the results, and no run keeps them locked across an
        // await.
        let results = &std::sync::Mutex::new(Vec::new());
        let lock = || {
            results
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        };
        let confirmed = self
            .run_confirmed(|| async move {
                let pending: Vec<usize> = {
                    let results = lock();
                    if results.is_empty() {
                        (0..candidates.len()).collect()
                    } else {
                        (0..results.len())
                            .filter(|index| !stands_without_confirmation(&results[*index]))
                            .collect()
                    }
                };
                let (published, basis) = if pending.len() == candidates.len() {
                    self.publish_once(candidates, clock).await
                } else {
                    let retried: Vec<_> = pending
                        .iter()
                        .map(|index| candidates[*index].clone())
                        .collect();
                    self.publish_once(&retried, clock).await
                };
                assert_eq!(
                    published.len(),
                    pending.len(),
                    "the engine should return one result per candidate"
                );
                let mut results = lock();
                if pending.len() == candidates.len() {
                    *results = published;
                } else {
                    for (index, result) in pending.into_iter().zip(published) {
                        results[index] = result;
                    }
                }
                Ok::<_, CoreError>(UnitReport { value: (), basis })
            })
            .await;
        let mut results = std::mem::take(&mut *lock());
        if let Err(error) = confirmed {
            for result in results
                .iter_mut()
                .filter(|result| !stands_without_confirmation(result))
            {
                *result = Err(error.clone());
            }
        }
        results
    }

    /// Publishes `candidates` through the engine once, records each
    /// preparation panic in the results and the publication (see
    /// [`Self::record_publication`]), and returns the results with what they
    /// rest on.
    async fn publish_once(
        &self,
        candidates: &[CommitCandidate],
        clock: &OperationClock,
    ) -> (
        Vec<std::result::Result<RecordedCommit, CoreError>>,
        UnitBasis,
    ) {
        let mut engine = self.lock_engine().await;
        // Boxing erases the engine's deeply nested publish future.
        // Without it, callers awaiting a put or commit (CLI, server,
        // embedding crates) exceed rustc's type-recursion depth.
        let publish = Box::pin(engine.publish_batch(candidates, clock)).await;
        let fold_start = self.record_publication(&publish);
        // The engine's release drops the cached head, which a read may have
        // cached below the put, before any caller hears the outcome (see
        // `NamespacePublisher::release_engine`).
        drop(engine);
        if let Some(start) = fold_start {
            let _ = start.send(());
        }
        // The core contains a panic in one commit's preparation and returns
        // it as that commit's result, and no later attempt prepares the
        // commit again, so each panic is recorded here once.
        for result in &publish.results {
            if let Err(CoreError::CommitPreparationPanicked(panic)) = result {
                self.record_panic("commit_preparation", panic);
            }
        }
        (publish.results, publish.basis)
    }

    /// Records the newest commit that `publish` wrote, and starts a fold
    /// when a fold of the tail it left is due (see [`fold_due`]) or a commit
    /// reached the write stop. The caller sends the returned start once it
    /// releases the engine.
    pub(super) fn record_publication(
        &self,
        publish: &loonfs_core::publish::NamespaceCommitEnginePublishOutcome,
    ) -> Option<oneshot::Sender<()>> {
        if publish
            .wal_tail
            .is_some_and(|tail| tail.source == TailSource::Store)
        {
            self.context
                .runtime_core
                .instruments()
                .publisher
                .tail_replay();
        }
        let write_stopped = publish
            .results
            .iter()
            .any(|result| result.as_ref().err().is_some_and(is_maintenance_required));
        let core = &self.context.runtime_core;
        let fold_start = if publish.wal_tail.is_some_and(|tail| {
            fold_due(
                core,
                core.session_fold_at_wal_objects().get(),
                &WalTailState::from(&tail),
                core.now_ms(),
            ) == FoldDue::Now
        }) || write_stopped
        {
            self.start_fold()
        } else {
            None
        };
        if let Some(committed_seq) = publish.published_seq {
            let mut state = self.lock_state();
            state.last_published_seq = Some(
                state
                    .last_published_seq
                    .map_or(committed_seq, |last_seq| last_seq.max(committed_seq)),
            );
        }
        fold_start
    }

    pub(super) fn deliver_batch_results(
        &self,
        requests: Vec<u64>,
        results: Vec<Result<RecordedCommit>>,
        selected_at: u64,
    ) {
        let mut deliveries = Vec::new();
        let mut wait_traces = Vec::new();
        {
            let mut state = self.lock_state();
            // Nothing queued behind this publish means no load to batch, and the
            // next request may return these results: it publishes at once.
            if state.queue.is_empty() {
                state.last_publish = None;
            }
            assert_eq!(
                results.len(),
                requests.len(),
                "a publisher batch should return one result per candidate"
            );
            assert!(
                !results
                    .iter()
                    .any(|result| matches!(result, Err(Error::Core(CoreError::WalObjectFull)))),
                "a commit that a full WAL object left out should go back to the queue"
            );
            for (request, result) in requests.into_iter().zip(results) {
                wait_traces.push((result_label(&result), self.elapsed_ms_since(selected_at)));
                if let Some(waiter) = state.in_flight.remove(&request) {
                    deliveries.push((waiter, result));
                }
            }
        }

        for (outcome, wait_ms) in wait_traces {
            self.context
                .runtime_core
                .instruments()
                .publisher
                .publish(outcome);
            phase_event!(
                self.context.runtime_core,
                Phase::WaitForResult,
                self.namespace_id,
                tracing::Level::DEBUG,
                result = outcome.as_str(),
                wait_ms
            );
        }

        for (waiter, result) in deliveries {
            let _ = waiter.send(result);
        }
    }

    /// Waits until the namespace may start another WAL put.
    pub(super) async fn await_publish_slot(&self) {
        let interval_ms = self.context.runtime_core.config().min_publish_interval_ms;
        loop {
            let Some(last_publish) = self.lock_state().last_publish.clone() else {
                break;
            };
            let remaining_ms = interval_ms.saturating_sub(last_publish.age_ms());
            if remaining_ms == 0 {
                break;
            }
            sleep_ms(remaining_ms).await;
        }
    }

    pub(super) async fn claim_publish_slot(&self) {
        self.await_publish_slot().await;
        self.reserve_next_publish_slot(&mut self.lock_state());
    }

    pub(super) fn reserve_next_publish_slot(&self, state: &mut NamespacePublisherState) {
        state.last_publish = Some(self.context.runtime_core.observation());
    }

    /// Publishes `candidates` through the engine, and again for the ones
    /// whose result is retryable, for at most `MAX_CONTENTION_ATTEMPTS`
    /// attempts. Returns each candidate's outcome, in the order of
    /// `candidates`, and the number of retries.
    ///
    /// A candidate that the engine refused at the write stop or left out of
    /// a full WAL object goes back to the queue, and so does a retryable
    /// candidate behind one that a full WAL object left out (see
    /// `attempt_steps`). A wait at the write stop can end with no new
    /// manifest, when the session's fold fails, so the candidate keeps its
    /// loaded rows.
    async fn publish_attempts(&self, candidates: Vec<CommitCandidate>) -> (Vec<TakenOutcome>, u64) {
        if self.context.writer.upgrade().is_none() {
            let error = Error::from(CoreError::ShuttingDown);
            let outcomes = candidates
                .iter()
                .map(|_| TakenOutcome::Deliver(Err(error.clone())))
                .collect();
            return (outcomes, 0);
        }
        // The batch's retries share one clock. A retry that read the wall
        // clock again would count the earlier waiting twice.
        let clock = OperationClock::start(
            self.context.runtime_core.now_ms(),
            Arc::clone(self.context.runtime_core.timer()),
        );
        let mut outcomes: Vec<Option<TakenOutcome>> = candidates.iter().map(|_| None).collect();
        let mut pending: Vec<_> = candidates.into_iter().enumerate().collect();
        let mut retry_count = 0_u64;
        for attempt in 0..MAX_CONTENTION_ATTEMPTS {
            let (indices, candidates): (Vec<_>, Vec<_>) =
                std::mem::take(&mut pending).into_iter().unzip();
            let observed = match self.context.writer.upgrade() {
                Some(_writer) => self.publish_through_engine(&candidates, &clock).await,
                None => candidates
                    .iter()
                    .map(|_| Err(CoreError::ShuttingDown))
                    .collect(),
            };
            let last = attempt + 1 == MAX_CONTENTION_ATTEMPTS;
            let steps = attempt_steps(&observed);
            for (((index, candidate), result), step) in
                indices.into_iter().zip(candidates).zip(observed).zip(steps)
            {
                let outcome = match step {
                    AttemptStep::Retry if !last => {
                        pending.push((index, candidate));
                        continue;
                    }
                    AttemptStep::Retry | AttemptStep::Deliver => {
                        TakenOutcome::Deliver(result.map_err(Error::from))
                    }
                    AttemptStep::QueueAgain => TakenOutcome::QueueAgain {
                        write_stop_reason: match result {
                            Err(CoreError::MaintenanceRequired { reason, .. }) => Some(reason),
                            _ => None,
                        },
                        candidate,
                    },
                };
                outcomes[index] = Some(outcome);
            }
            if pending.is_empty() {
                break;
            }
            retry_count += 1;
            self.claim_publish_slot().await;
        }
        let outcomes = outcomes
            .into_iter()
            .map(|outcome| outcome.expect("each candidate should receive a publication outcome"))
            .collect();
        (outcomes, retry_count)
    }
}

/// What happens to one commit that the worker took, once its batch's
/// attempts end.
#[allow(
    clippy::large_enum_variant,
    reason = "one value per taken commit, moved once into the queue or to delivery, so boxing \
              would add an allocation per commit and save nothing"
)]
enum TakenOutcome {
    /// The commit's result goes to its caller.
    Deliver(Result<RecordedCommit>),
    /// The commit goes back to the queue, because the engine refused it at
    /// the write stop (with `write_stop_reason`), or a full WAL object left
    /// it out or left out a commit ahead of it.
    QueueAgain {
        candidate: CommitCandidate,
        write_stop_reason: Option<String>,
    },
}

/// What the worker does with one commit after one attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttemptStep {
    /// The result goes to the commit's caller.
    Deliver,
    /// The commit is published again in the next attempt.
    Retry,
    /// The commit goes back to the queue.
    QueueAgain,
}

/// Returns the step for each result of one attempt, in the order of
/// `observed`, which is the commits' arrival order. A commit that the engine
/// refused at the write stop or left out of a full WAL object goes back to
/// the queue, a retryable result (see [`is_retryable_wal_publish`]) is
/// published again, and every other result goes to the caller.
///
/// A retryable commit behind the first one that a full WAL object left out
/// goes back to the queue too, in its place, because a retry would plan it
/// ahead of the commit in front of it.
fn attempt_steps<T>(observed: &[std::result::Result<T, CoreError>]) -> Vec<AttemptStep> {
    let mut behind_full = false;
    observed
        .iter()
        .map(|result| {
            let error = result.as_ref().err();
            behind_full |= error.is_some_and(|error| matches!(error, CoreError::WalObjectFull));
            if error.is_some_and(returns_to_queue) {
                AttemptStep::QueueAgain
            } else if is_retryable_wal_publish(result) {
                if behind_full {
                    AttemptStep::QueueAgain
                } else {
                    AttemptStep::Retry
                }
            } else {
                AttemptStep::Deliver
            }
        })
        .collect()
}

/// Splits the outcomes of a published batch into the commits that go back to
/// the queue, in arrival order, and the requests and results of the others,
/// which go to their callers.
fn split_returned_commits(
    requests: Vec<u64>,
    outcomes: Vec<TakenOutcome>,
    queued: &[(u64, bool)],
) -> (Vec<BatchCandidate>, Vec<u64>, Vec<Result<RecordedCommit>>) {
    let mut returned = Vec::new();
    let (mut delivered_requests, mut delivered) = (Vec::new(), Vec::new());
    for ((request, outcome), &(enqueued_at, write_stop_wait_recorded)) in
        requests.into_iter().zip(outcomes).zip(queued)
    {
        match outcome {
            TakenOutcome::Deliver(result) => {
                delivered_requests.push(request);
                delivered.push(result);
            }
            TakenOutcome::QueueAgain {
                candidate,
                write_stop_reason,
            } => returned.push(BatchCandidate {
                admission_no: request,
                candidate,
                enqueued_at,
                write_stop_wait_recorded,
                write_stop_reason,
            }),
        }
    }
    (returned, delivered_requests, delivered)
}

/// Returns the result that every caller of a unit of work receives when the
/// unit panics. The unit may have stopped after its put, so the outcome is
/// unknown.
fn panicked_outcome<T>() -> Result<T> {
    Err(CoreError::WalPublish(WalPublishError::OutcomeUnknown(
        "the publisher's work panicked before it reported an outcome".to_owned(),
    ))
    .into())
}

/// Returns whether `error` is core's refusal of a commit at the write stop.
fn is_maintenance_required(error: &CoreError) -> bool {
    matches!(error, CoreError::MaintenanceRequired { .. })
}

/// Returns whether a commit whose result is `error` goes back to the queue
/// because of that error, which happens when the engine refused the commit
/// at the write stop or left it out of its batch's full WAL object.
fn returns_to_queue(error: &CoreError) -> bool {
    is_maintenance_required(error) || matches!(error, CoreError::WalObjectFull)
}

fn result_label<T, E>(result: &std::result::Result<T, E>) -> PublishOutcome {
    if result.is_ok() {
        PublishOutcome::Ok
    } else {
        PublishOutcome::Error
    }
}

fn batch_result_label(results: &[Result<RecordedCommit>]) -> PublishOutcome {
    if results.iter().all(Result::is_ok) {
        PublishOutcome::Ok
    } else {
        PublishOutcome::Error
    }
}

pub(super) fn elapsed_ms_from(start: u64, end: u64) -> u64 {
    end.saturating_sub(start)
}

#[allow(
    clippy::disallowed_methods,
    reason = "the publication pacing and the write-stop wait decide when a request publishes \
              or returns, not whether a publication is valid"
)]
pub(crate) async fn sleep_ms(delay_ms: u64) {
    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::{ManifestNo, NamespaceId};

    /// Checks that a retryable commit behind the first commit that a full
    /// WAL object left out goes back to the queue with it, that a retryable
    /// commit ahead of it is published again, and that a final result
    /// behind it goes to its caller.
    #[test]
    fn a_retryable_commit_behind_a_full_wal_object_goes_back_to_the_queue() {
        let replaced = || CoreError::ManifestReplaced {
            namespace_id: NamespaceId::parse("demo").expect("namespace id"),
            replaced_manifest_no: ManifestNo(1),
            current_manifest_no: ManifestNo(2),
        };
        let observed = [
            Err(replaced()),
            Ok(()),
            Err(CoreError::WalObjectFull),
            Err(replaced()),
            Err(CoreError::PathNotFound("/missing".to_owned())),
        ];
        assert_eq!(
            attempt_steps(&observed),
            [
                AttemptStep::Retry,
                AttemptStep::Deliver,
                AttemptStep::QueueAgain,
                AttemptStep::QueueAgain,
                AttemptStep::Deliver,
            ]
        );
    }
}
