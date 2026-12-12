//! Submission and admission: the candidates that enter a namespace's queue,
//! and the batches the worker takes from it.

use super::admission::{AdmissionPermit, AdmittedWaiter, PublicationAdmission};
use super::registry::MergeReservation;
use super::{NamespacePublisher, NamespacePublisherState};
use crate::publish::CommitCandidate;
use crate::trace::phase_event;
use crate::{CoreError, Result};
use futures::future::BoxFuture;
use loonfs_core::commit::CommitFingerprint;
use loonfs_core::publish::WalPublishError;
use loonfs_core::Phase;
use loonfs_types::format::wal::{MAX_WAL_OBJECT_BYTES, WAL_OBJECT_OVERHEAD_BYTES};
use loonfs_types::Commit;
use loonfs_types::{u64_from_usize, CommitId};
use std::sync::Arc;
use tokio::sync::oneshot;

pub(super) struct OpenBatch {
    pub(super) candidates: Vec<BatchCandidate>,
    pub(super) wal_record_bytes_upper_bound: usize,
    pub(super) inline_content_bytes: usize,
}

impl OpenBatch {
    /// Returns whether the batch is a merge's, which no other commit joins.
    fn is_merge(&self) -> bool {
        self.candidates
            .iter()
            .any(|candidate| candidate.candidate.is_merge())
    }

    /// Returns whether a request in the batch has `commit_id`.
    fn has_commit_id(&self, commit_id: &CommitId) -> bool {
        self.candidates
            .iter()
            .any(|candidate| candidate.request.commit_id == *commit_id)
    }
}

pub(super) struct PreparedCandidate {
    pub(super) candidate: CommitCandidate,
    pub(super) estimated_retained_bytes: usize,
    pub(super) wal_record_bytes_upper_bound: usize,
}

impl PreparedCandidate {
    pub(super) fn new(candidate: CommitCandidate) -> Self {
        Self {
            estimated_retained_bytes: candidate.estimated_retained_bytes(),
            wal_record_bytes_upper_bound: candidate.wal_record_bytes_upper_bound(),
            candidate,
        }
    }
}

#[derive(Clone)]
pub(super) struct BatchCandidate {
    pub(super) permit: Arc<AdmissionPermit>,
    pub(super) request: QueuedRequest,
    pub(super) candidate: CommitCandidate,
    pub(super) enqueued_at: u64,
    /// Whether this commit was queued when a wait at the write stop ended, so
    /// `write_stop_waits` records it once.
    pub(super) write_stop_wait_recorded: bool,
    /// The engine's reason when it refused this commit at the write stop the
    /// last time the worker published it, which names the write stop that
    /// the tail reached.
    ///
    /// Only such a commit can reach the end of the write-stop wait without
    /// another publish, because the engine returns a retry's result from its
    /// receipt.
    pub(super) write_stop_reason: Option<String>,
}

/// One request in flight: its commit ID and its semantic fingerprint.
///
/// Callers that send the same request share one queued candidate and its
/// result. A request with another request's commit ID and another
/// fingerprint is a request of its own, so it gets a candidate of its own,
/// in a later batch than the other request's, and the engine decides it from
/// the commit's receipt first.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct QueuedRequest {
    pub(super) commit_id: CommitId,
    pub(super) semantic_identity: CommitFingerprint,
}

/// The callers that wait for one request's result.
pub(super) type RequestWaiters = Vec<AdmittedWaiter<Result<Commit>>>;

/// The queue depth and the reason that an admitted submission traces once
/// the state lock is released.
pub(super) struct AdmittedSubmission {
    pub(super) queue_depth: usize,
    pub(super) reason: &'static str,
}

impl NamespacePublisher {
    /// Admits the candidate, loads the rows that its plan reads first, and
    /// queues it before awaiting its result.
    ///
    /// The rows that the load kept are charged to the candidate's admission
    /// for as long as the admission lasts. When the namespace's byte limit or
    /// the budget's byte total has no room for them, the rows are dropped
    /// and the candidate is queued without rows, as a candidate whose caller
    /// found no free read permit is.
    ///
    /// Cancelling the caller during the load queues nothing and releases
    /// the admission. Once the candidate enters the queue, cancelling the
    /// caller only drops result delivery; the worker still owns and publishes
    /// the request.
    pub(super) async fn submit_candidate(&self, candidate: CommitCandidate) -> Result<Commit> {
        drop(self.admitted_session(&self.lock_state())?);
        let candidate = PreparedCandidate::new(candidate);
        let permit = self.acquire_candidate(&candidate)?;
        PublicationAdmission::validate_candidate(&candidate)?;
        self.load_rows(&candidate.candidate).await;
        let rows = candidate.candidate.loaded_rows();
        if !permit.grow_request(rows.bytes()) {
            rows.clear();
        }
        self.submit_admitted(candidate, &permit).await
    }

    /// Loads the manifest rows that planning `candidate` reads first, at the
    /// session's position, into the candidate, so that the worker's plan
    /// doesn't read them (see [`loonfs_core::NamespaceEngine::load_commit_rows`]).
    ///
    /// The load runs under a read permit that is free now, and a candidate
    /// is queued without rows when none is, when the session keeps no
    /// position, or when the candidate is over the request limits. It never
    /// waits for a permit, because a caller that keeps a read view keeps a
    /// permit, and a commit through that caller would then wait for the
    /// permit that it keeps. The permit is returned before the candidate is
    /// queued.
    ///
    /// The load is a `BoxFuture`, so a commit's future holds the load behind
    /// one pointer, not the read path's futures, and the compiler proves the
    /// read path `Send` here, not in each caller that spawns a commit.
    fn load_rows<'a>(&'a self, candidate: &'a CommitCandidate) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let runtime_core = &self.context.runtime_core;
            let Some(_permit) = runtime_core.execution_budget().try_read_permit() else {
                return;
            };
            let Some(position) = self.current_position() else {
                return;
            };
            let Ok(context) =
                runtime_core.read_context(position.basis(), Some(Arc::clone(position.tail())))
            else {
                return;
            };
            runtime_core
                .reader_engine(&self.namespace_id)
                .load_commit_rows(&context, candidate)
                .await;
        })
    }

    /// Admits the request before awaiting its result.
    ///
    /// The first poll either admits the candidate or returns an error. Once
    /// the candidate enters the queue, cancelling the caller only drops
    /// result delivery; the worker still owns and publishes the request.
    #[cfg(test)]
    pub(super) async fn submit(&self, candidate: CommitCandidate) -> Result<Commit> {
        let candidate = PreparedCandidate::new(candidate);
        let permit = self.acquire_candidate(&candidate)?;
        self.submit_admitted(candidate, &permit).await
    }

    fn acquire_candidate(
        &self,
        candidate: &PreparedCandidate,
    ) -> std::result::Result<Arc<AdmissionPermit>, CoreError> {
        drop(self.admitted_session(&self.lock_state())?);
        self.context
            .admission
            .acquire_candidate(&self.namespace_id, candidate)
    }

    /// Reserves a merge's share of the merge allowance, before the merge is
    /// planned, so that the allowance covers the merge's planning and its
    /// publication.
    pub(crate) fn reserve_merge(&self) -> std::result::Result<MergeReservation, CoreError> {
        drop(self.admitted_session(&self.lock_state())?);
        let permit = self.context.admission.reserve_merge(&self.namespace_id)?;
        Ok(MergeReservation { permit })
    }

    /// Submits a merge under `reservation`, and checks the merge against one
    /// WAL object and the merge allowance first.
    ///
    /// Once the merge enters the queue, cancelling the caller only drops
    /// result delivery; the worker still owns and publishes the merge.
    pub(crate) async fn submit_merge(
        &self,
        candidate: CommitCandidate,
        reservation: &MergeReservation,
    ) -> Result<Commit> {
        drop(self.admitted_session(&self.lock_state())?);
        let candidate = PreparedCandidate::new(candidate);
        PublicationAdmission::validate_merge(
            &candidate.candidate,
            candidate.wal_record_bytes_upper_bound,
            &reservation.allowance(),
        )?;
        self.submit_admitted(candidate, &reservation.permit).await
    }

    async fn submit_admitted(
        &self,
        candidate: PreparedCandidate,
        permit: &Arc<AdmissionPermit>,
    ) -> Result<Commit> {
        let commit_id = candidate.candidate.commit_id().clone();
        let enqueued_at = self.context.runtime_core.timer().monotonic_now_ms();
        let semantic_identity = candidate.candidate.semantic_identity(&self.namespace_id);
        let (sender, receiver) = oneshot::channel();
        let admitted = self.admit(
            commit_id,
            candidate,
            semantic_identity,
            AdmittedWaiter::new(sender, permit),
            enqueued_at,
        )?;
        self.trace_enqueue(admitted.queue_depth, admitted.reason);
        receiver.await.map_err(|_| {
            CoreError::WalPublish(WalPublishError::OutcomeUnknown(
                "publisher task stopped before reporting an outcome".to_owned(),
            ))
        })?
    }

    /// Queues `candidate`, or adds `waiter` to the request in flight that has
    /// the candidate's commit ID and fingerprint (see [`QueuedRequest`]).
    pub(super) fn admit(
        &self,
        commit_id: CommitId,
        candidate: PreparedCandidate,
        semantic_identity: CommitFingerprint,
        waiter: AdmittedWaiter<Result<Commit>>,
        enqueued_at: u64,
    ) -> std::result::Result<AdmittedSubmission, CoreError> {
        let request = QueuedRequest {
            commit_id,
            semantic_identity,
        };
        let mut state = self.lock_state();
        let session = self.admitted_session(&state)?;
        if let Some(waiters) = state.in_flight.get_mut(&request) {
            waiters.push(waiter);
            return Ok(AdmittedSubmission {
                queue_depth: queued_candidates(&state),
                reason: "duplicate",
            });
        }

        let queued = queued_candidates(&state);
        let is_merge = candidate.candidate.is_merge();
        let inline_content = &self.context.runtime_core.config().inline_content;
        let threshold = inline_content.inline_content_threshold_bytes;
        // A copy or a restore of a small source includes the source's bytes,
        // so the batch is charged the inline threshold for each one, in its
        // inline bytes and with the piece's framing in its record bound, and
        // a batch's planned bytes never pass a WAL object's limit because of
        // the copies in it. Admission refused the commit alone by its record
        // bound without that charge, so a commit alone fails only by its plan.
        let wal_record_bytes_upper_bound = candidate.wal_record_bytes_upper_bound.saturating_add(
            candidate
                .candidate
                .copied_wal_record_bytes_upper_bound(threshold),
        );
        let inline_content_bytes = candidate
            .candidate
            .inline_content_bytes_upper_bound(threshold);
        let candidate = BatchCandidate {
            permit: Arc::clone(&waiter.permit),
            request: request.clone(),
            candidate: candidate.candidate,
            enqueued_at,
            write_stop_wait_recorded: false,
            write_stop_reason: None,
        };
        match state.queue.back_mut() {
            // Coalesce with the tail batch while its bound stays under the
            // WAL object limit. A full batch opens a batch behind it. A merge
            // opens a batch of its own, and nothing joins a merge's batch. A
            // request whose commit ID is in the tail batch opens a batch
            // behind it, so the earlier request is settled before this one is
            // planned, and the receipt lookup decides this one.
            Some(batch)
                if !is_merge
                    && !batch.is_merge()
                    && !batch.has_commit_id(&request.commit_id)
                    && batch
                        .wal_record_bytes_upper_bound
                        .saturating_add(wal_record_bytes_upper_bound)
                        .saturating_add(WAL_OBJECT_OVERHEAD_BYTES)
                        <= MAX_WAL_OBJECT_BYTES
                    && batch
                        .inline_content_bytes
                        .saturating_add(inline_content_bytes)
                        <= inline_content.inline_content_wal_object_budget_bytes =>
            {
                batch.wal_record_bytes_upper_bound += wal_record_bytes_upper_bound;
                batch.inline_content_bytes += inline_content_bytes;
                batch.candidates.push(candidate);
            }
            _ => state.queue.push_back(OpenBatch {
                candidates: vec![candidate],
                wal_record_bytes_upper_bound,
                inline_content_bytes,
            }),
        }
        state.in_flight.insert(request, vec![waiter]);
        self.spawn_worker_if_idle(&mut state);
        let change = self.count_queued(&mut state);
        // The report runs host code, which may read this session's status,
        // so both locks are released first.
        drop(session);
        drop(state);
        self.report_queued(change);
        Ok(AdmittedSubmission {
            queue_depth: queued + 1,
            reason: "new",
        })
    }

    fn trace_enqueue(&self, queue_depth: usize, reason: &'static str) {
        phase_event!(
            self.context.runtime_core,
            Phase::Enqueue,
            self.namespace_id,
            tracing::Level::DEBUG,
            queue_depth = u64_from_usize(queue_depth),
            reason
        );
    }
}

/// Candidates queued but not yet taken by the worker: the depth admission
/// bounds and traces.
pub(super) fn queued_candidates(state: &NamespacePublisherState) -> usize {
    state.queue.iter().map(|batch| batch.candidates.len()).sum()
}
