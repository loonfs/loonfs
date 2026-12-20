//! Submission and admission: the candidates that enter a namespace's queue,
//! and the batches the worker takes from it.

use super::admission::{AdmissionPermit, AdmittedWaiter, PublicationAdmission};
use super::registry::MergeReservation;
use super::{NamespacePublisher, NamespacePublisherState};
use crate::publish::CommitCandidate;
use crate::trace::phase_event;
use crate::{CoreError, Result};
use futures::future::BoxFuture;
use loonfs_core::publish::RecordedCommit;
use loonfs_core::publish::WalPublishError;
use loonfs_core::Phase;
use loonfs_types::format::wal::{MAX_WAL_OBJECT_BYTES, WAL_OBJECT_OVERHEAD_BYTES};
use loonfs_types::Commit;
use loonfs_types::{u64_from_usize, CommitId};
use std::sync::Arc;
use tokio::sync::oneshot;

/// A batch in a namespace's queue: its candidates in arrival order, and
/// whether admission may still add to it.
pub(super) struct QueuedBatch {
    pub(super) candidates: Vec<BatchCandidate>,
    pub(super) admission: BatchAdmission,
}

/// Whether admission may add a request to a queued batch.
pub(super) enum BatchAdmission {
    /// Admission adds a request while the upper bound of the batch's WAL
    /// record bytes stays within a WAL object's limit and its inline content
    /// bytes stay within the inline content budget of a WAL object.
    Open {
        wal_record_bytes_upper_bound: usize,
        inline_content_bytes: usize,
    },
    /// The worker took the batch and put it back at the front of the queue
    /// (see [`queue_returned`]), so it takes no request that arrives after
    /// it.
    Returned,
}

impl QueuedBatch {
    /// Returns whether admission may add a request under `commit_id`, whose
    /// bounds are `wal_record_bytes` and `inline_bytes`: the batch is open,
    /// stays under the WAL object limit and `inline_budget_bytes`, and has
    /// no request under `commit_id`. Otherwise the request opens a batch
    /// behind this one.
    ///
    /// A request whose commit ID is in the batch goes into a later batch, so
    /// the earlier request's batch has ended before this one is planned.
    fn admits(
        &self,
        commit_id: &CommitId,
        wal_record_bytes: usize,
        inline_bytes: usize,
        inline_budget_bytes: usize,
    ) -> bool {
        let BatchAdmission::Open {
            wal_record_bytes_upper_bound,
            inline_content_bytes,
        } = self.admission
        else {
            return false;
        };
        wal_record_bytes_upper_bound
            .saturating_add(wal_record_bytes)
            .saturating_add(WAL_OBJECT_OVERHEAD_BYTES)
            <= MAX_WAL_OBJECT_BYTES
            && inline_content_bytes.saturating_add(inline_bytes) <= inline_budget_bytes
            && !self
                .candidates
                .iter()
                .any(|queued| queued.candidate.commit_id() == commit_id)
    }

    /// Adds `candidate`, whose bounds are `wal_record_bytes` and
    /// `inline_bytes`, to the batch, after [`Self::admits`] returned true for
    /// it.
    fn add(&mut self, candidate: BatchCandidate, wal_record_bytes: usize, inline_bytes: usize) {
        if let BatchAdmission::Open {
            wal_record_bytes_upper_bound,
            inline_content_bytes,
        } = &mut self.admission
        {
            *wal_record_bytes_upper_bound += wal_record_bytes;
            *inline_content_bytes += inline_bytes;
        }
        self.candidates.push(candidate);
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
    /// The request's number in admission order, which keys its caller.
    pub(super) admission_no: u64,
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

/// The caller that waits for one request's result.
pub(super) type RequestWaiter = AdmittedWaiter<Result<RecordedCommit>>;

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
        Ok(self
            .submit_admitted(candidate, &permit)
            .await?
            .into_commit())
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
        Ok(self
            .submit_admitted(candidate, &permit)
            .await?
            .into_commit())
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
    /// WAL object and the merge allowance first. Returns the commit with the
    /// conflict report of its stored merge record, which is another
    /// request's when a matching request committed first.
    ///
    /// Once the merge enters the queue, cancelling the caller only drops
    /// result delivery; the worker still owns and publishes the merge.
    pub(crate) async fn submit_merge(
        &self,
        candidate: CommitCandidate,
        reservation: &MergeReservation,
    ) -> Result<RecordedCommit> {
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
    ) -> Result<RecordedCommit> {
        let enqueued_at = self.context.runtime_core.timer().monotonic_now_ms();
        let (sender, receiver) = oneshot::channel();
        let queue_depth =
            self.admit(candidate, AdmittedWaiter::new(sender, permit), enqueued_at)?;
        self.trace_enqueue(queue_depth);
        receiver.await.map_err(|_| {
            CoreError::WalPublish(WalPublishError::OutcomeUnknown(
                "publisher task stopped before reporting an outcome".to_owned(),
            ))
        })?
    }

    /// Queues `candidate`, whose result goes to `waiter`, and returns the
    /// queue depth that the admission traces once the state lock is released.
    ///
    /// Every call is a request of its own, with a candidate of its own and
    /// one caller, even when it sends the same request as a call in flight.
    /// A request with the commit ID of a request in the tail batch goes into
    /// a later batch, and the engine decides it from the commit's receipt
    /// first, against a view that it confirms after the request arrived.
    pub(super) fn admit(
        &self,
        candidate: PreparedCandidate,
        waiter: RequestWaiter,
        enqueued_at: u64,
    ) -> std::result::Result<usize, CoreError> {
        let mut state = self.lock_state();
        let session = self.admitted_session(&state)?;
        let admission_no = state.admissions;
        state.admissions += 1;
        let queued = queued_candidates(&state);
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
            admission_no,
            candidate: candidate.candidate,
            enqueued_at,
            write_stop_wait_recorded: false,
            write_stop_reason: None,
        };
        let inline_budget_bytes = inline_content.inline_content_wal_object_budget_bytes;
        match state.queue.back_mut() {
            Some(batch)
                if batch.admits(
                    candidate.candidate.commit_id(),
                    wal_record_bytes_upper_bound,
                    inline_content_bytes,
                    inline_budget_bytes,
                ) =>
            {
                batch.add(
                    candidate,
                    wal_record_bytes_upper_bound,
                    inline_content_bytes,
                );
            }
            _ => state.queue.push_back(QueuedBatch {
                candidates: vec![candidate],
                admission: BatchAdmission::Open {
                    wal_record_bytes_upper_bound,
                    inline_content_bytes,
                },
            }),
        }
        state.in_flight.insert(admission_no, waiter);
        self.spawn_worker_if_idle(&mut state);
        let change = self.count_queued(&mut state);
        // The report runs host code, which may read this session's status,
        // so both locks are released first.
        drop(session);
        drop(state);
        self.report_queued(change);
        Ok(queued + 1)
    }

    fn trace_enqueue(&self, queue_depth: usize) {
        phase_event!(
            self.context.runtime_core,
            Phase::Enqueue,
            self.namespace_id,
            tracing::Level::DEBUG,
            queue_depth = u64_from_usize(queue_depth)
        );
    }
}

/// Puts `candidates`, commits that the worker took and that go back to the
/// queue, at the front of `state`'s queue as a returned batch, which the
/// worker takes next and which takes no request that arrives after it. Every
/// batch that goes back to the queue goes back through here.
///
/// Commits go back when their batch left them out, because its WAL object
/// was full or an accepted commit's evidence expired, or when the engine
/// refused them at the write stop. A batch that ends for either of the first
/// two causes settles at least one of its commits, and a returned batch
/// takes no later arrivals, so those causes send a batch of N commits back
/// at most N - 1 times. A wait at the write stop is bounded by the write-stop wait
/// instead (see [`NamespacePublisher::wait_at_write_stop`]).
pub(super) fn queue_returned(state: &mut NamespacePublisherState, candidates: Vec<BatchCandidate>) {
    state.queue.push_front(QueuedBatch {
        candidates,
        admission: BatchAdmission::Returned,
    });
}

/// Candidates queued but not yet taken by the worker: the depth admission
/// bounds and traces.
pub(super) fn queued_candidates(state: &NamespacePublisherState) -> usize {
    state.queue.iter().map(|batch| batch.candidates.len()).sum()
}
