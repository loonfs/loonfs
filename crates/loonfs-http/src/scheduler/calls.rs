//! The metadata and index calls that a session's steps make, and the
//! collection calls that a round's collection pass makes on a namespace and on
//! a pool.

use crate::scheduler::contain;
use crate::scheduler::lock;
use crate::scheduler::retries::CallFailure;
use crate::scheduler::retries::MaintenanceCall;
use crate::scheduler::Collected;
use crate::scheduler::GrepIndexing;
use crate::scheduler::Scheduler;
use crate::scheduler::SchedulerState;
use crate::scheduler::MAX_GREP_STEPS_PER_INDEX_STEP;
use crate::HeldNamespace;
use futures::FutureExt as _;
use loonfs::engine::InstallRefusal;
use loonfs::SharedObjectStore;
use loonfs::{
    CommitSeq, ErrorCode, MetadataMaintenanceOutcome, Namespace, NamespaceId, PoolId, Writable,
};
use loonfs_grep::{
    GrepBuildOutcome, GrepError, GrepProgress, GrepPublishOutcome, GrepReorganizeOutcome, GrepSteps,
};

use std::sync::Mutex;

impl Scheduler {
    /// Collects a namespace for a round's collection pass, and returns the
    /// collection's result: its response, nothing for a namespace that is
    /// gone, or `None` when the collection failed or didn't run.
    pub(super) async fn collect(&self, namespace_id: &NamespaceId) -> Option<Collected> {
        match self.gc(namespace_id).await {
            Ok(collected) => Some(collected),
            Err(code) => code.is_namespace_gone().then(Collected::default),
        }
    }

    /// Makes a session's metadata step on `writer`, the session's writable
    /// handle, and returns its outcome, or the code that it failed with.
    /// A call that published a compaction unit and left work due is due
    /// again at the next interval, as a caught-up call is, even when refused
    /// units followed the unit that it published. Other unfinished work, or
    /// a failure, leaves the step due again after
    /// `metadata_retry_interval_ms`.
    pub(super) async fn maintain_metadata(
        &self,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
    ) -> Result<MetadataMaintenanceOutcome, ErrorCode> {
        let inner = &self.inner;
        let result = contain(
            writer
                .maintain_metadata(&inner.stop)
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        let outcome = match &result {
            Ok(response) => Ok(response.outcome),
            Err(failure) => Err(failure.code()),
        };
        // The response dates the fold on the runtime's wall clock, and the
        // scheduler's retry state is on its monotonic timer, so the due time
        // moves onto the timer once, by its distance from the wall clock's
        // reading. A wall clock that jumps after the call's check moves that
        // time by the jump, and a step that runs early finds the fold not due
        // and reports its time again.
        let fold_wait_ms = match outcome {
            Ok(MetadataMaintenanceOutcome::DueAt { due_at_ms }) => {
                Some(due_at_ms.saturating_sub(inner.maintenance.now_ms()))
            }
            _ => None,
        };
        // A caught-up session's position shows nothing due, so asking again
        // costs nothing. A call that published a compaction unit and stopped
        // with work still due is asked again at once too, so a backlog that a
        // burst of writes left drains without waiting for the retry interval.
        // A call that published one unit before three refused units counts
        // as progress too, so the next step builds and refuses the window up
        // to three more times before the step waits. A call that published
        // nothing waits for the retry interval, and a tail that waits for its
        // fold age is asked again at that age, or after the retry interval if
        // that comes first.
        let interval_ms = inner.config.metadata_retry_interval_ms.get();
        let work_wait_ms = match &result {
            Ok(response)
                if response.outcome == MetadataMaintenanceOutcome::CaughtUp
                    || (response.outcome == MetadataMaintenanceOutcome::Due
                        && response.compaction_units > 0) =>
            {
                0
            }
            _ => fold_wait_ms.map_or(interval_ms, |wait_ms| wait_ms.min(interval_ms)),
        };
        self.record_step(
            namespace_id,
            entry,
            MaintenanceCall::Metadata,
            result,
            work_wait_ms,
        );
        outcome
    }

    /// Makes a session's index step on `writer`, the session's writable
    /// handle, and returns the code that it failed with, if it failed.
    ///
    /// A step that brings the index up to date records `seq` and the count
    /// of index marks that it read before the build. So a mark that arrives
    /// during the build leaves index work pending, and so does a step that
    /// doesn't catch up, fails or is dropped, because it records nothing.
    pub(super) async fn maintain_index(
        &self,
        grep: &GrepIndexing,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
        seq: Option<CommitSeq>,
    ) -> Result<(), ErrorCode> {
        let marks = lock(entry).index_marks;
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future the index steps await.
        let result = contain(self.build_index(grep, writer).boxed()).await;
        let failed = result.as_ref().err().map(CallFailure::code);
        let caught_up = self
            .record_step(namespace_id, entry, MaintenanceCall::GrepIndex, result, 0)
            .unwrap_or(false);
        if caught_up {
            let state = &mut lock(entry).host_state;
            state.indexed_seq = seq;
            state.indexed_marks = marks;
        }
        failed.map_or(Ok(()), Err)
    }

    /// Makes a round's collection call on a namespace, and returns what it
    /// listed, or the code that it failed with. The call keeps no retry
    /// state, because the next round is its retry.
    async fn gc(&self, namespace_id: &NamespaceId) -> Result<Collected, ErrorCode> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return Err(ErrorCode::ShuttingDown);
        }
        let result = contain(
            inner
                .maintenance
                .gc(namespace_id)
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        let collected = match &result {
            Ok(response) => Ok(Collected {
                listed_bytes: response.listed_bytes,
                next_reclamation_at_ms: response.next_reclamation_at_ms,
            }),
            Err(failure) => Err(failure.code()),
        };
        self.record_call(namespace_id, MaintenanceCall::Gc, result);
        collected
    }

    /// Makes one collection call on a pool, and returns its result, or
    /// `None` when the collection failed or didn't run.
    ///
    /// A pool whose prefix emptied after the listing found it is skipped
    /// without a failure.
    pub(super) async fn gc_pool(&self, pool_id: &PoolId) -> Option<Collected> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return None;
        }
        let result = contain(
            inner
                .maintenance
                .gc_pool(pool_id)
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        match result {
            Ok(response) => Some(Collected {
                listed_bytes: response.listed_bytes,
                next_reclamation_at_ms: response.next_reclamation_at_ms,
            }),
            Err(failure) if failure.code() == ErrorCode::PoolNotFound => Some(Collected::default()),
            Err(failure) if failure.code() == ErrorCode::ShuttingDown => None,
            Err(failure) => {
                self.record_pool_failure(pool_id, &failure);
                None
            }
        }
    }

    /// Runs grep steps while each one does some work, at most
    /// [`MAX_GREP_STEPS_PER_INDEX_STEP`], and publishes what the grep steps
    /// left pending. Returns whether the index has nothing left to build or
    /// reorganize for now.
    ///
    /// Each grep step is a reorganize step when a reorganization is due, and
    /// a build step otherwise (see [`GrepSteps::step`]).
    ///
    /// The grep steps' changes are published at most once per maintenance
    /// interval, and once more when the index step ends, so an index step's
    /// sixteen grep steps are published in one or a few manifests instead of
    /// sixteen. A stopping scheduler publishes what's pending too.
    ///
    /// A publication that the install refused because its inputs are gone
    /// ends the index step without a failure, and the next step plans from
    /// the current entry. A refusal for any other reason fails the step with
    /// `server_error` and the refusal, and the step's failure backoff
    /// applies. The enable and disable routes and the CLI's wait for the
    /// index apply the same rule, [`InstallRefusal::ensure_retryable`].
    async fn build_index(
        &self,
        grep: &GrepIndexing,
        writer: &Namespace<Writable>,
    ) -> Result<bool, CallFailure> {
        let grep_failure = |error: GrepError| CallFailure::error(error.code(), error);
        let mut steps = grep
            .worker
            .steps(writer, self.inner.config.maintenance_interval_ms.get());
        // A grep step changes the pending entry only once it succeeds, so the
        // index step publishes the grep steps before a failed one, and then
        // reports the failure.
        let caught_up = self.run_index_steps(grep, &mut steps).await;
        let published = steps.publish().await;
        let refusal = match (
            caught_up.map_err(grep_failure)?,
            published.map_err(grep_failure)?,
        ) {
            (Err(refusal), _) | (Ok(_), GrepPublishOutcome::Refused(refusal)) => refusal,
            (Ok(caught_up), GrepPublishOutcome::Published | GrepPublishOutcome::NothingPending) => {
                return Ok(caught_up)
            }
        };
        match refusal.ensure_retryable() {
            Ok(()) => Ok(false),
            Err(error) => Err(CallFailure::error(error.code(), error)),
        }
    }

    /// Runs the index step's grep steps, and returns whether the index
    /// caught up, or the refusal of a step's publication.
    async fn run_index_steps(
        &self,
        grep: &GrepIndexing,
        steps: &mut GrepSteps<'_, SharedObjectStore>,
    ) -> Result<std::result::Result<bool, InstallRefusal>, GrepError> {
        for _ in 0..MAX_GREP_STEPS_PER_INDEX_STEP {
            if self.inner.stop.is_cancelled() {
                return Ok(Ok(false));
            }
            match steps.step(grep.policy).await? {
                GrepProgress::Built(
                    GrepBuildOutcome::Indexed { .. } | GrepBuildOutcome::BackfillRestarted { .. },
                )
                | GrepProgress::Reorganized(
                    GrepReorganizeOutcome::UnitWritten { .. } | GrepReorganizeOutcome::Abandoned,
                ) => continue,
                GrepProgress::Built(
                    GrepBuildOutcome::UpToDate { .. } | GrepBuildOutcome::NotEnabled,
                )
                | GrepProgress::Reorganized(
                    GrepReorganizeOutcome::NotNeeded { .. } | GrepReorganizeOutcome::NotEnabled,
                ) => return Ok(Ok(true)),
                GrepProgress::Built(GrepBuildOutcome::Refused(refusal))
                | GrepProgress::Reorganized(GrepReorganizeOutcome::Refused(refusal)) => {
                    return Ok(Err(refusal))
                }
            }
        }
        Ok(Ok(false))
    }
}
