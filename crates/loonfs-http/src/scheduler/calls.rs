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
    /// Unfinished work, or a failure, leaves the step due again after
    /// `metadata_retry_interval_ms`.
    pub(super) async fn maintain_metadata(
        &self,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
    ) -> Result<MetadataMaintenanceOutcome, ErrorCode> {
        let inner = &self.inner;
        // The seq before the step, so a commit during the step counts as one
        // the step didn't see, and the next maintenance interval runs the
        // step again.
        let seq = lock(entry).handle.last_published_seq();
        let result = contain(
            writer
                .maintain_metadata_while_due(&inner.stop)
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
        let fold_wait_ms = result.as_ref().ok().and_then(|response| {
            response
                .next_due_at_ms
                .map(|due_at_ms| due_at_ms.saturating_sub(inner.maintenance.now_ms()))
        });
        let fold_due_at_ms =
            fold_wait_ms.map(|wait_ms| inner.timer.monotonic_now_ms().saturating_add(wait_ms));
        // A caught-up session whose position shows nothing due costs nothing
        // to ask again. A step without a position read the store, so
        // it waits for the retry interval. A tail that waits for its fold
        // age is asked again at that age if it comes first.
        let positioned = {
            let mut held = lock(entry);
            held.host_state.last_step_seq = seq;
            if outcome.is_ok() {
                held.host_state.fold_due_at_ms = fold_due_at_ms;
            }
            held.handle.has_current_writer_position()
        };
        let interval_ms = inner.config.metadata_retry_interval_ms.get();
        let work_wait_ms = match outcome {
            Ok(MetadataMaintenanceOutcome::CaughtUp) if positioned => 0,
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
    pub(super) async fn maintain_index(
        &self,
        grep: &GrepIndexing,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
        seq: Option<CommitSeq>,
    ) -> Result<(), ErrorCode> {
        lock(entry).index_dirty = false;
        let mut build = IndexBuild {
            entry,
            caught_up: false,
        };
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future the index steps await.
        let result = contain(self.build_index(grep, writer).boxed()).await;
        let failed = result.as_ref().err().map(CallFailure::code);
        build.caught_up = self
            .record_step(namespace_id, entry, MaintenanceCall::GrepIndex, result, 0)
            .unwrap_or(false);
        if build.caught_up {
            lock(entry).host_state.indexed_seq = seq;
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
    /// the current entry. A refusal for any other reason, such as a missing
    /// output or a candidate that readers refuse, is likely to repeat, and
    /// each attempt writes segments that no manifest lists, so it fails the
    /// step with `server_error`, the code of the enable and disable routes
    /// for the same reasons, and the step's failure backoff applies.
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
        match refusal {
            InstallRefusal::InputsGone => Ok(false),
            refusal => Err(CallFailure::error(
                ErrorCode::ServerError,
                format!("the grep index publication was refused: {refusal:?}"),
            )),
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

struct IndexBuild<'entry> {
    entry: &'entry Mutex<HeldNamespace<SchedulerState>>,
    caught_up: bool,
}

impl Drop for IndexBuild<'_> {
    fn drop(&mut self) {
        if !self.caught_up {
            lock(self.entry).index_dirty = true;
        }
    }
}
