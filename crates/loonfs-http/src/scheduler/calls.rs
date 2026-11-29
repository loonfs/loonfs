//! The scheduler's claim on a namespace, the metadata, retention, garbage
//! collection, and index calls that a namespace's steps make, and the
//! collection call that a sweep makes on a pool.

use crate::scheduler::contain;
use crate::scheduler::lock;
use crate::scheduler::retries::CallFailure;
use crate::scheduler::retries::MaintenanceCall;
use crate::scheduler::Collected;
use crate::scheduler::GrepIndexing;
use crate::scheduler::Scheduler;
use crate::scheduler::SchedulerInner;
use crate::scheduler::SchedulerState;
use crate::scheduler::MAX_GREP_STEPS_PER_INDEX_STEP;
use crate::state::HeldSession;
use crate::{HeldNamespace, WriterSessions};
use futures::FutureExt as _;
use loonfs::SharedObjectStore;
use loonfs::{
    AdvanceRetentionFloorOptions, CommitSeq, ErrorCode, Maintenance, MetadataMaintenanceOutcome,
    Namespace, NamespaceId, PoolId, RetentionTarget, Writable,
};
use loonfs_grep::{
    GrepBuildOutcome, GrepError, GrepProgress, GrepPublishOutcome, GrepReorganizeOutcome, GrepSteps,
};

use std::sync::Mutex;
use tokio::sync::SemaphorePermit;

impl Scheduler {
    /// Runs the steps of one namespace for a sweep, and returns the result of
    /// its collection, or `None` when the collection failed or didn't run.
    ///
    /// The metadata, index, and retention steps run on the namespace's
    /// writable handle (see [`Self::sweep_writer`]). After a call finds the
    /// namespace deleted or missing, or the session fenced, the sweep makes
    /// no more writer calls on the namespace and runs only its collection. A
    /// namespace whose held session another writer fenced gets only its
    /// collection too. While a held session's steps are running, the
    /// sweep makes only the retention advance, beside those steps, without a
    /// slot, and no collection.
    pub(super) async fn sweep_namespace(
        &self,
        maintenance: &Maintenance,
        namespace_id: NamespaceId,
    ) -> Option<Collected> {
        let inner = &self.inner;
        let Some(_claim) = self.claim(&namespace_id) else {
            // The writer session orders the advance with the steps' fold and
            // compaction, so the advance waits for a running fold, and for a
            // compaction unit only while the unit publishes.
            if let Ok(Some(writer)) = self.sweep_writer(maintenance, &namespace_id).await {
                self.advance_retention(&writer, &namespace_id, None).await;
            }
            return None;
        };
        let _permit = self.slot().await?;
        let writer = self.sweep_writer(maintenance, &namespace_id).await;
        let entry = inner.namespaces.entry(&namespace_id);
        let entry = entry.as_deref();
        let seq = entry.and_then(|entry| lock(entry).handle.last_published_seq());
        // Each call records its own failure. After a call that finds the
        // namespace gone or the session fenced, a later writer call can only
        // find the same.
        let ends_writer_calls = |result: Result<(), ErrorCode>| {
            result.is_err_and(|code| code.is_namespace_gone() || code == ErrorCode::WriterFenced)
        };
        if let Ok(Some(writer)) = &writer {
            let mut ended = ends_writer_calls(
                self.maintain_metadata(writer, &namespace_id, entry)
                    .await
                    .map(|_| ()),
            );
            if !ended {
                if let Some(grep) = &inner.grep {
                    ended = ends_writer_calls(
                        self.maintain_index(grep, writer, &namespace_id, entry, seq)
                            .await,
                    );
                }
            }
            if !ended {
                // The advance reads only folded commits, so it runs after the
                // metadata call, which can fold a tail at its fold age.
                self.advance_retention(writer, &namespace_id, entry).await;
            }
        }
        drop(writer);
        match self.gc(maintenance, &namespace_id, entry, seq).await {
            Ok(collected) => Some(collected),
            Err(code) => code.is_namespace_gone().then(Collected::default),
        }
    }

    /// Returns the writable handle that a sweep runs a namespace's steps on:
    /// the held session's while that session is open, or otherwise a session
    /// that the table opens once [`Maintenance::due_maintenance`] shows
    /// maintenance due, or the grep worker shows index work (see
    /// [`GrepWorker::index_due`](loonfs_grep::GrepWorker::index_due)). The
    /// open of a namespace whose held session is ending waits for the
    /// session's drain.
    ///
    /// For a held session that another writer fenced, returns
    /// `writer_fenced` and records no failure. For a namespace with nothing
    /// due, returns `None`, so the sweep writes nothing to it. When the check
    /// or the open fails, records the failure as a metadata call's and
    /// returns its code.
    async fn sweep_writer(
        &self,
        maintenance: &Maintenance,
        namespace_id: &NamespaceId,
    ) -> Result<Option<Namespace<Writable>>, ErrorCode> {
        let inner = &self.inner;
        let held = inner.namespaces.entry(namespace_id);
        match held.as_deref().map(|entry| lock(entry).session()) {
            Some(HeldSession::Open(writer)) => return Ok(Some(writer)),
            Some(HeldSession::Fenced) => return Err(ErrorCode::WriterFenced),
            Some(HeldSession::Ending) | None => {}
        }
        let failure = |error: loonfs::Error| CallFailure::error(error.code(), error);
        let opened = async {
            let due = maintenance
                .due_maintenance(namespace_id)
                .await
                .map_err(failure)?
                .any();
            let index_due = match &inner.grep {
                Some(grep) if !due => grep
                    .worker
                    .index_due(namespace_id, grep.policy)
                    .await
                    .map_err(|error| CallFailure::error(error.code(), error))?,
                _ => false,
            };
            if !due && !index_due {
                return Ok(None);
            }
            inner
                .namespaces
                .open(namespace_id)
                .await
                .map(Some)
                .map_err(failure)
        };
        let result = contain(opened).await;
        let code = result.as_ref().err().map(CallFailure::code);
        match self.record_call(namespace_id, None, MaintenanceCall::Metadata, result, 0) {
            Some(writer) => Ok(writer),
            None => Err(code.expect("a call without output failed")),
        }
    }

    /// Makes one metadata call on `writer`, the namespace's writable handle,
    /// and returns its outcome, or the code that it failed with. Unfinished
    /// work, or a failure, leaves the call due again after
    /// `metadata_retry_interval_ms`.
    pub(super) async fn maintain_metadata(
        &self,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: Option<&Mutex<HeldNamespace<SchedulerState>>>,
    ) -> Result<MetadataMaintenanceOutcome, ErrorCode> {
        let inner = &self.inner;
        // The seq before the step, so a commit during the step counts as one
        // the step didn't see, and the next maintenance interval runs the
        // step again.
        let seq = entry.map(|entry| lock(entry).handle.last_published_seq());
        let result = contain(
            writer
                .maintain_metadata_while_due(&inner.stop)
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        let outcome = match &result {
            Ok(report) => Ok(report.response.outcome),
            Err(failure) => Err(failure.code()),
        };
        let next_due_at_ms = result
            .as_ref()
            .ok()
            .and_then(|report| report.next_due_at_ms);
        // A caught-up session whose position shows nothing due costs nothing
        // to ask again. A step without a position read the store, so
        // it waits for the retry interval. A tail that waits for its fold
        // age is asked again at that age if it comes first.
        let positioned = entry.is_some_and(|entry| {
            let mut held = lock(entry);
            held.host_state.last_step_seq = seq.flatten();
            if outcome.is_ok() {
                held.host_state.fold_due_at_ms = next_due_at_ms;
            }
            held.handle.has_current_writer_position()
        });
        let interval_ms = inner.config.metadata_retry_interval_ms.get();
        let work_wait_ms = match outcome {
            Ok(MetadataMaintenanceOutcome::CaughtUp) if positioned => 0,
            _ => next_due_at_ms.map_or(interval_ms, |due_at_ms| {
                due_at_ms
                    .saturating_sub(inner.timer.monotonic_now_ms())
                    .min(interval_ms)
            }),
        };
        self.record_call(
            namespace_id,
            entry,
            MaintenanceCall::Metadata,
            result,
            work_wait_ms,
        );
        outcome
    }

    /// Makes one index call on `writer`, the namespace's writable handle,
    /// and returns the code that it failed with, if it failed.
    pub(super) async fn maintain_index(
        &self,
        grep: &GrepIndexing,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: Option<&Mutex<HeldNamespace<SchedulerState>>>,
        seq: Option<CommitSeq>,
    ) -> Result<(), ErrorCode> {
        if let Some(entry) = entry {
            lock(entry).index_dirty = false;
        }
        let mut build = IndexBuild {
            entry,
            caught_up: false,
        };
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future the index steps await.
        let result = contain(
            self.build_index(grep, writer)
                .boxed()
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        let failed = result.as_ref().err().map(CallFailure::code);
        build.caught_up = self
            .record_call(namespace_id, entry, MaintenanceCall::GrepIndex, result, 0)
            .unwrap_or(false);
        if build.caught_up {
            if let Some(entry) = entry {
                lock(entry).host_state.indexed_seq = seq;
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Claims the namespace for one run of its steps. Returns `None` when
    /// other steps of the namespace are running.
    pub(super) fn claim(&self, namespace_id: &NamespaceId) -> Option<ClaimedNamespace<'_>> {
        let inner = &self.inner;
        lock(&inner.claims)
            .insert(namespace_id.clone())
            .then(|| ClaimedNamespace {
                inner,
                namespace_id: namespace_id.clone(),
            })
    }

    /// Waits for one of the slots that sweeps and session steps share.
    /// Returns `None` when the scheduler stops first.
    pub(super) async fn slot(&self) -> Option<SemaphorePermit<'_>> {
        let inner = &self.inner;
        tokio::select! {
            biased;
            () = inner.stop.cancelled() => None,
            permit = inner.slots.acquire() => permit.ok(),
        }
    }

    /// Makes one collection call, and returns what it listed, or the code
    /// that it failed with.
    pub(super) async fn gc(
        &self,
        maintenance: &Maintenance,
        namespace_id: &NamespaceId,
        entry: Option<&Mutex<HeldNamespace<SchedulerState>>>,
        seq: Option<CommitSeq>,
    ) -> Result<Collected, ErrorCode> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return Err(ErrorCode::ShuttingDown);
        }
        let result = contain(
            maintenance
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
        self.record_call(namespace_id, entry, MaintenanceCall::Gc, result, 0);
        if let (Ok(_), Some(entry)) = (&collected, entry) {
            let mut held = lock(entry);
            held.host_state.collected_seq = seq;
            held.host_state.collected_at_ms = inner.timer.monotonic_now_ms();
        }
        collected
    }

    /// Makes one collection call on a pool, and returns its result, or
    /// `None` when the collection failed or didn't run.
    ///
    /// A pool whose prefix emptied after the listing found it is skipped
    /// without a failure.
    pub(super) async fn gc_pool(
        &self,
        maintenance: &Maintenance,
        pool_id: &PoolId,
    ) -> Option<Collected> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return None;
        }
        let result = contain(
            maintenance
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

    /// Advances the namespace's retention floor to the last commit at or
    /// before the current time minus the namespace's retention window, with
    /// the same advance as the `retention` job, on `writer`, the namespace's
    /// writable handle. A namespace without a window keeps its floor. A
    /// deleted namespace returns `namespace_deleted`, which isn't a failure.
    ///
    /// A floor that moves is recorded in a manifest that the writer session
    /// publishes after a fold, with the session's commits paused only for the
    /// fold of what arrived meanwhile. For when the deletions below the new
    /// floor expire, and when their rows are removed, see [Advancing the
    /// floor on a
    /// schedule](https://github.com/loonfs/loonfs/blob/main/docs/design/retention-window.md#advancing-the-floor-on-a-schedule).
    async fn advance_retention(
        &self,
        writer: &Namespace<Writable>,
        namespace_id: &NamespaceId,
        entry: Option<&Mutex<HeldNamespace<SchedulerState>>>,
    ) {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return;
        }
        let options = AdvanceRetentionFloorOptions {
            target: RetentionTarget::Window,
        };
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future the advance awaits.
        let result = contain(
            writer
                .advance_retention_floor_with_options(&options)
                .boxed()
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        self.record_call(namespace_id, entry, MaintenanceCall::Retention, result, 0);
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
    async fn build_index(
        &self,
        grep: &GrepIndexing,
        writer: &Namespace<Writable>,
    ) -> Result<bool, GrepError> {
        let mut steps = grep
            .worker
            .steps(writer, self.inner.config.maintenance_interval_ms.get());
        // A grep step changes the pending entry only once it succeeds, so the
        // index step publishes the grep steps before a failed one, and then
        // reports the failure.
        let caught_up = self.run_index_steps(grep, &mut steps).await;
        let published = steps.publish().await;
        Ok(caught_up? && published? != GrepPublishOutcome::Superseded)
    }

    async fn run_index_steps(
        &self,
        grep: &GrepIndexing,
        steps: &mut GrepSteps<'_, SharedObjectStore>,
    ) -> Result<bool, GrepError> {
        for _ in 0..MAX_GREP_STEPS_PER_INDEX_STEP {
            if self.inner.stop.is_cancelled() {
                return Ok(false);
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
                ) => return Ok(true),
                GrepProgress::Built(GrepBuildOutcome::Superseded)
                | GrepProgress::Reorganized(GrepReorganizeOutcome::Superseded) => return Ok(false),
            }
        }
        Ok(false)
    }
}

struct IndexBuild<'claim> {
    entry: Option<&'claim Mutex<HeldNamespace<SchedulerState>>>,
    caught_up: bool,
}

impl Drop for IndexBuild<'_> {
    fn drop(&mut self) {
        if !self.caught_up {
            if let Some(entry) = self.entry {
                lock(entry).index_dirty = true;
            }
        }
    }
}

/// One claim on a namespace. Dropping it releases the namespace.
pub(super) struct ClaimedNamespace<'scheduler> {
    inner: &'scheduler SchedulerInner,
    namespace_id: NamespaceId,
}

impl Drop for ClaimedNamespace<'_> {
    fn drop(&mut self) {
        lock(&self.inner.claims).remove(&self.namespace_id);
    }
}
