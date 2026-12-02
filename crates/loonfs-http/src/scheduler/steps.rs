//! The steps that the scheduler runs for each held session, the set of
//! sessions whose steps are running, and the two host intervals.

use super::retries::{CallFailure, MaintenanceCall};
use super::{contain, lock, RunningScheduler, Scheduler, SchedulerInner, SchedulerState};
use crate::HeldNamespace;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use loonfs::{CommitSeq, ErrorCode, MetadataMaintenanceOutcome, NamespaceId};
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::SemaphorePermit;
use tokio::time::MissedTickBehavior;

/// What one run of a session's steps found, which the close reads (see
/// [`Scheduler::close_due`]).
#[derive(Debug, Clone, Copy)]
pub(super) struct Run {
    /// The session's published seq when the run began.
    pub(super) seq: Option<CommitSeq>,
    /// Whether the run's metadata step found the metadata caught up, so the
    /// metadata needs no more steps.
    pub(super) metadata_settled: bool,
    /// Whether a step of the run found the namespace deleted or missing.
    pub(super) namespace_gone: bool,
}

impl Scheduler {
    /// Runs the due steps of each held session once, without cloning writer
    /// handles. Returns when the last session's steps end. The scheduler's
    /// own loop doesn't wait for one interval's steps before it starts the
    /// next interval's.
    pub async fn run_due_steps(&self) {
        let inner = &self.inner;
        futures::stream::iter(self.held_ids())
            .take_until(inner.stop.cancelled())
            .for_each_concurrent(
                inner.config.max_concurrent_maintenance.get(),
                |namespace_id| self.run_session(namespace_id).boxed(),
            )
            .await;
    }

    /// Walks the IDs of the held sessions, without cloning writer handles.
    fn held_ids(&self) -> impl Iterator<Item = NamespaceId> + '_ {
        held_ids(&self.inner.namespaces)
    }

    /// Runs the session's due steps, unless another run of the steps has the
    /// session.
    async fn run_session(&self, namespace_id: NamespaceId) {
        let Some((_running, _permit)) = self.start_steps(&namespace_id).await else {
            return;
        };
        // Boxed, because the spawned scheduler's `Send` check overflows on the
        // unboxed due step inside this future.
        self.run_session_steps(&namespace_id).boxed().await;
    }

    /// Adds the namespace to the set of namespaces whose steps are running,
    /// and waits for a slot. Returns `None` when other steps of the
    /// namespace are running, or when the scheduler stops first.
    async fn start_steps<'a>(
        &'a self,
        namespace_id: &NamespaceId,
    ) -> Option<(RunningSteps<'a>, SemaphorePermit<'a>)> {
        let inner = &self.inner;
        if !lock(&inner.running_steps).insert(namespace_id.clone()) {
            return None;
        }
        let running = RunningSteps {
            inner,
            namespace_id: namespace_id.clone(),
        };
        let permit = tokio::select! {
            biased;
            () = inner.stop.cancelled() => return None,
            permit = inner.slots.acquire() => permit.ok()?,
        };
        Some((running, permit))
    }

    /// Runs the session's due steps in order: metadata, index and close.
    ///
    /// The metadata step runs when its retry time has come (see
    /// [`metadata_due`]), and the index step when index work is pending and
    /// its retry time has come (see [`Self::index_due`]). Both run on the
    /// session's writable handle, which the run clones only while the session
    /// is open and drops before the close. So a session that has ended gets
    /// neither step, and neither does a session that another writer fenced.
    /// The close runs when [`Self::close_due`] says so.
    ///
    /// A close that fails or panics counts as a failed `close` call, and the
    /// next maintenance interval tries again.
    async fn run_session_steps(&self, namespace_id: &NamespaceId) {
        let inner = &self.inner;
        let Some(entry) = inner.namespaces.entry(namespace_id) else {
            return;
        };
        let (writer, seq, metadata_due) = {
            let held = lock(&entry);
            (
                held.session_end().is_none().then(|| held.handle.clone()),
                held.handle.last_published_seq(),
                metadata_due(&held, inner.timer.monotonic_now_ms()),
            )
        };
        let metadata = match &writer {
            Some(writer) if metadata_due => {
                Some(self.maintain_metadata(writer, namespace_id, &entry).await)
            }
            _ => None,
        };
        let mut run = Run {
            seq,
            metadata_settled: metadata == Some(Ok(MetadataMaintenanceOutcome::CaughtUp)),
            namespace_gone: matches!(metadata, Some(Err(code)) if code.is_namespace_gone()),
        };
        match (&inner.grep, &writer) {
            (Some(grep), Some(writer)) if !run.namespace_gone && self.index_due(&entry, seq) => {
                run.namespace_gone = self
                    .maintain_index(grep, writer, namespace_id, &entry, seq)
                    .await
                    .is_err_and(ErrorCode::is_namespace_gone);
            }
            _ => {}
        }
        // The close checks that the table's handle is the only one.
        drop(writer);
        let result = contain(
            self.close_session(namespace_id, &entry, run)
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        self.record_step(namespace_id, &entry, MaintenanceCall::Close, result, 0);
    }

    /// Whether a held session's index step is due: the session is open, index
    /// work is pending at `seq` (see [`Self::index_pending`]), and the step's
    /// retry time has come.
    fn index_due(
        &self,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
        seq: Option<CommitSeq>,
    ) -> bool {
        let held = lock(entry);
        held.session_end().is_none()
            && self.index_pending(&held, seq)
            && self.inner.timer.monotonic_now_ms() >= held.host_state.index_retry.retry_at_ms
    }

    /// Whether index work is pending for a held session at `seq`: this
    /// host builds the grep index, its runtime's writer sessions build (see
    /// [`LoonFs::writer_builds`](loonfs::LoonFs::writer_builds)), and the
    /// scheduler last brought the index up to date at another seq or at
    /// another count of index marks.
    fn index_pending(&self, held: &HeldNamespace<SchedulerState>, seq: Option<CommitSeq>) -> bool {
        let inner = &self.inner;
        inner.grep.is_some()
            && inner.namespaces.runtime().writer_builds()
            && (held.host_state.indexed_seq != seq
                || held.host_state.indexed_marks != held.index_marks)
    }

    /// Whether the scheduler closes a held session, which the table asks
    /// under its lock once it has found that no request has the session's
    /// handle (see [`Namespaces::close_if`](crate::Namespaces::close_if)).
    /// The table never asks about a session that another writer fenced.
    ///
    /// A session that can't maintain its namespace any more closes at once:
    /// one that has ended, because its caller closed it, a put with an
    /// unknown outcome ended it, or it deleted its namespace, and one whose
    /// steps found the namespace gone in `run`. An open session closes when
    /// it is idle: its last open is older than `idle_session_close_after_ms`,
    /// it has published nothing since `run` began, and neither step has work
    /// left.
    ///
    /// A step that keeps failing has work left, so the session stays held
    /// and the scheduler retries the step on its backoff, until the backoff
    /// reaches its cap (see [`Self::backoff_at_cap`]). Then the session
    /// closes, and the step's work waits for the namespace's next session or
    /// a job.
    pub(super) fn close_due(&self, held: &HeldNamespace<SchedulerState>, run: Run) -> bool {
        let inner = &self.inner;
        if held.session_end().is_some() || run.namespace_gone {
            return true;
        }
        let state = &held.host_state;
        let idle_ms = inner
            .timer
            .monotonic_now_ms()
            .saturating_sub(held.last_opened_at_ms());
        idle_ms > inner.config.idle_session_close_after_ms.get()
            && held.handle.last_published_seq() == run.seq
            && (run.metadata_settled || self.backoff_at_cap(state.metadata_retry))
            && (!self.index_pending(held, run.seq) || self.backoff_at_cap(state.index_retry))
    }

    /// Closes the session of `entry`, the entry that the run's steps ran on,
    /// if the table still has it, no request has its handle, and
    /// [`Self::close_due`] says that it closes.
    async fn close_session(
        &self,
        namespace_id: &NamespaceId,
        entry: &Arc<Mutex<HeldNamespace<SchedulerState>>>,
        run: Run,
    ) -> loonfs::Result<()> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return Ok(());
        }
        inner
            .namespaces
            .close_if(namespace_id, entry, |held| self.close_due(held, run))
            .await
            .map(|_| ())
    }

    /// Starts the scheduler's two loops on the current Tokio runtime: a round
    /// at start and then every `round_interval_ms`, and the due steps of each
    /// held session every `maintenance_interval_ms`.
    /// [`serve_until_shutdown`](crate::serve_until_shutdown) starts them when
    /// the host starts serving. The loops run until the returned handle is
    /// stopped or dropped.
    pub fn start(&self) -> RunningScheduler {
        let inner = &self.inner;
        let config = &inner.config;
        let writer_builds = inner.namespaces.runtime().writer_builds();
        tracing::info!(
            maintenance_interval_ms = config.maintenance_interval_ms.get(),
            metadata_retry_interval_ms = config.metadata_retry_interval_ms.get(),
            round_interval_ms = config.round_interval_ms.get(),
            max_concurrent_maintenance = config.max_concurrent_maintenance.get(),
            makes_collection_pass = config.makes_collection_pass,
            sends_jobs = config.sends_jobs,
            writer_builds,
            builds_grep_index = inner.grep.is_some() && writer_builds,
            "maintenance scheduler started"
        );
        let scheduler = self.clone();
        RunningScheduler {
            scheduler: self.clone(),
            task: tokio::spawn(async move {
                tokio::join!(scheduler.run_rounds(), scheduler.run_sessions());
            }),
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the configured round interval, so time paces rounds and decides no outcome"
    )]
    async fn run_rounds(&self) {
        let inner = &self.inner;
        let mut interval =
            tokio::time::interval(Duration::from_millis(inner.config.round_interval_ms.get()));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                () = inner.stop.cancelled() => return,
                _ = interval.tick() => {}
            }
            self.run_round().await;
        }
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "the configured maintenance interval, so time paces session steps and decides no outcome"
    )]
    async fn run_sessions(&self) {
        let inner = &self.inner;
        let mut interval = tokio::time::interval(Duration::from_millis(
            inner.config.maintenance_interval_ms.get(),
        ));
        interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
        // Each interval starts the steps of every held session that has no
        // steps still pending or running, so a session runs one set of steps
        // at a time and the pending runs never outnumber the held sessions.
        // The pending runs are polled before an interval starts more. The set
        // of running steps skips a session whose steps a host's own call of
        // `run_due_steps` is running.
        let mut runs = FuturesUnordered::new();
        let mut running = HashSet::new();
        loop {
            tokio::select! {
                biased;
                () = inner.stop.cancelled() => break,
                Some(namespace_id) = runs.next() => {
                    running.remove(&namespace_id);
                }
                _ = interval.tick() => {
                    for namespace_id in self.held_ids() {
                        if running.insert(namespace_id.clone()) {
                            let run = self.run_session(namespace_id.clone());
                            runs.push(run.map(move |()| namespace_id).boxed());
                        }
                    }
                }
            }
        }
        // The running steps see the stop at their next check and return.
        while runs.next().await.is_some() {}
    }
}

/// One run of a namespace's steps in the scheduler's set of running steps.
/// Dropping it removes the namespace from the set.
struct RunningSteps<'scheduler> {
    inner: &'scheduler SchedulerInner,
    namespace_id: NamespaceId,
}

impl Drop for RunningSteps<'_> {
    fn drop(&mut self) {
        lock(&self.inner.running_steps).remove(&self.namespace_id);
    }
}

/// Walks the IDs of the held sessions, without cloning writer handles.
pub(super) fn held_ids(
    namespaces: &crate::Namespaces<SchedulerState>,
) -> impl Iterator<Item = NamespaceId> + '_ {
    let mut after = None;
    std::iter::from_fn(move || {
        let namespace_id = namespaces.next_held_id(after.as_ref())?;
        after = Some(namespace_id.clone());
        Some(namespace_id)
    })
}

/// Returns whether a held session's metadata step is due at `now_ms`: its
/// retry time has come. A step whose session's position shows nothing due
/// sends no store request, and a session that keeps no position loads it for
/// the step.
fn metadata_due(held: &HeldNamespace<SchedulerState>, now_ms: u64) -> bool {
    now_ms >= held.host_state.metadata_retry.retry_at_ms
}
