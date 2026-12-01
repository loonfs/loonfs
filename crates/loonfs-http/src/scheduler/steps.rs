//! The steps that the scheduler runs for each held session, the set of
//! sessions whose steps are running, and the two host intervals.

use super::retries::{CallFailure, MaintenanceCall};
use super::{contain, lock, RunningScheduler, Scheduler, SchedulerInner, SchedulerState};
use crate::state::HeldSession;
use crate::HeldNamespace;
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use loonfs::{CommitSeq, ErrorCode, MetadataMaintenanceOutcome, NamespaceId};
use std::collections::HashSet;
use std::time::Duration;
use tokio::sync::SemaphorePermit;
use tokio::time::MissedTickBehavior;

/// The step that the scheduler runs after the session's metadata step.
enum Due {
    Index,
    Close(Close),
}

/// Why the scheduler closes a session.
#[derive(Debug, Clone, Copy)]
enum Close {
    /// The session is idle, and nothing else is due. `metadata_settled` is
    /// whether the session's metadata needs no more steps: the metadata step
    /// in the same run found it caught up, or the session has no current
    /// writer position, so its metadata waits for a `metadata` operation.
    Idle { metadata_settled: bool },
    /// The session can't maintain its namespace any more, because it was
    /// closed, or its namespace is gone.
    Ended,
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

    /// Runs the session's metadata step, and then the first due step of
    /// index and close.
    ///
    /// The metadata step runs when its retry time has come and the session has
    /// a writer position, and once when the session's tail reaches the
    /// fold age that its last step reported, whatever the position (see
    /// [`metadata_due`]). A session without a position isn't writing,
    /// so otherwise its namespace's metadata waits for a `metadata`
    /// operation, as a namespace without a session does. A session that was
    /// closed, or whose namespace is gone, closes as soon as no caller has its
    /// handle. A session that another writer fenced gets no step and no
    /// close, so it stays in the table and the host doesn't claim the
    /// namespace back (see [`Namespaces`](crate::Namespaces)). The metadata step runs on the session's writable handle, which
    /// the step clones only while the session is open and drops before the
    /// close step.
    ///
    /// A close that fails or panics counts as a failed `close` call, and the
    /// next maintenance interval tries again.
    async fn run_session_steps(&self, namespace_id: &NamespaceId) {
        let inner = &self.inner;
        let Some(entry) = inner.namespaces.entry(namespace_id) else {
            return;
        };
        let (writer, seq, positioned, metadata_due) = {
            let held = lock(&entry);
            let positioned = held.handle.has_current_writer_position();
            (
                match held.session() {
                    HeldSession::Open(writer) => Some(writer),
                    HeldSession::Fenced => return,
                    HeldSession::Ending => None,
                },
                held.handle.last_published_seq(),
                positioned,
                metadata_due(&held, positioned, inner.timer.monotonic_now_ms()),
            )
        };
        let metadata = match &writer {
            Some(writer) if metadata_due => {
                Some(self.maintain_metadata(writer, namespace_id, &entry).await)
            }
            _ => None,
        };
        let open = writer.is_some();
        // The close step checks that the table's handle is the only one.
        drop(writer);
        let due = match metadata {
            _ if !open => Due::Close(Close::Ended),
            Some(Err(code)) if code.is_namespace_gone() => Due::Close(Close::Ended),
            metadata => {
                let metadata_settled = metadata.map_or(!positioned, |answer| {
                    answer == Ok(MetadataMaintenanceOutcome::CaughtUp)
                });
                let held = lock(&entry);
                let now_ms = inner.timer.monotonic_now_ms();
                if self.index_pending(&held, seq)
                    && now_ms >= held.host_state.index_retry.retry_at_ms
                {
                    Due::Index
                } else if metadata_settled || self.backoff_at_cap(held.host_state.metadata_retry) {
                    Due::Close(Close::Idle { metadata_settled })
                } else {
                    return;
                }
            }
        };
        // An index step that finds the namespace gone ends the session, as
        // the metadata step does.
        let close = match due {
            Due::Index => {
                let session = lock(&entry).session();
                match (&inner.grep, session) {
                    (Some(grep), HeldSession::Open(writer)) => self
                        .maintain_index(grep, &writer, namespace_id, &entry, seq)
                        .await
                        .is_err_and(ErrorCode::is_namespace_gone)
                        .then_some(Close::Ended),
                    _ => None,
                }
            }
            Due::Close(close) => Some(close),
        };
        if let Some(close) = close {
            let result = contain(
                self.close_session(namespace_id, seq, close)
                    .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
            )
            .await;
            self.record_step(namespace_id, &entry, MaintenanceCall::Close, result, 0);
        }
    }

    /// Whether an index step is pending for a held session at `seq`: this
    /// host builds the grep index, its runtime's writer sessions build (see
    /// [`LoonFs::writer_builds`](loonfs::LoonFs::writer_builds)), and the
    /// index is marked dirty or the scheduler last brought it up to date at
    /// another seq.
    fn index_pending(&self, held: &HeldNamespace<SchedulerState>, seq: Option<CommitSeq>) -> bool {
        let inner = &self.inner;
        inner.grep.is_some()
            && inner.namespaces.runtime().writer_builds()
            && (held.index_dirty || held.host_state.indexed_seq != seq)
    }

    /// Closes the session if no caller has its handle and, for
    /// [`Close::Idle`], it's still idle with nothing due.
    async fn close_session(
        &self,
        namespace_id: &NamespaceId,
        seq: Option<CommitSeq>,
        close: Close,
    ) -> loonfs::Result<()> {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return Ok(());
        }
        match close {
            Close::Ended => {
                inner
                    .namespaces
                    .close_if_idle(namespace_id, seq, 0, |_| true)
                    .await
            }
            Close::Idle { metadata_settled } => {
                inner
                    .namespaces
                    .close_if_idle(
                        namespace_id,
                        seq,
                        inner.config.idle_session_close_after_ms.get(),
                        |held| {
                            // A failing step keeps an idle session held, so
                            // the scheduler retries the step on its backoff,
                            // until its backoff reaches the cap. Then the
                            // session closes, and its work waits for the
                            // namespace's next session or an operation.
                            let at_cap = |call: MaintenanceCall| {
                                call.retry(&held.host_state)
                                    .is_some_and(|retry| self.backoff_at_cap(retry))
                            };
                            (metadata_settled || at_cap(MaintenanceCall::Metadata))
                                && (!self.index_pending(held, seq)
                                    || at_cap(MaintenanceCall::GrepIndex))
                        },
                    )
                    .await
            }
        }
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
            collection_pass = config.collection_pass,
            send_operations = config.send_operations,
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
/// retry time has come, and the session has a writer position, or
/// its tail has reached the fold age that its last step reported, or
/// the session has committed since its last step. A step without a position
/// reads the store, so it runs only for that fold, or once to date a
/// tail that no step has seen, and its own report replaces the due time.
fn metadata_due(held: &HeldNamespace<SchedulerState>, positioned: bool, now_ms: u64) -> bool {
    let state = &held.host_state;
    now_ms >= state.metadata_retry.retry_at_ms
        && (positioned
            || held.handle.last_published_seq() != state.last_step_seq
            || state
                .fold_due_at_ms
                .is_some_and(|due_at_ms| now_ms >= due_at_ms))
}
