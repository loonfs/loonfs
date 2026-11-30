//! How the scheduler records each call's outcome on a held namespace, and
//! when it makes a failed call again.

use crate::scheduler::lock;
use crate::scheduler::Scheduler;
use crate::scheduler::SchedulerState;
use crate::scheduler::StepRetry;
use crate::scheduler::MAX_STEP_BACKOFF_MS;

use crate::HeldNamespace;
use loonfs::{ErrorCode, NamespaceId, PoolId};

use std::sync::Mutex;

/// How one call failed on one namespace.
pub(super) enum CallFailure {
    /// The call returned an error.
    Error { code: ErrorCode, error: String },
    /// The call panicked, which counts as a `server_error` failure.
    Panic { panic: String },
}

impl CallFailure {
    pub(super) fn error(code: ErrorCode, error: impl std::fmt::Display) -> Self {
        Self::Error {
            code,
            error: error.to_string(),
        }
    }

    pub(super) fn code(&self) -> ErrorCode {
        match self {
            Self::Error { code, .. } => *code,
            Self::Panic { .. } => ErrorCode::ServerError,
        }
    }

    /// Whether the failure counts against the call. A namespace that is
    /// gone, or a host that is shutting down, doesn't.
    fn counts(&self) -> bool {
        !self.namespace_gone() && self.code() != ErrorCode::ShuttingDown
    }

    /// Whether the failure says that the namespace is gone, which ends a
    /// held session's maintenance of it.
    pub(super) fn namespace_gone(&self) -> bool {
        self.code().is_namespace_gone()
    }
}

/// Where a call stands on a held namespace after one attempt.
#[derive(Debug, Clone, Copy)]
struct Retry {
    /// Failures in a row before the attempt.
    failures_before: u32,
    /// Failures in a row after it, zero when it didn't fail.
    attempts: u32,
    /// How long the scheduler waits before it makes the call again.
    wait_ms: u64,
}

/// The calls that a session's steps and a round make. Failures are counted
/// by these names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MaintenanceCall {
    /// A session's metadata step, or a round's `metadata` operation. A
    /// round's read of a namespace's fold, compaction and retention items
    /// counts as this call too, because those operations wait for it.
    Metadata,
    /// A session's index step, a round's read of a namespace's index item, or
    /// a round's open of the session of a namespace with index work.
    GrepIndex,
    /// The garbage collection of a namespace, which only a round's
    /// collection pass makes. It also collects the segments of extensions
    /// such as the grep index.
    Gc,
    /// The retention advance, which only a round's operations make.
    Retention,
    /// The garbage collection of a pool, which only a round's collection
    /// pass makes.
    PoolGc,
    /// The close of a session, which the session's steps make. It keeps no
    /// retry state, because the next maintenance interval tries it again.
    Close,
}

impl MaintenanceCall {
    pub(super) const ALL: [Self; 6] = [
        Self::Metadata,
        Self::GrepIndex,
        Self::Gc,
        Self::Retention,
        Self::PoolGc,
        Self::Close,
    ];

    pub(super) fn as_str(self) -> &'static str {
        match self {
            Self::Metadata => "metadata",
            Self::GrepIndex => "grep_index",
            Self::Gc => "gc",
            Self::Retention => "retention",
            Self::PoolGc => "pool_gc",
            Self::Close => "close",
        }
    }

    /// The call's retry state on a held entry. The collection and the
    /// retention advance keep none, because the session steps never make or
    /// retry them, so a failed one waits for the next round, as every call
    /// of a round does.
    pub(super) fn retry(self, state: &SchedulerState) -> Option<StepRetry> {
        match self {
            Self::Metadata => Some(state.metadata_retry),
            Self::GrepIndex => Some(state.index_retry),
            Self::Gc | Self::Retention | Self::PoolGc | Self::Close => None,
        }
    }

    fn retry_mut(self, state: &mut SchedulerState) -> Option<&mut StepRetry> {
        match self {
            Self::Metadata => Some(&mut state.metadata_retry),
            Self::GrepIndex => Some(&mut state.index_retry),
            Self::Gc | Self::Retention | Self::PoolGc | Self::Close => None,
        }
    }
}

impl Scheduler {
    /// Whether `retry` is a call that keeps failing on a held namespace and
    /// whose backoff has reached [`MAX_STEP_BACKOFF_MS`]. An idle session
    /// doesn't wait for such a call before it closes. Below the cap, the
    /// session stays held so that the scheduler retries the call on its
    /// backoff.
    pub(super) fn backoff_at_cap(&self, retry: StepRetry) -> bool {
        retry.attempts > 0
            && backoff_ms(self.first_backoff_ms(), retry.attempts) >= MAX_STEP_BACKOFF_MS
    }

    /// The backoff after a call's first failure: one maintenance interval.
    fn first_backoff_ms(&self) -> u64 {
        self.inner.config.maintenance_interval_ms.get()
    }

    /// Records how one step of a held session ended, sets when the session's
    /// steps make the call again (see [`Self::schedule`]), and returns the
    /// call's output when it succeeded. A failure counts in `call_failures`,
    /// and no code ends the scheduler's maintenance of a namespace.
    pub(super) fn record_step<T>(
        &self,
        namespace_id: &NamespaceId,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
        call: MaintenanceCall,
        result: Result<T, CallFailure>,
        work_wait_ms: u64,
    ) -> Option<T> {
        let (output, failure) = split(result);
        let retry = self.schedule(entry, call, failure.is_some(), work_wait_ms);
        match (&failure, retry) {
            (Some(failure), retry) => self.record_failure(namespace_id, call, failure, retry),
            (None, Some(retry)) if output.is_some() && retry.failures_before > 0 => {
                tracing::info!(
                    namespace_id = %namespace_id,
                    call = call.as_str(),
                    attempts = retry.failures_before,
                    "maintenance call succeeded after failing; its backoff is cleared"
                );
            }
            (None, _) => {}
        }
        output
    }

    /// Records how one call of a round ended on a namespace, and returns the
    /// call's output when it succeeded. The call keeps no retry state,
    /// because the next round is its retry. A failure counts in
    /// `call_failures`.
    pub(super) fn record_call<T>(
        &self,
        namespace_id: &NamespaceId,
        call: MaintenanceCall,
        result: Result<T, CallFailure>,
    ) -> Option<T> {
        let (output, failure) = split(result);
        if let Some(failure) = &failure {
            self.record_failure(namespace_id, call, failure, None);
        }
        output
    }

    /// Sets when the scheduler next makes `call` on a held namespace, the one
    /// place that computes it. Returns `None` for a call that keeps no retry
    /// state.
    ///
    /// The call waits `work_wait_ms`, the wait its own work asks for. After
    /// a failure, it waits the later of that and its failure backoff
    /// ([`backoff_ms`]), so a failed metadata call, whose work remains, waits
    /// at least `metadata_retry_interval_ms`.
    fn schedule(
        &self,
        entry: &Mutex<HeldNamespace<SchedulerState>>,
        call: MaintenanceCall,
        failed: bool,
        work_wait_ms: u64,
    ) -> Option<Retry> {
        let now_ms = self.inner.timer.monotonic_now_ms();
        let first_backoff_ms = self.first_backoff_ms();
        let mut held = lock(entry);
        let state = call.retry_mut(&mut held.host_state)?;
        let failures_before = state.attempts;
        let (attempts, wait_ms) = if failed {
            let attempts = failures_before.saturating_add(1);
            let backoff_ms = backoff_ms(first_backoff_ms, attempts);
            (attempts, work_wait_ms.max(backoff_ms))
        } else {
            (0, work_wait_ms)
        };
        *state = StepRetry {
            retry_at_ms: now_ms.saturating_add(wait_ms),
            attempts,
        };
        Some(Retry {
            failures_before,
            attempts,
            wait_ms,
        })
    }

    /// Counts a failed call, and logs it with where the call stands on a
    /// held namespace.
    ///
    /// On a held namespace, the first failure in a row logs at error level
    /// and later ones at warning level, and the doubling backoff limits how
    /// often they repeat. A round's calls have no retry state, because the
    /// next round is their retry. Each round that finds one failing logs one
    /// error line, so the namespace logs once per `round_interval_ms` (a day
    /// by default). The rule of logging a repeating failure once allows one
    /// line per interval, so a failure that's retried once a day can log on
    /// every retry. Every panic logs at error level.
    fn record_failure(
        &self,
        namespace_id: &NamespaceId,
        call: MaintenanceCall,
        failure: &CallFailure,
        retry: Option<Retry>,
    ) {
        let metrics = &self.inner.metrics;
        metrics.call_failures[call as usize].increment(1);
        let code = failure.code();
        let attempts = retry.map(|retry| retry.attempts);
        let retry_after_ms = retry.map(|retry| retry.wait_ms);
        match failure {
            CallFailure::Panic { panic } => {
                metrics.panics.increment(1);
                tracing::error!(
                    namespace_id = %namespace_id,
                    call = call.as_str(),
                    code = %code,
                    attempts,
                    retry_after_ms,
                    panic = panic.as_str(),
                    "maintenance call panicked; the scheduler retries it"
                );
            }
            CallFailure::Error { error, .. } if attempts.is_none_or(|attempts| attempts == 1) => {
                tracing::error!(
                    namespace_id = %namespace_id,
                    call = call.as_str(),
                    code = %code,
                    attempts,
                    retry_after_ms,
                    error = error.as_str(),
                    "maintenance call failed; the scheduler retries it"
                );
            }
            CallFailure::Error { error, .. } => tracing::warn!(
                namespace_id = %namespace_id,
                call = call.as_str(),
                code = %code,
                attempts,
                retry_after_ms,
                error = error.as_str(),
                "maintenance call failed again; the scheduler retries it"
            ),
        }
    }
}

impl Scheduler {
    /// Counts a failed collection of a pool and logs it at error level. A
    /// pool has no retry state, because the next round is its retry.
    pub(super) fn record_pool_failure(&self, pool_id: &PoolId, failure: &CallFailure) {
        let metrics = &self.inner.metrics;
        let call = MaintenanceCall::PoolGc;
        metrics.call_failures[call as usize].increment(1);
        let code = failure.code();
        match failure {
            CallFailure::Panic { panic } => {
                metrics.panics.increment(1);
                tracing::error!(
                    pool_id = %pool_id,
                    call = call.as_str(),
                    code = %code,
                    panic = panic.as_str(),
                    "maintenance call panicked; the next round retries it"
                );
            }
            CallFailure::Error { error, .. } => tracing::error!(
                pool_id = %pool_id,
                call = call.as_str(),
                code = %code,
                error = error.as_str(),
                "maintenance call failed; the next round retries it"
            ),
        }
    }
}

/// Splits a call's result into its output and the failure that counts
/// against the call (see [`CallFailure::counts`]).
fn split<T>(result: Result<T, CallFailure>) -> (Option<T>, Option<CallFailure>) {
    match result {
        Ok(output) => (Some(output), None),
        Err(failure) => (None, Some(failure).filter(CallFailure::counts)),
    }
}

/// The failure backoff after the `attempts`th failure in a row:
/// `first_backoff_ms`, doubled for each failure after the first, at most
/// [`MAX_STEP_BACKOFF_MS`].
pub(super) fn backoff_ms(first_backoff_ms: u64, attempts: u32) -> u64 {
    loonfs_types::doubling_backoff_ms(first_backoff_ms, attempts, MAX_STEP_BACKOFF_MS)
}
