//! The order in which a process that hosts the HTTP API shuts down.

use crate::{HttpState, RequestLimit, Scheduler};
use futures::future::BoxFuture;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

/// Serves with the listener that `serve` builds until `shutdown` resolves,
/// then shuts the host down within `shutdown_deadline_ms`.
///
/// The shutdown runs in the order that lets each open writer session fold its
/// tail.
///
/// The host passes a scheduler that it hasn't started, because this call
/// starts the scheduler's loops itself. `serve` receives a future that
/// resolves when the listener should stop accepting connections, and returns
/// the host's listener with the router that it serves, which returns once it
/// has stopped accepting and its accepted connections have closed. With
/// `axum::serve`, the host passes the future to `with_graceful_shutdown`.
/// `shutdown` is the host's trigger, such as a signal. When `shutdown`
/// resolves, this call:
///
/// 1. Cancels the scheduler and closes the runtime's admission, in one
///    synchronous step, so `/readiness` returns 503 `shutting_down` before the
///    drain waits. The scheduler is cancelled first, so none of its runs finds
///    the sessions left by the admission close and tries to close them itself.
/// 2. Waits for the requests that [`HttpState::request_limit`] admitted, while
///    the listener still accepts, so a probe is answered during the drain and
///    a new request is refused with `shutting_down`. A host without a request
///    limit drains nothing here.
/// 3. Resolves the future that `serve` received and waits for the listener
///    to return.
/// 4. Stops the scheduler with [`RunningScheduler::stop`](crate::RunningScheduler::stop),
///    which waits for its running steps.
/// 5. Calls [`LoonFs::shutdown`](loonfs::LoonFs::shutdown), which closes each
///    open session with its fold, so the next writer's claim finds the tail
///    folded.
/// 6. Closes the runtime's metadata cache, once nothing reads through it, so
///    the SSD tier can write the blocks it queued and stop.
///
/// The deadline starts when `shutdown` resolves and bounds steps 2 to 5. At
/// the deadline, the drain stops waiting and the listener's future is
/// dropped, the scheduler's running steps are dropped, and a close still
/// running is dropped and leaves its tail for the next writer's claim, as a
/// process that dies does. [`LoonFs::drain`](loonfs::LoonFs::drain) then
/// waits for the admitted work without a fold, and that wait isn't bounded.
/// Each expired step logs a warning that includes `shutdown_deadline_ms`, and
/// none makes the shutdown fail.
///
/// What a dropped listener does with its open connections depends on the
/// listener. A listener whose future runs its connections, as
/// `loonfs-server`'s does, ends them and their requests when it's dropped.
/// `axum::serve` runs each connection in a task of its own, so its requests
/// keep running until the process exits. Either way, the runtime keeps its
/// state correct, because its admission is closed (a new mutation or open
/// fails with `shutting_down`) and its drain waits for the work it admitted.
/// A host that needs the connections ended at the deadline uses a listener
/// that ends them when it's dropped, or aborts their tasks itself.
///
/// A host that drops this call's future before `shutdown` resolves, such as
/// one that aborts the task that serves, stops the scheduler's loops with it
/// and leaves the runtime open, so the host can serve again with the same
/// state and scheduler.
///
/// Returns the error of the runtime's shutdown or drain, or of the
/// scheduler's stop.
#[expect(
    clippy::disallowed_methods,
    reason = "monotonic time is used only to limit graceful shutdown"
)]
pub async fn serve_until_shutdown<F>(
    state: &HttpState,
    scheduler: &Scheduler,
    shutdown_deadline_ms: u64,
    serve: impl FnOnce(BoxFuture<'static, ()>) -> F,
    shutdown: impl Future<Output = ()>,
) -> loonfs::Result<()>
where
    F: Future<Output = ()>,
{
    let runtime = &state.runtime;
    let running = scheduler.start();
    let (stop_accepting_tx, stop_accepting_rx) = tokio::sync::oneshot::channel::<()>();
    let mut serving = Box::pin(serve(Box::pin(async move {
        let _ = stop_accepting_rx.await;
    })));
    let mut shutdown = Box::pin(shutdown);
    // The budget starts when shutdown fires. It does not limit uptime.
    let deadline_from_now = || {
        Box::pin(tokio::time::sleep_until(
            tokio::time::Instant::now() + Duration::from_millis(shutdown_deadline_ms),
        ))
    };
    let mut deadline = tokio::select! {
        () = serving.as_mut() => deadline_from_now(),
        () = shutdown.as_mut() => {
            // This is synchronous so readiness changes before the drain waits.
            // The scheduler stops first, so none of its runs finds the sessions
            // closed by the admission close and tries to close them itself.
            scheduler.cancel();
            runtime.close_admission();
            let mut deadline = deadline_from_now();
            drain_with_deadline(
                serving.as_mut(),
                state.request_limit(),
                move || {
                    let _ = stop_accepting_tx.send(());
                },
                deadline.as_mut(),
                shutdown_deadline_ms,
            )
            .await;
            deadline
        }
    };
    // Dropping the listener ends the connections that a passed deadline left
    // behind, and with them their requests.
    drop(serving);
    // The scheduler waits under the same deadline, and is aborted when the
    // deadline ends.
    let stopped = running.stop(deadline.as_mut(), shutdown_deadline_ms).await;
    // The runtime closes its sessions, each with its fold, under what is left
    // of the deadline. A close still running at the deadline is dropped and
    // leaves its tail for the next writer's claim, as a process that dies
    // does, and the drain then waits for the admitted work without a fold.
    let runtime_settled = tokio::select! {
        biased;
        settled = runtime.shutdown() => settled,
        () = deadline.as_mut() => {
            tracing::warn!(
                shutdown_deadline_ms,
                "shutdown deadline passed before the writer sessions closed; the tails they \
                 hadn't folded stay unfolded"
            );
            runtime.drain().await
        }
    };
    // Nothing reads through the cache any more, so the SSD tier can write
    // the blocks it queued and stop.
    runtime.metadata_cache().close().await;
    runtime_settled.and(stopped)
}

async fn drain_with_deadline<S>(
    mut serving: Pin<&mut S>,
    requests: Option<&RequestLimit>,
    close_listener: impl FnOnce(),
    mut deadline: Pin<&mut tokio::time::Sleep>,
    shutdown_deadline_ms: u64,
) where
    S: Future<Output = ()> + ?Sized,
{
    let deadline_passed = tokio::select! {
        () = serving.as_mut() => return,
        () = async {
            if let Some(requests) = requests {
                requests.settle().await;
            }
        } => false,
        () = deadline.as_mut() => true,
    };
    close_listener();
    if !deadline_passed {
        tokio::select! {
            () = serving.as_mut() => return,
            () = deadline.as_mut() => {}
        }
    }
    tracing::warn!(
        shutdown_deadline_ms,
        "graceful drain deadline passed; remaining requests are abandoned"
    );
}

#[cfg(test)]
mod tests;
