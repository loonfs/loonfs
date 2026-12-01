//! The operations that a round sends to each namespace that it lists, from
//! the items of the namespace's due report.

use super::contain;
use super::retries::{CallFailure, MaintenanceCall};
use super::{GrepIndexing, Scheduler};
use crate::state::{run_as_writer, WriterRequestHandle};
use crate::WriterSessions;
use futures::FutureExt as _;
use loonfs::{AdvanceRetentionFloorOptions, NamespaceId, RetentionTarget};
use loonfs_types::{DueMaintenance, FoldDue, RetentionAdvanceDue};
use std::future::Future;
use std::sync::Arc;

impl Scheduler {
    /// Reads the items of the namespace's due report and sends the namespace
    /// one operation for each item that is due now, each through the table
    /// of sessions as the HTTP API sends a request.
    ///
    /// The round reads the report's two parts on their own, because it acts
    /// on each item on its own. The fold, compaction and retention items come
    /// from [`Maintenance::due_maintenance`](loonfs::Maintenance::due_maintenance),
    /// whose failure is a failed `metadata` call that ends those operations,
    /// and the index item comes from [`GrepIndexing::index_due`](super::GrepIndexing::index_due),
    /// whose failure is a failed `grep_index` call that ends only the index
    /// work. Neither failure stops the other part's operations. A namespace
    /// that the first read finds deleted or missing gets no operation and no
    /// index read, and that isn't a failure.
    ///
    /// A fold or a compaction unit gets a `metadata` operation. When the
    /// runtime's writer sessions don't build (see
    /// [`LoonFs::writer_builds`](loonfs::LoonFs::writer_builds)), only a fold
    /// that is due now gets one, and the round reads no index item, so it
    /// opens no session for work that the session wouldn't do. A retention
    /// advance under the namespace's window that is due now, or whose time
    /// has passed, gets an advance after the metadata operation. A time that
    /// has passed means that a commit old enough for the window is still in
    /// the WAL tail, where the fold is due too, and an advance reads only
    /// folded commits, so the advance moves the floor once the metadata
    /// operation has folded that commit. Index work opens the namespace's
    /// session and marks its index, so the session stays open after the
    /// operation's handle is dropped and the session's next index step
    /// builds.
    pub(super) async fn send_operations(&self, namespace_id: &NamespaceId) {
        let inner = &self.inner;
        let Some(due) = self.read_due_maintenance(namespace_id).await else {
            return;
        };
        let stop = &inner.stop;
        let builds = inner.namespaces.runtime().writer_builds();
        if due.fold == FoldDue::Now || (due.compaction_due && builds) {
            self.send(
                namespace_id,
                MaintenanceCall::Metadata,
                |namespace| async move {
                    namespace
                        .maintain_metadata_while_due(stop)
                        .await
                        .map(|_| ())
                },
            )
            .await;
        }
        if retention_advance_due(due.retention_advance, inner.maintenance.now_ms()) {
            let options = &AdvanceRetentionFloorOptions {
                target: RetentionTarget::Window,
            };
            self.send(
                namespace_id,
                MaintenanceCall::Retention,
                |namespace| async move {
                    namespace
                        .advance_retention_floor_with_options(options)
                        .await
                        .map(|_| ())
                },
            )
            .await;
        }
        let Some(grep) = inner.grep.as_ref().filter(|_| builds) else {
            return;
        };
        if self.read_index_due(grep, namespace_id).await == Some(true) {
            let sessions = &inner.namespaces;
            self.send(
                namespace_id,
                MaintenanceCall::GrepIndex,
                |namespace| async move {
                    sessions.mark_index_dirty(namespace.id());
                    Ok(())
                },
            )
            .await;
        }
    }

    /// Reads the fold, compaction and retention items of the namespace's due
    /// report. Returns `None` when the read failed, which counts as a failed
    /// `metadata` call, or when it found the namespace deleted or missing,
    /// which isn't a failure.
    async fn read_due_maintenance(&self, namespace_id: &NamespaceId) -> Option<DueMaintenance> {
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future that the read awaits.
        let due = contain(
            self.inner
                .maintenance
                .due_maintenance(namespace_id)
                .boxed()
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        self.record_call(namespace_id, MaintenanceCall::Metadata, due)
    }

    /// Reads whether the namespace's grep index has work, the index item of
    /// its due report. Returns `None` when the read failed, which counts as a
    /// failed `grep_index` call.
    async fn read_index_due(
        &self,
        grep: &GrepIndexing,
        namespace_id: &NamespaceId,
    ) -> Option<bool> {
        let due = contain(
            grep.index_due(namespace_id)
                .boxed()
                .map(|result| result.map_err(|error| CallFailure::error(error.code(), error))),
        )
        .await;
        self.record_call(namespace_id, MaintenanceCall::GrepIndex, due)
    }

    /// Sends one operation to the namespace through the table of sessions,
    /// in the context of the runtime that the table opens sessions with, and
    /// records its failure as a failed `call`. The operation runs once more
    /// in a new session when the first attempt returns `writer_fenced`, as a
    /// request does, and the new session claims the namespace back. After
    /// the [`Scheduler`] is stopped, sends nothing.
    async fn send<F>(
        &self,
        namespace_id: &NamespaceId,
        call: MaintenanceCall,
        operation: impl FnMut(WriterRequestHandle) -> F + Send,
    ) where
        F: Future<Output = loonfs::Result<()>> + Send,
    {
        let inner = &self.inner;
        if inner.stop.is_cancelled() {
            return;
        }
        let sessions: Arc<dyn WriterSessions> = inner.namespaces.clone();
        let context = inner.namespaces.runtime().context();
        // Boxed so the spawned scheduler's `Send` check does not recurse
        // through every engine future that the operation awaits.
        let result = contain(
            run_as_writer(&sessions, namespace_id, context, operation)
                .boxed()
                .map(|result| {
                    result.map_err(|error: loonfs::Error| CallFailure::error(error.code(), error))
                }),
        )
        .await;
        self.record_call(namespace_id, call, result);
    }
}

/// Returns whether an advance under the namespace's window moves the floor
/// at `now_ms`, from the due report's item: now, or at a time that has
/// passed.
fn retention_advance_due(due: RetentionAdvanceDue, now_ms: u64) -> bool {
    match due {
        RetentionAdvanceDue::Now => true,
        RetentionAdvanceDue::At { due_at_ms } => due_at_ms <= now_ms,
        RetentionAdvanceDue::OnCommit
        | RetentionAdvanceDue::NoWindow
        | RetentionAdvanceDue::Unknown => false,
    }
}
