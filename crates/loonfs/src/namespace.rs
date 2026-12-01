//! The handle for one namespace, in a read-only or a writable mode, and its
//! writer session.

use crate::publisher::{NamespaceSession, NamespaceSessionStatus};
use crate::runtime_core::RuntimeCore;
use crate::trace::{self, operation_span};
use crate::{CommitSeq, Consistency, LoonFs, Mode, NamespaceId, ReadOnly, Result, Writable};
use loonfs_core::NamespaceWriterEngine;
use loonfs_types::{ActorId, Context};
use std::fmt;
use std::sync::Arc;

mod builds;
mod content_preparation;
mod lifecycle;
mod maintenance;
mod merges;
mod reads;
mod reads_by_inode;
mod rebases;
mod revisions;
mod snapshots;
mod uploads;
mod writes;
mod writes_by_inode;

pub use merges::MergeReport;

/// One namespace.
///
/// Every mode reads it, runs its uploads, and extends and deletes its
/// snapshots. Only [`Writable`] publishes to it.
///
/// Methods on this handle take no namespace id. The mode `M` is the only
/// difference between the two kinds of handle.
///
/// A `Namespace<ReadOnly>` comes from [`LoonFs::namespace`] or from
/// [`Self::read_only`]. It owns no writer session and no writer epoch, so
/// creating one does no IO and clones are cheap. Read-only handles on many
/// nodes need no coordination with the node that writes.
///
/// A `Namespace<Writable>` comes from [`LoonFs::open_namespace`] and is the
/// namespace's writer session: one publication queue, one WAL-tail fold, one
/// metadata compaction that each published fold starts, and the writer epoch
/// that the session's first publish acquires. It shares the runtime's store
/// client, caches, admission limits, execution budget, and shutdown.
///
/// The host that keeps a writable handle owns the session. Clones share it,
/// and the session stays open while any clone exists. [`Namespace::close`] ends
/// it and waits for the work it admitted. Dropping the last clone also ends
/// it: work already admitted still publishes, and opening the namespace
/// again before that work finishes returns the same session. Once a session
/// has ended, the next [`LoonFs::open_namespace`] starts a new one, and its
/// first publish acquires a new writer epoch. The runtime never opens a
/// session by itself and never closes one to make room for another.
/// A fenced session stays dead through every clone. Opening again returns
/// the session's `writer_fenced` while its work ends, then starts a new
/// session even if clones of the dead session still exist.
///
/// A mutation records the handle's actor, which [`Self::with_actor`] sets,
/// and fails with `invalid_request` on a handle without one.
///
/// A read through a handle reads the live head at the handle's
/// consistency, which is `eventual` on a new handle. [`Self::strong`] returns
/// a copy of the handle whose reads are `strong`, and a read view from that
/// copy confirms the head before it captures it. A snapshot is read through
/// [`Self::read_view_at_snapshot`].
#[derive(Clone)]
pub struct Namespace<M: Mode> {
    pub(crate) core: RuntimeCore,
    pub(crate) namespace_id: NamespaceId,
    pub(crate) mode: M,
    /// How recently each read through this handle confirms the live head.
    pub(crate) consistency: Consistency,
    /// The writer session in the writable mode. The mode type is shared with
    /// [`LoonFs`], which has no session, so the session lives here.
    session: M::Session,
}

impl<M: Mode + fmt::Debug> fmt::Debug for Namespace<M> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Namespace")
            .field("namespace_id", &self.namespace_id)
            .field("mode", &self.mode)
            .finish_non_exhaustive()
    }
}

impl<M: Mode> Namespace<M> {
    /// Returns the id of the namespace this handle acts on.
    pub fn id(&self) -> &NamespaceId {
        &self.namespace_id
    }

    /// Returns the context this handle acts in: the service context, which
    /// checks no rights, or a subject's principals.
    pub fn context(&self) -> Context {
        self.core.context()
    }

    /// Clones this handle with the context that its reads and, on a writable
    /// handle, its commits act in.
    pub fn with_context(&self, context: Context) -> Self
    where
        M: Clone,
    {
        Self {
            core: self.core.with_context(&context),
            ..self.clone()
        }
    }

    /// Returns the actor that this handle's commits, uploads, merges, and
    /// replays record.
    pub fn actor(&self) -> Option<&ActorId> {
        self.core.actor()
    }

    /// Clones this handle with the actor that its commits, uploads, merges,
    /// and replays record.
    ///
    /// A copy of a writable handle shares its writer session.
    pub fn with_actor(&self, actor: ActorId) -> Self
    where
        M: Clone,
    {
        Self {
            core: self.core.with_actor(actor),
            ..self.clone()
        }
    }

    /// Returns a copy of this handle whose reads confirm the live head
    /// before they read, as a `strong` read does.
    ///
    /// A copy of a writable handle shares its writer session.
    pub fn strong(&self) -> Self
    where
        M: Clone,
    {
        Self {
            consistency: Consistency::Strong,
            ..self.clone()
        }
    }

    /// Returns a handle on the same namespace, for the same subject, that has
    /// no writer session and reads at this handle's consistency.
    ///
    /// Keeping it does not keep a session open.
    pub fn read_only(&self) -> Namespace<ReadOnly> {
        Namespace {
            consistency: self.consistency,
            ..Namespace::new(self.core.clone(), self.namespace_id.clone())
        }
    }
}

impl Namespace<ReadOnly> {
    pub(crate) fn new(core: RuntimeCore, namespace_id: NamespaceId) -> Self {
        Self {
            core,
            namespace_id,
            mode: ReadOnly,
            consistency: Consistency::Eventual,
            session: (),
        }
    }
}

impl Namespace<Writable> {
    pub(crate) fn open(runtime: &LoonFs<Writable>, session: Arc<NamespaceSession>) -> Self {
        Self {
            core: runtime.core.clone(),
            namespace_id: session.namespace_id().clone(),
            mode: runtime.mode.clone(),
            consistency: Consistency::Eventual,
            session,
        }
    }

    /// A mutating engine that commits as this session's writer ID.
    pub(crate) fn engine(&self) -> NamespaceWriterEngine<crate::SharedObjectStore> {
        self.core
            .writer_engine(&self.mode.writer.writer_id, &self.namespace_id)
    }

    pub(crate) fn session(&self) -> &NamespaceSession {
        &self.session
    }

    /// Returns the state of this handle's writer session.
    pub fn session_status(&self) -> NamespaceSessionStatus {
        self.session().state()
    }

    /// Returns the highest seq this session has committed, or `None` before its
    /// first commit.
    ///
    /// Reads memory only. A commit from another session or another process does
    /// not change it.
    pub fn last_published_seq(&self) -> Option<CommitSeq> {
        self.session().last_published_seq()
    }

    /// Returns whether this session has a writer position.
    ///
    /// A session has no position before its first publish, and loses it
    /// after a change that it can't follow, or a check that finds its
    /// manifest at or below the manifest boundary. A fold or a compaction that the
    /// session's position shows to be not due costs no store requests. Reads
    /// memory only. This is a hook for a host that runs its own maintenance
    /// steps.
    pub fn has_current_writer_position(&self) -> bool {
        self.session().has_current_writer_position()
    }

    /// Returns whether this session has its writer epoch, which the session's
    /// first publication claims.
    ///
    /// A session without its epoch never claimed the namespace, or lost the
    /// epoch to another writer's claim, to a put whose outcome is unknown, or
    /// to the namespace's deletion, so its next publication claims. A session
    /// can keep its epoch after it loses its position. Reads memory only.
    /// This is a hook for a host that keeps sessions open, such as the
    /// `loonfs-http` table, which closes an unused session without its epoch.
    pub fn has_writer_epoch(&self) -> bool {
        self.session().has_writer_epoch()
    }

    /// Returns whether this is the only handle on its writer session.
    ///
    /// Hosts must prevent concurrent opens while using this check to close it.
    pub fn is_exclusively_held(&self) -> bool {
        Arc::strong_count(&self.session) == 1
    }

    /// Waits for this session's fold task to end, and returns at once if no
    /// fold is running.
    ///
    /// A session starts a fold when a publish leaves its WAL tail over the
    /// fold trigger
    /// ([`FOLD_AT_WAL_OBJECTS`](loonfs_core::limits::FOLD_AT_WAL_OBJECTS) WAL
    /// objects, [`FOLD_AT_WAL_BYTES`](loonfs_core::limits::FOLD_AT_WAL_BYTES)
    /// of unfolded WAL bytes, or a quarter of the inline tail limit in inline
    /// content bytes from
    /// [`fold_at_inline_bytes`](loonfs_core::limits::fold_at_inline_bytes)).
    /// The fold task folds again while the tail that its
    /// last fold left is over the trigger, so the wait usually ends with the
    /// tail under the trigger, and commits published during the wait can keep
    /// the task folding. The task also ends after a fold that fails, or that
    /// finds that another process already folded the tail, so the tail can
    /// still be over the trigger when this returns.
    ///
    /// This doesn't start a fold, and it doesn't wait for the metadata
    /// compaction that a fold starts.
    /// [`Self::fold_wal`] folds the tail now, and [`LoonFs::drain`] also
    /// waits for the compaction.
    pub async fn wait_for_fold(&self) -> Result<()> {
        trace::in_operation(
            operation_span!(self.core, "wait_for_fold", self.namespace_id),
            self.session().wait_for_fold(),
        )
        .await
    }
}
