//! A [`Namespace`] handle's lifecycle: deletion, closing the writer session,
//! the administrator check, and administrator recovery.

use crate::pinned_read::PinnedRead;
use crate::runtime_core::HeadConfirmation;
use crate::trace::{self, operation_span};
use crate::{
    CloseNamespaceReport, DeleteNamespaceOptions, DeleteNamespaceResponse, Namespace, Result,
    Writable,
};
use loonfs_core::Administrator;

/// A pinned read of a namespace's head, and the proof that the reader
/// administers the namespace, as [`Namespace::administrator_read`] returns
/// them.
pub(crate) struct AdministratorRead {
    pub(crate) pinned: PinnedRead,
    pub(crate) administrator: Administrator,
}

impl<M: crate::Mode> Namespace<M> {
    /// Returns the proof that this handle's reader administers the
    /// namespace, for deletion, snapshot management and forks. A handle
    /// whose engine needs no read for the proof, as in the service context,
    /// makes no read. Any other handle confirms the head as a `strong` read
    /// and checks there, because the check chooses between an error and the
    /// normal path.
    pub(crate) async fn administrator(&self) -> Result<Administrator> {
        if let Some(administrator) = self
            .core
            .reader_engine(&self.namespace_id)
            .find_administrator_without_read()
        {
            return Ok(administrator);
        }
        self.core
            .read(&self.namespace_id, crate::Consistency::Strong, |pinned| async move {
                Ok(pinned.engine.verify_administrator(&pinned.context).await?)
            })
            .await
    }

    /// Returns a pinned read of the namespace's head with the proof that
    /// [`Self::administrator`] returns, for a snapshot read that reads the
    /// head itself. A handle whose engine needs no read for the proof
    /// confirms the head as [`HeadConfirmation::View`] does. Any other
    /// handle confirms it as a `strong` read, and the check reads that head.
    pub(crate) async fn administrator_read(&self) -> Result<AdministratorRead> {
        let engine = self.core.reader_engine(&self.namespace_id);
        if let Some(administrator) = engine.find_administrator_without_read() {
            let pinned = self
                .core
                .pinned_read(&self.namespace_id, HeadConfirmation::View)
                .await?;
            return Ok(AdministratorRead {
                pinned,
                administrator,
            });
        }
        self.core
            .read(
                &self.namespace_id,
                crate::Consistency::Strong,
                |pinned| async move {
                    let administrator = pinned.engine.verify_administrator(&pinned.context).await?;
                    Ok(AdministratorRead {
                        pinned,
                        administrator,
                    })
                },
            )
            .await
    }

    /// Deletes the namespace when its creation didn't finish, and returns
    /// `None` when the namespace isn't initializing, so that the caller
    /// deletes it through its writer session (see
    /// [`Namespace::<Writable>::delete_with_options`](Namespace::delete_with_options)).
    ///
    /// An initializing namespace has no writer, and a writer session's calls
    /// treat it as missing, so this call needs no writer session. It checks
    /// that the handle's subject administers the namespace, reading the
    /// access and the segments of the initializing manifest, and publishes
    /// the namespace's tombstone as the next manifest. When the call that
    /// creates the namespace activates it first, this call returns `None`.
    /// `options` are those of
    /// [`Namespace::<Writable>::delete_with_options`](Namespace::delete_with_options).
    pub async fn delete_if_initializing(
        &self,
        options: &DeleteNamespaceOptions,
    ) -> Result<Option<DeleteNamespaceResponse>> {
        trace::in_operation(
            operation_span!(self.core, "delete_if_initializing", self.namespace_id),
            async {
                let deleted = self
                    .core
                    .reader_engine(&self.namespace_id)
                    .delete_if_initializing(*options)
                    .await?;
                if deleted.is_some() {
                    self.core
                        .invalidate_namespace_read_cache(&self.namespace_id);
                }
                Ok(deleted)
            },
        )
        .await
    }
}

impl Namespace<Writable> {
    /// Ends the namespace after folding its final WAL tail, whatever its
    /// head.
    pub async fn delete(&self) -> Result<DeleteNamespaceResponse> {
        self.delete_with_options(&DeleteNamespaceOptions::default())
            .await
    }

    /// Ends the namespace after folding its final WAL tail.
    /// See [namespace deletion](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#94-deleting-a-namespace).
    /// A namespace whose creation didn't finish returns
    /// `namespace_not_found`, and [`Self::delete_if_initializing`] deletes
    /// it.
    ///
    /// The deletion folds the tail while commits continue, and then pauses
    /// the session's commits (the pause) for the fold of what arrived and the
    /// tombstone. A commit acknowledged before the pause is covered by the
    /// tombstone, or, with `expected_head_seq`, moves the head so that the
    /// deletion returns `stale_head`. A commit that is still queued at the
    /// pause returns `namespace_deleted`, even if it was sent before this
    /// call, and so does every later write. Two deletions at once don't share
    /// an outcome. The second one runs after the first, and returns
    /// `namespace_deleted` if the first succeeds.
    pub async fn delete_with_options(
        &self,
        options: &DeleteNamespaceOptions,
    ) -> Result<DeleteNamespaceResponse> {
        trace::in_operation(
            operation_span!(self.core, "delete", self.namespace_id),
            async {
                let administrator = self.administrator().await?;
                self.session()
                    .admit()?
                    .delete_namespace(&administrator, *options)
                    .await
            },
        )
        .await
    }

    /// Refuses new work, cancels the session's metadata compaction, drains
    /// admitted work, folds what is left of the WAL tail, waits for the
    /// session's fold and compaction, and ends the session.
    ///
    /// The compaction stops at once while it waits for a compaction permit,
    /// at its next block while it builds a unit, and at once while the unit's
    /// install checks its outputs or waits for its turn in the publication
    /// lane, so close never waits for another session's compaction or for a
    /// slow store's HEAD. From the moment this is called, commits
    /// and deletes through every clone of this handle fail with
    /// `writer_session_closed`, and so does [`LoonFs::open_namespace`] for
    /// this namespace until the drain and the fold finish.
    ///
    /// The fold publishes the commits above the manifest of the session's
    /// position, so the next writer's claim replays no commit of this
    /// session. The close never claims the namespace. A session without a
    /// position, a fenced session and a deleted namespace fold nothing and
    /// send no store request, and neither does a session whose tail has no
    /// commit. A session that loses its writer epoch to a put whose outcome
    /// is unknown publishes no fold. A fold that fails is logged, and the
    /// close still ends the session. The report's `closed` records the drained commits and whether
    /// the tail was left folded. After this returns, the next open starts a
    /// new session, which acquires a new writer epoch. Closing a session that
    /// an earlier close closed only waits for its drain and its fold, and the
    /// report's `closed` is `None`.
    ///
    /// After [`LoonFs::shutdown`] begins, commits and deletes through every
    /// clone of this handle fail with `shutting_down`, and a close doesn't
    /// fail. Of this close and shutdown's close of the session, the one that
    /// reaches the namespace's fold lock second waits for the other's fold
    /// and then folds what that fold left, which is nothing when that fold
    /// succeeded and the tail when it failed. A close after
    /// shutdown has returned still folds what shutdown left.
    pub async fn close(self) -> CloseNamespaceReport {
        tracing::Instrument::instrument(
            self.session().close(),
            operation_span!(self.core, "close", self.namespace_id),
        )
        .await
    }
}
