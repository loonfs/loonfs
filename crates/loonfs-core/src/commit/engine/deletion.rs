//! The deletion of a namespace through a writer session of
//! [`NamespaceCommitEngine`].

use super::NamespaceCommitEngine;
use crate::commit::publication_lane::LaneGuard;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::engine::Administrator;
use crate::error::{CoreError, Result};
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::options::DeleteNamespaceOptions;
use loonfs_types::DeleteNamespaceResponse;

impl<S: ObjectStore> NamespaceCommitEngine<S> {
    /// Starts the deletion of the namespace using this writer session (format
    /// spec, "Deleting a namespace"): checks the request's expected head
    /// against the session's position, and then checks that the deletion's
    /// clock, `clock`, is still within the publication budget, because the
    /// deletion's whole run is bounded by that budget. The deletion then
    /// folds the position's tail and publishes its tombstone (see
    /// [`Self::publish_tombstone`]).
    ///
    /// The caller keeps the namespace's fold lock, the session's publication
    /// lane and the engine from this call to the tombstone, so the head is
    /// exact, the fold and the tombstone are publications of the lane, and
    /// no commit is written between the head check and the tombstone.
    ///
    /// A fenced session fails before it reads the store. A deletion whose
    /// expected head doesn't match the session's kept position sends no
    /// request, so its report rests on the session's own state alone
    /// ([`UnitBasis::Session`]), and the session confirms its position
    /// before it returns the refusal.
    ///
    /// An initializing namespace has no writer session, because a session's
    /// claim returns `namespace_not_found` for it. Its deletion is
    /// [`NamespaceEngine::delete_initializing`](crate::engine::NamespaceEngine::delete_initializing).
    ///
    /// `administrator` proves the caller administers the namespace, because
    /// deletion is only for the administrator.
    pub async fn start_deletion(
        &mut self,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
        clock: &OperationClock,
    ) -> UnitReport<Result<()>> {
        administrator.assert_for(&self.namespace.namespace_id);
        let kept = self.writer_position().is_some();
        let position = match self.load_position().await {
            Ok(position) => position,
            Err(error) => {
                self.position.record_session_error(&error);
                return UnitReport::from_store(Err(error));
            }
        };
        if let Some(expected) = options.expected_head_seq {
            let actual = position.read_basis().head.seq;
            if actual != expected {
                // The refusal sends no put, so the session keeps its
                // position for the check that confirms the refusal.
                return UnitReport {
                    value: Err(CoreError::StaleHeadPrecondition { expected, actual }),
                    basis: if kept {
                        UnitBasis::Session
                    } else {
                        UnitBasis::Store
                    },
                };
            }
        }
        UnitReport::from_store(
            clock.ensure_metadata_publication_budget(&self.namespace.namespace_id),
        )
    }

    /// Publishes the namespace's tombstone, the last step of a deletion that
    /// [`Self::start_deletion`] started, after the deletion's fold of the
    /// position's tail (see
    /// [`NamespaceStore::publish_tombstone`](crate::namespace::store::NamespaceStore::publish_tombstone)).
    /// Recording the tombstone sets the session's status to `NamespaceGone`,
    /// so the session has no writer epoch.
    pub async fn publish_tombstone(
        &mut self,
        lane: &mut LaneGuard<'_>,
        clock: &OperationClock,
    ) -> Result<DeleteNamespaceResponse> {
        let deleted = self.namespace.publish_tombstone(lane, clock).await;
        self.position.invalidate_projection();
        deleted.inspect_err(|error| self.position.record_session_error(error))
    }
}
