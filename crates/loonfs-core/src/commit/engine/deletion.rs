//! The deletion of a namespace through a writer session of
//! [`NamespaceCommitEngine`].

use super::NamespaceCommitEngine;
use crate::commit::publication_lane::LaneGuard;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::engine::Administrator;
use crate::error::{CoreError, Result};
use loonfs_objectstore::ObjectStore;
use loonfs_types::options::DeleteNamespaceOptions;
use loonfs_types::DeleteNamespaceResponse;

impl<S: ObjectStore> NamespaceCommitEngine<S> {
    /// Deletes the namespace using this writer session (format spec,
    /// "Deleting a namespace").
    ///
    /// Deletion publishes a new manifest with the same writer-session checks as
    /// [`Self::publish_batch`]. Fenced sessions fail before accessing the store,
    /// and a put that another writer's claim won fences the session. A
    /// session without its writer epoch acquires it first, and the deletion
    /// then starts from the acquisition's discovery, so it checks the expected
    /// head after the acquisition. A deletion first checks the request's expected head
    /// against the position's head, then folds what arrived in the WAL tail
    /// since the deletion's ordinary fold, and then publishes the tombstone
    /// over the fold's manifest (see [`NamespaceStore::delete_namespace`](crate::namespace::store::NamespaceStore::delete_namespace)).
    /// Recording the tombstone sets the session's status to
    /// `NamespaceGone`, so the session has no writer epoch. A deletion whose
    /// expected head doesn't match the session's kept position sends no put,
    /// so its report rests on the session's own state alone, under the
    /// position's writer epoch ([`UnitBasis::Session`]), and the session
    /// confirms its position before it returns the refusal.
    ///
    /// An initializing namespace has no writer session, so this call returns
    /// `namespace_not_found` for it, as every call of a session does. Its
    /// deletion is
    /// [`NamespaceEngine::delete_if_initializing`](crate::engine::NamespaceEngine::delete_if_initializing).
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// engine for this whole step, after the deletion's ordinary fold (see
    /// the runtime's `fold_then_pause`), so the head is exact, both of the
    /// step's manifests are publications of the lane, and no commit is
    /// written between the fold and the tombstone.
    ///
    /// `administrator` proves the caller administers the namespace, because
    /// deletion is only for the administrator.
    pub async fn delete_namespace(
        &mut self,
        lane: &mut LaneGuard<'_>,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
    ) -> UnitReport<Result<DeleteNamespaceResponse>> {
        administrator.assert_for(&self.namespace.namespace_id);
        let clock = self.namespace.start_clock();
        let kept = self.writer_position().is_some();
        let position = match self.load_position_in_lane(lane).await {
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
                        UnitBasis::Session {
                            writer_epoch: position.read_basis().head.writer_epoch,
                        }
                    } else {
                        UnitBasis::Store
                    },
                };
            }
        }
        let deleted = self
            .namespace
            .delete_namespace(position, lane, &clock)
            .await;
        self.position.invalidate_projection();
        UnitReport::from_store(
            deleted.inspect_err(|error| self.position.record_session_error(error)),
        )
    }
}
