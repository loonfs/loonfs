//! The deletion of a namespace through a writer session of
//! [`NamespaceCommitEngine`].

use super::{NamespaceCommitEngine, WriterSessionStatus};
use crate::commit::publication_lane::LaneGuard;
use crate::commit::publish_view::WriterPosition;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::engine::Administrator;
use crate::error::{CoreError, Result};
use crate::manifest::publish::ManifestPublicationOutcome;
use crate::namespace::control::NewestManifest;
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::NamespaceStatus;
use loonfs_types::options::DeleteNamespaceOptions;
use loonfs_types::DeleteNamespaceResponse;

/// Where a deletion of a writer session starts (see
/// `NamespaceCommitEngine::load_position_for_deletion`).
enum DeletionStart {
    /// The session's position, which the deletion folds and tombstones.
    Position(Box<WriterPosition>),
    /// The namespace was initializing, and the deletion published its
    /// tombstone without a writer session.
    Initializing(DeleteNamespaceResponse),
}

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
    /// An initializing namespace has no writer session, so its deletion is a
    /// plain manifest publication of its tombstone (see
    /// [`NamespaceStore::tombstone_initializing_namespace`](crate::namespace::store::NamespaceStore::tombstone_initializing_namespace)). When manifest 2
    /// with the status `active` wins that publication, the call deletes the
    /// namespace with a writer session.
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
        let position = match self
            .load_position_for_deletion(lane, &options, &clock)
            .await
        {
            Ok(DeletionStart::Position(position)) => *position,
            Ok(DeletionStart::Initializing(deleted)) => {
                self.position
                    .lock_session()
                    .set(WriterSessionStatus::NamespaceGone);
                return UnitReport::from_store(Ok(deleted));
            }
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

    /// Returns where a deletion starts: the session's position (see
    /// [`Self::load_position_in_lane`]), or the response of the deletion of
    /// an initializing namespace, which has no writer session and publishes
    /// its tombstone without one.
    async fn load_position_for_deletion(
        &mut self,
        lane: &LaneGuard<'_>,
        options: &DeleteNamespaceOptions,
        clock: &OperationClock,
    ) -> Result<DeletionStart> {
        let error = match self.load_position_in_lane(lane).await {
            Ok(position) => return Ok(DeletionStart::Position(Box::new(position))),
            Err(error @ CoreError::NamespaceNotFound { .. }) => error,
            Err(error) => return Err(error),
        };
        let NewestManifest::Manifest(current) =
            self.namespace.find_newest_manifest(clock.origin()).await?
        else {
            return Err(error);
        };
        let payload = current.manifest().payload();
        if !matches!(payload.status, NamespaceStatus::Initializing {}) {
            return Err(error);
        }
        if let Some(expected) = options.expected_head_seq {
            if payload.head_seq != expected {
                return Err(CoreError::StaleHeadPrecondition {
                    expected,
                    actual: payload.head_seq,
                });
            }
        }
        let winner = match self
            .namespace
            .tombstone_initializing_namespace(current, clock)
            .await?
        {
            ManifestPublicationOutcome::Published(tombstone) => {
                return Ok(DeletionStart::Initializing(DeleteNamespaceResponse {
                    namespace_id: self.namespace.namespace_id.clone(),
                    head_seq: tombstone.manifest().payload().head_seq,
                }));
            }
            ManifestPublicationOutcome::Lost(winner) => winner,
        };
        match winner.manifest().payload().status {
            NamespaceStatus::Active {} => Ok(DeletionStart::Position(Box::new(
                self.load_position_in_lane(lane).await?,
            ))),
            NamespaceStatus::Deleted { .. } => Err(CoreError::NamespaceDeleted {
                namespace_id: self.namespace.namespace_id.clone(),
            }),
            NamespaceStatus::Initializing {} => Err(CoreError::NamespaceCorrupt(format!(
                "manifest {} of namespace `{}` is initializing after a fork's manifest 2",
                winner.manifest_no(),
                self.namespace.namespace_id
            ))),
        }
    }
}
