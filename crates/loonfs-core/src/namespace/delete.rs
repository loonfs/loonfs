//! Namespace deletion status published as successive manifests.

use crate::commit::publication_lane::LaneGuard;
use crate::commit::publish_view::WriterPosition;
use crate::engine::{Administrator, NamespaceEngine};
use crate::error::{CoreError, Result};
use crate::manifest::publish::{AddedSegments, ManifestPublicationOutcome};
use crate::namespace::control::{LoadedManifest, NewestManifest};
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::time::{Observation, OperationClock};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::NamespaceStatus;
use loonfs_types::options::DeleteNamespaceOptions;
use loonfs_types::DeleteNamespaceResponse;

impl<S: ObjectStore> NamespaceStore<S> {
    /// Publishes the namespace's tombstone from `position`, a writer
    /// session's position whose head the caller checked against the
    /// request's expected head, after a fold of what arrived in the
    /// position's WAL tail since the deletion's ordinary fold (see
    /// [`Self::fold_while_paused`]).
    ///
    /// The caller keeps `lane`, the publication lane of the session, and the
    /// session's commit queue for this whole step, so the head is exact, the
    /// fold and the tombstone are publications of the lane, and no commit is
    /// written between them. The tombstone puts once (see
    /// [`NamespaceStore::publish_manifest_in_turn`]), builds on the fold's
    /// manifest, and its `folded_wal_no` is the position's tip.
    pub(crate) async fn delete_namespace(
        &self,
        position: WriterPosition,
        lane: &mut LaneGuard<'_>,
        clock: &OperationClock,
    ) -> Result<DeleteNamespaceResponse> {
        // The deletion's whole run is bounded by the publication budget, so
        // a deletion past it writes nothing.
        clock.ensure_metadata_publication_budget(&self.namespace_id)?;
        self.fold_while_paused(&position, lane, clock, |_| {})
            .await?;
        let turn = lane.acquired_turn();
        let payload = turn
            .basis()
            .manifest()
            .payload()
            .tombstone(clock.request_at_ms());
        let head_seq = payload.head_seq;
        self.publish_manifest_in_turn(turn, payload, AddedSegments::WrittenUnderClock, clock)
            .await?;
        Ok(DeleteNamespaceResponse {
            namespace_id: self.namespace_id.clone(),
            head_seq,
        })
    }

    /// Publishes the tombstone of a namespace whose newest manifest, `current`,
    /// is initializing, as the next manifest, without a writer session: the
    /// namespace has no writer and no WAL objects, so there is nothing to fence
    /// or fold. The tombstone competes with manifest 2 for one number, so the
    /// namespace becomes deleted or active, never both, and the caller returns
    /// a result that depends on the manifest that won a lost put (see
    /// [`Self::publish_over_initializing`]).
    ///
    /// The request's expected head in `options` is compared with the head of
    /// every manifest that a tombstone is built on (`current`, and a fork's
    /// manifest 2 that won the first put), so a head that moved returns
    /// `stale_head` without that tombstone's put.
    pub(crate) async fn tombstone_initializing_namespace(
        &self,
        current: Held<LoadedManifest>,
        options: DeleteNamespaceOptions,
        clock: &OperationClock,
    ) -> Result<ManifestPublicationOutcome> {
        let deleted_at_ms = clock.request_at_ms();
        self.publish_over_initializing(current, clock, |payload| match options.expected_head_seq {
            Some(expected) if expected != payload.head_seq => {
                Err(CoreError::StaleHeadPrecondition {
                    expected,
                    actual: payload.head_seq,
                })
            }
            _ => Ok(payload.tombstone(deleted_at_ms)),
        })
        .await
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Returns the namespace's newest manifest when it is initializing, and
    /// `None` when the namespace has no manifest or its newest manifest
    /// isn't initializing, for the deletion of a namespace whose creation
    /// didn't finish (see [`NamespaceEngine::delete_initializing`]).
    ///
    /// `observed` is an observation that the caller read before the call, and
    /// the returned manifest is checked at that observation.
    pub async fn find_initializing_manifest(
        &self,
        observed: Observation,
    ) -> Result<Option<Held<LoadedManifest>>> {
        let NewestManifest::Manifest(current) = self.find_newest_manifest(observed).await? else {
            return Ok(None);
        };
        Ok(matches!(
            current.manifest().payload().status,
            NamespaceStatus::Initializing {}
        )
        .then_some(current))
    }
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Deletes the namespace whose newest manifest is `initializing` (from
    /// [`NamespaceStore::find_initializing_manifest`]), and returns `None`
    /// when that manifest isn't initializing, or when the newest manifest
    /// after a lost put is active, so that the caller deletes the namespace
    /// through its writer session (see
    /// [`NamespaceCommitEngine::delete_namespace`](crate::publish::NamespaceCommitEngine::delete_namespace)).
    ///
    /// An initializing namespace has no writer and no WAL objects, so its
    /// deletion needs no writer session: it publishes the tombstone as the
    /// next manifest (see
    /// [`NamespaceStore::tombstone_initializing_namespace`]), which compares
    /// the request's expected head with the head of each manifest that a
    /// tombstone is built on. `administrator` proves the caller administers
    /// the namespace at the head of `initializing`, the manifest that the
    /// caller first found (see [`Self::verify_deletion_administrator`]),
    /// because deletion is only for the administrator. A tombstone built
    /// again on a fork's manifest 2 uses that proof too.
    pub async fn delete_initializing(
        &self,
        administrator: &Administrator,
        initializing: Held<LoadedManifest>,
        options: DeleteNamespaceOptions,
    ) -> Result<Option<DeleteNamespaceResponse>> {
        let namespace = &self.namespace;
        administrator.assert_for(&namespace.namespace_id);
        let payload = initializing.manifest().payload();
        // Only an initializing namespace has no writer and no WAL tail. A
        // tombstone over any other manifest would skip the writer's fold.
        if !matches!(payload.status, NamespaceStatus::Initializing {}) {
            return Ok(None);
        }
        let clock = namespace.start_clock();
        let winner = match namespace
            .tombstone_initializing_namespace(initializing, options, &clock)
            .await?
        {
            ManifestPublicationOutcome::Published(tombstone) => {
                return Ok(Some(DeleteNamespaceResponse {
                    namespace_id: namespace.namespace_id.clone(),
                    head_seq: tombstone.manifest().payload().head_seq,
                }));
            }
            ManifestPublicationOutcome::Lost(winner) => winner,
        };
        match winner.manifest().payload().status {
            NamespaceStatus::Active {} => Ok(None),
            NamespaceStatus::Deleted { .. } => Err(CoreError::NamespaceDeleted {
                namespace_id: namespace.namespace_id.clone(),
            }),
            NamespaceStatus::Initializing {} => Err(CoreError::NamespaceCorrupt(format!(
                "manifest {} of namespace `{}` is initializing after a fork's manifest 2",
                winner.manifest_no(),
                namespace.namespace_id
            ))),
        }
    }
}
