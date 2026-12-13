//! Publishes manifest 2 of a namespace that's initializing, the namespace's
//! manifest 1 with the status `active`.

use crate::cache::CachedHead;
use crate::error::{CoreError, Result};
use crate::manifest::publish::ManifestPublicationOutcome;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::state::NamespaceReadState;
use crate::namespace::store::NamespaceStore;
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::NamespaceStatus;

impl<S: ObjectStore> NamespaceStore<S> {
    /// Publishes the active manifest of this namespace, `initializing` with
    /// the status `active`, and returns the active manifest
    /// ([design note](https://github.com/loonfs/loonfs/blob/main/docs/design/namespace-creation.md#finishing-a-namespace-thats-initializing)).
    /// `initializing` is the namespace's newest manifest: manifest 1, or a
    /// fork's manifest 2 when the fork folds its source's WAL tail.
    ///
    /// The activation puts once (see [`Self::publish_over_initializing`]).
    /// A fork publishes or finds its manifest 2 before its activation, so the
    /// manifest that can win the activation's number is another call's
    /// activation or a tombstone. When another call made the namespace
    /// active, the function returns the manifest that won the put, and a
    /// tombstone returns `namespace_deleted`.
    ///
    /// An active manifest that this call published becomes the namespace's
    /// cached head, so this process's first read and first writer claim start
    /// from it without a request. The head's manifest check and its head
    /// confirmation are both timed at the start of the call's clock, because
    /// the call put the manifest after that start, so at that start no
    /// manifest followed it and no commit above it had been acknowledged. A call that found the namespace already active leaves
    /// the cached head as it is, and the first read loads the namespace by
    /// discovery.
    pub(crate) async fn publish_active_manifest(
        &self,
        initializing: Held<LoadedManifest>,
        clock: &OperationClock,
    ) -> Result<Held<LoadedManifest>> {
        let winner = match self
            .publish_over_initializing(initializing, clock, |payload| Ok(payload.activated()))
            .await?
        {
            ManifestPublicationOutcome::Published(active) => {
                let head = NamespaceReadState::from(active.manifest().payload());
                self.head_and_wal_tail_cache.replace_head(CachedHead::new(
                    active.with_head(head),
                    active.checked().clone(),
                ));
                return Ok(active);
            }
            ManifestPublicationOutcome::Lost(winner) => winner,
        };
        match winner.manifest().payload().status {
            NamespaceStatus::Active {} => Ok(winner),
            NamespaceStatus::Deleted { .. } => Err(self.namespace_deleted()),
            NamespaceStatus::Initializing {} => Err(CoreError::NamespaceCorrupt(format!(
                "manifest {} of namespace `{}` is initializing after a fork's manifest 2",
                winner.manifest_no(),
                self.namespace_id
            ))),
        }
    }
}
