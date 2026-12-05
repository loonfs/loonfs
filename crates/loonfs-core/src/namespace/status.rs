//! Reads namespace state and storage diagnostics.

use crate::engine::{NamespaceEngine, RuntimeReadContext};
use crate::error::Result;
use crate::namespace::control::NewestManifest;
use crate::namespace::read_anchor::NamespaceReadAnchor;
use crate::namespace::state::NamespaceReadState;
use crate::namespace::store::NamespaceStore;
use crate::time::Observation;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::{ForkBasis, NamespaceStatus};
use loonfs_types::format::manifest::NamespaceManifestPayload;
use loonfs_types::{
    ActorId, CommitSeq, ManifestNo, NamespaceForkBasis, NamespaceId, NamespaceMetadata,
    NamespaceRebasedFrom,
};
use std::sync::Arc;

/// Decoded WAL tail usage for test assertions.
#[cfg(any(test, feature = "test-support"))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NamespaceWalTailUsage {
    pub head_seq: CommitSeq,
    pub wal_tail_objects: u64,
    pub wal_tail_inline_bytes: usize,
    pub wal_tail_bytes: usize,
}

impl<S: ObjectStore> NamespaceStore<S> {
    #[cfg(any(test, feature = "test-support"))]
    pub async fn load_wal_tail_usage(&self) -> Result<NamespaceWalTailUsage> {
        let loaded = self
            .load_live_read_anchor(crate::test_support::observed_now())
            .await?;
        // A diagnostic leaves the namespace's segment cache as it was.
        let tail = crate::namespace::read_anchor::project_anchor_tail(&loaded)?;
        Ok(NamespaceWalTailUsage {
            head_seq: loaded.read_state.seq,
            wal_tail_objects: loaded.read_state.unfolded_wal_objects(),
            wal_tail_inline_bytes: tail.inline_bytes(),
            wal_tail_bytes: tail.wal_bytes(),
        })
    }

    /// Loads the current state of a live namespace.
    pub async fn load_metadata(&self) -> Result<NamespaceMetadata> {
        let anchor = self
            .load_live_read_anchor(Observation::now(Arc::clone(&self.timer)))
            .await?;
        namespace_metadata(anchor.read_state, anchor.held.manifest().payload())
    }

    /// Loads the metadata of a deleted namespace with one find of its newest
    /// manifest: from its tombstone, or after its retirement from its retired
    /// boundary. Returns `None` for a namespace that isn't deleted.
    pub async fn load_deleted_metadata(&self) -> Result<Option<NamespaceMetadata>> {
        let observed = Observation::now(Arc::clone(&self.timer));
        match self.find_newest_manifest(observed).await? {
            NewestManifest::Retired(retired) => Ok(Some(NamespaceMetadata {
                namespace_id: self.namespace_id.clone(),
                created_at_ms: retired.created_at_ms,
                created_by: retired.created_by,
                fork_basis: fork_basis(retired.fork_basis),
                pool_id: retired.pool_id,
                head_seq: retired.head_seq,
                retention_floor_seq: retired.retention_floor_seq,
                retention_window_ms: retired
                    .retention_window_ms
                    .map(loonfs_types::RetentionWindow::get),
                activity: retired.activity.into(),
                inode_count: retired.inode_count,
                deleted_at_ms: Some(retired.deleted_at_ms),
            })),
            NewestManifest::Manifest(newest) => {
                let payload = newest.manifest().payload();
                let NamespaceStatus::Deleted { deleted_at_ms } = payload.status else {
                    return Ok(None);
                };
                Ok(Some(NamespaceMetadata {
                    deleted_at_ms: Some(deleted_at_ms),
                    ..namespace_metadata(NamespaceReadState::from(payload), payload)?
                }))
            }
            NewestManifest::Absent => Ok(None),
        }
    }
}

/// Namespace storage diagnostics that do not require snapshot enumeration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceStorageDiagnostics {
    pub namespace_id: NamespaceId,
    pub created_at_ms: u64,
    pub created_by: ActorId,
    pub fork_basis: Option<NamespaceForkBasis>,
    pub head_seq: CommitSeq,
    pub retention_floor_seq: CommitSeq,
    pub current_manifest_no: ManifestNo,
    pub wal_tail_objects: u64,
    pub wal_tail_oldest_commit_at_ms: Option<u64>,
}

fn fork_basis(basis: Option<ForkBasis>) -> Option<NamespaceForkBasis> {
    basis.map(|basis| NamespaceForkBasis {
        parent_namespace_id: basis.manifest.owner_namespace_id,
        fork_point_seq: basis.fork_point_seq,
        fork_point_snapshot_id: basis.fork_point_snapshot_id,
        rebased_from: basis.rebased_from.map(|rebased_from| NamespaceRebasedFrom {
            source_namespace_id: rebased_from.source_namespace_id,
            resume_after_seq: rebased_from.resume_after_seq,
        }),
    })
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Returns the namespace's metadata at the head that `context` reads: its
    /// access mode, creation, fork basis, head, retention floor, and the
    /// retention window of the manifest that the head is read above.
    pub async fn namespace_metadata(
        &self,
        context: &RuntimeReadContext,
    ) -> Result<NamespaceMetadata> {
        let decoded = self.namespace.load_context_manifest(context).await?;
        namespace_metadata(
            self.namespace.context_read_basis(context).head.clone(),
            decoded.manifest.payload(),
        )
    }
}

/// Returns the state of a namespace that this call created with `manifest`.
pub(crate) fn created_namespace(manifest: &NamespaceManifestPayload) -> Result<NamespaceMetadata> {
    namespace_metadata(NamespaceReadState::from(manifest), manifest)
}

/// Combines the head with the retention floor, the retention window, the
/// activity and the inode count of `manifest`, the manifest below that head.
/// A view's floor is its manifest's floor.
fn namespace_metadata(
    head: NamespaceReadState,
    manifest: &NamespaceManifestPayload,
) -> Result<NamespaceMetadata> {
    Ok(NamespaceMetadata {
        created_at_ms: head.created_at_ms,
        created_by: head.created_by,
        fork_basis: fork_basis(head.fork_basis),
        pool_id: head.pool_id,
        namespace_id: head.namespace_id,
        head_seq: head.seq,
        retention_floor_seq: manifest.retention_floor_seq,
        retention_window_ms: manifest
            .retention_window_ms
            .map(loonfs_types::RetentionWindow::get),
        activity: manifest.activity.into(),
        inode_count: manifest.inode_count()?,
        deleted_at_ms: None,
    })
}

impl From<&NamespaceReadAnchor> for NamespaceStorageDiagnostics {
    fn from(anchor: &NamespaceReadAnchor) -> Self {
        let head = &anchor.read_state;
        Self {
            namespace_id: head.namespace_id.clone(),
            created_at_ms: head.created_at_ms,
            created_by: head.created_by.clone(),
            fork_basis: fork_basis(head.fork_basis.clone()),
            head_seq: head.seq,
            retention_floor_seq: anchor.current_manifest().retention_floor_seq(),
            current_manifest_no: anchor.current_manifest().manifest().manifest_no,
            wal_tail_objects: head.unfolded_wal_objects(),
            wal_tail_oldest_commit_at_ms: anchor.tail.oldest_commit_at_ms(),
        }
    }
}
