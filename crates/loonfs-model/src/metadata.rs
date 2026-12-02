//! The model's metadata rows and the application of committed WAL deltas to
//! them.
//!
//! Inodes, file revisions, tombstones, and stored attribute and access revisions copy
//! the commit ID, actor, and timestamp from the WAL. Directory bindings do
//! not copy the child's kind or attribution; the model reads both from the
//! child's inode row. The model stores no revision summary under a binding,
//! and no summary row for a revision, so it reads a file's current revision
//! from the file's revision rows. The initial root inode uses
//! `ActorId::loonfs()`, and the initial empty attribute state has no
//! actor or timestamp because it is not stored as a revision.

use crate::Result;
use loonfs_types::format::wal::{WalCommitDelta, WalDelta};
use loonfs_types::{ActorId, CommitId, CommitSeq, ContentRef, InodeId, InodeKind, RevisionNo};

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MetadataState {
    pub inodes: Vec<InodeRecord>,
    pub direntry_bindings: Vec<DirentryBindingRecord>,
    pub revisions: Vec<RevisionRecord>,
    pub content_layouts: Vec<ContentLayoutRecord>,
    pub subtree_tombstones: Vec<SubtreeTombstoneRecord>,
    pub attribute_revisions: Vec<AttributeRevisionRecord>,
    pub access_revisions: Vec<AccessRevisionRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InodeRecord {
    pub inode_id: InodeId,
    pub inode_kind: InodeKind,
    pub committed_seq: CommitSeq,
    pub commit_id: CommitId,
    pub committed_by: ActorId,
    pub committed_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirentryBindingRecord {
    pub parent_inode_id: InodeId,
    pub name_key: loonfs_types::NameKey,
    pub child_inode_id: InodeId,
    pub committed_seq: CommitSeq,
    pub delta_index: u32,
    pub state: DirentryBindingState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DirentryBindingState {
    Bound {
        display_name: loonfs_types::DisplayName,
    },
    Unbound,
}

/// Upload layouts copied from deltas; the model never folds and sees no fold rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentLayoutRecord {
    pub content_id: loonfs_types::ContentId,
    pub committed_seq: CommitSeq,
    pub size_bytes: u64,
    pub layout: loonfs_types::ContentLayout,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RevisionRecord {
    pub inode_id: InodeId,
    pub revision_no: RevisionNo,
    pub committed_seq: CommitSeq,
    pub commit_id: CommitId,
    pub committed_at_ms: u64,
    pub committed_by: ActorId,
    pub revision_delta_index: u32,
    pub content_ref: ContentRef,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SubtreeTombstoneRecord {
    pub root_inode_id: InodeId,
    pub committed_seq: CommitSeq,
    pub delta_index: u32,
    pub commit_id: CommitId,
    pub committed_at_ms: u64,
    pub committed_by: ActorId,
    /// Action recorded by this event. The newest event for each root
    /// determines state: a newest `Set` hides the subtree, and a newest
    /// `Revoke` doesn't.
    pub action: SubtreeTombstoneAction,
}

/// Complete attribute map for one inode revision, represented with this
/// model's independent key, value, and field types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributeRevisionRecord {
    pub inode_id: InodeId,
    pub revision_no: u64,
    pub committed_seq: CommitSeq,
    pub commit_id: CommitId,
    pub delta_index: u32,
    pub committed_by: ActorId,
    pub committed_at_ms: u64,
    /// The map after the update, in key order. An empty list is the cleared
    /// state, not a missing record.
    pub entries: Vec<AttributeEntry>,
}

/// One key and its value inside an attribute map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AttributeEntry {
    pub key: String,
    pub value: String,
}

/// Complete access state for one inode revision, represented with this
/// model's independent field types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessRevisionRecord {
    pub inode_id: InodeId,
    pub revision_no: u64,
    pub committed_seq: CommitSeq,
    pub commit_id: CommitId,
    pub delta_index: u32,
    pub committed_by: ActorId,
    pub committed_at_ms: u64,
    pub boundary: bool,
    /// The grants after the update, in principal order. An empty list with
    /// `boundary` false is the cleared state, not a missing record.
    pub grants: Vec<GrantEntry>,
}

/// One principal and its right names inside a grant map.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantEntry {
    pub principal_id: String,
    pub rights: Vec<String>,
}

/// Commit position of a binding or deletion event. A revoke uses this value
/// to identify the exact deletion it cancels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct DeltaPosition {
    pub seq: CommitSeq,
    pub delta_index: u32,
}

/// Directory binding removed by a path deletion, represented with this
/// model's independent types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeletedBinding {
    pub parent_inode_id: InodeId,
    pub name_key: String,
    pub display_name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SubtreeTombstoneAction {
    /// Deletes the subtree rooted at the record's inode and records the
    /// root's kind and its removed binding.
    Set {
        root_kind: InodeKind,
        deleted_binding: DeletedBinding,
    },
    /// Cancels exactly the deletion recorded at `target`.
    Revoke { target: DeltaPosition },
}

impl MetadataState {
    /// Appends the rows of one commit, then checks the binding rules at its
    /// sequence.
    pub fn apply_committed_wal_deltas(
        &self,
        committed_seq: CommitSeq,
        commit_id: &CommitId,
        actor: &ActorId,
        committed_at_ms: u64,
        deltas: &[WalCommitDelta],
    ) -> Result<MetadataState> {
        let mut metadata_state = self.clone();

        for delta in deltas {
            let delta_index = delta.delta_index;
            match &delta.delta {
                WalDelta::CreateInode {
                    inode_id,
                    inode_kind,
                } => {
                    metadata_state.inodes.push(InodeRecord {
                        inode_id: *inode_id,
                        inode_kind: *inode_kind,
                        committed_seq,
                        commit_id: commit_id.clone(),
                        committed_by: actor.clone(),
                        committed_at_ms,
                    });
                }
                WalDelta::BindDirentry {
                    parent_inode_id,
                    name_key,
                    display_name,
                    child_inode_id,
                    ..
                } => {
                    metadata_state
                        .direntry_bindings
                        .push(DirentryBindingRecord {
                            parent_inode_id: *parent_inode_id,
                            name_key: name_key.clone(),
                            child_inode_id: *child_inode_id,
                            committed_seq,
                            delta_index,
                            state: DirentryBindingState::Bound {
                                display_name: display_name.clone(),
                            },
                        });
                }
                WalDelta::UnbindDirentry {
                    parent_inode_id,
                    name_key,
                    child_inode_id,
                    ..
                } => {
                    metadata_state
                        .direntry_bindings
                        .push(DirentryBindingRecord {
                            parent_inode_id: *parent_inode_id,
                            name_key: name_key.clone(),
                            child_inode_id: *child_inode_id,
                            committed_seq,
                            delta_index,
                            state: DirentryBindingState::Unbound {},
                        });
                }
                WalDelta::AppendFileRevision {
                    inode_id,
                    revision_no,
                    content_ref,
                    layout,
                    ..
                } => {
                    if let Some(layout) = layout {
                        metadata_state.content_layouts.push(ContentLayoutRecord {
                            content_id: content_ref.content_id.clone(),
                            committed_seq,
                            size_bytes: layout.size_bytes(),
                            layout: layout.clone(),
                        });
                    }
                    metadata_state.revisions.push(RevisionRecord {
                        inode_id: *inode_id,
                        revision_no: *revision_no,
                        committed_seq,
                        commit_id: commit_id.clone(),
                        committed_at_ms,
                        committed_by: actor.clone(),
                        revision_delta_index: delta_index,
                        content_ref: content_ref.clone(),
                    });
                }
                WalDelta::TombstoneSubtree {
                    root_inode_id,
                    root_kind,
                    deleted_binding,
                } => {
                    metadata_state
                        .subtree_tombstones
                        .push(SubtreeTombstoneRecord {
                            root_inode_id: *root_inode_id,
                            committed_seq,
                            delta_index,
                            commit_id: commit_id.clone(),
                            committed_at_ms,
                            committed_by: actor.clone(),
                            action: SubtreeTombstoneAction::Set {
                                root_kind: *root_kind,
                                deleted_binding: DeletedBinding {
                                    parent_inode_id: deleted_binding.parent_inode_id,
                                    name_key: deleted_binding.name_key.as_str().to_owned(),
                                    display_name: deleted_binding.display_name.as_str().to_owned(),
                                },
                            },
                        });
                }
                WalDelta::RevokeSubtreeTombstone {
                    root_inode_id,
                    target,
                } => {
                    metadata_state
                        .subtree_tombstones
                        .push(SubtreeTombstoneRecord {
                            root_inode_id: *root_inode_id,
                            committed_seq,
                            delta_index,
                            commit_id: commit_id.clone(),
                            committed_at_ms,
                            committed_by: actor.clone(),
                            action: SubtreeTombstoneAction::Revoke {
                                target: DeltaPosition {
                                    seq: target.committed_seq,
                                    delta_index: target.delta_index,
                                },
                            },
                        });
                }
                WalDelta::AppendAttributesRevision {
                    inode_id,
                    attributes_revision_no,
                    attributes,
                } => {
                    metadata_state
                        .attribute_revisions
                        .push(AttributeRevisionRecord {
                            inode_id: *inode_id,
                            revision_no: attributes_revision_no.0,
                            committed_seq,
                            commit_id: commit_id.clone(),
                            delta_index,
                            committed_by: actor.clone(),
                            committed_at_ms,
                            entries: attributes
                                .iter()
                                .map(|(key, value)| AttributeEntry {
                                    key: key.as_str().to_owned(),
                                    value: value.as_str().to_owned(),
                                })
                                .collect(),
                        });
                }
                WalDelta::AppendAccessRevision {
                    inode_id,
                    access_revision_no,
                    boundary,
                    grants,
                } => {
                    metadata_state.access_revisions.push(AccessRevisionRecord {
                        inode_id: *inode_id,
                        revision_no: access_revision_no.0,
                        committed_seq,
                        commit_id: commit_id.clone(),
                        delta_index,
                        committed_by: actor.clone(),
                        committed_at_ms,
                        boundary: *boundary,
                        grants: grants
                            .iter()
                            .map(|(principal_id, rights)| GrantEntry {
                                principal_id: principal_id.as_str().to_owned(),
                                rights: rights
                                    .iter()
                                    .map(|right| right.as_str().to_owned())
                                    .collect(),
                            })
                            .collect(),
                    });
                }
            }
        }

        metadata_state.verify_bindings(committed_seq)?;
        Ok(metadata_state)
    }

    pub fn content_layouts_in_key_order(&self) -> Vec<&ContentLayoutRecord> {
        let mut rows: Vec<_> = self.content_layouts.iter().collect();
        rows.sort_by_key(|row| {
            (
                &row.content_id,
                std::cmp::Reverse((row.size_bytes, row.committed_seq)),
            )
        });
        rows
    }

    pub fn content_head(&self, content_id: &loonfs_types::ContentId) -> Option<u64> {
        self.revisions
            .iter()
            .filter(|row| &row.content_ref.content_id == content_id)
            .max_by_key(|row| {
                (
                    row.content_ref.size_bytes,
                    row.committed_seq,
                    row.revision_delta_index,
                )
            })
            .map(|row| row.content_ref.size_bytes)
            .into_iter()
            .chain(
                self.content_layouts_in_key_order()
                    .into_iter()
                    .find(|row| &row.content_id == content_id)
                    .map(|row| row.size_bytes),
            )
            .max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::format::manifest::DeltaPosition;
    use loonfs_types::NameKey;
    use loonfs_types::ROOT_INODE_ID;

    fn commit_id() -> CommitId {
        CommitId::parse("c_model_metadata").expect("commit id")
    }

    #[test]
    fn bind_direntry_replay_uses_persisted_name_key() {
        let applied = MetadataState::default()
            .apply_committed_wal_deltas(
                CommitSeq(1),
                &commit_id(),
                &ActorId::loonfs(),
                4_200,
                &[WalCommitDelta {
                    semantic_operation_index: 0,
                    delta_index: 7,
                    delta: WalDelta::BindDirentry {
                        parent_inode_id: ROOT_INODE_ID,
                        name_key: NameKey::parse("persisted-key").expect("valid name key"),
                        display_name: loonfs_types::DisplayName::parse("Report.TXT")
                            .expect("valid display name"),
                        child_inode_id: InodeId(2),
                        child_kind: loonfs_types::InodeKind::File,
                        child_created_by: loonfs_types::ActorId::loonfs(),
                        child_created_at_ms: 4_200,
                        revision: Some(loonfs_types::format::manifest::RevisionSummary {
                            revision_no: RevisionNo(1),
                            content_ref: loonfs_types::ContentRef::blob_v1(
                                loonfs_types::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                                    .expect("valid content id"),
                                b"",
                                loonfs_types::ChecksumAlgorithm::Crc64nvme,
                            ),
                            revision_committed_by: loonfs_types::ActorId::loonfs(),
                            revision_committed_at_ms: 4_200,
                        }),
                    },
                }],
            )
            .expect("a single bind should keep the bindings consistent");

        assert_eq!(applied.direntry_bindings.len(), 1);
        assert_eq!(
            applied.direntry_bindings[0].name_key.as_str(),
            "persisted-key"
        );
    }

    #[test]
    fn tombstone_replay_restates_the_deleted_binding_and_the_revoked_position() {
        let applied = MetadataState::default()
            .apply_committed_wal_deltas(
                CommitSeq(9),
                &commit_id(),
                &ActorId::loonfs(),
                4_200,
                &[
                    WalCommitDelta {
                        semantic_operation_index: 0,
                        delta_index: 1,
                        delta: WalDelta::TombstoneSubtree {
                            root_inode_id: InodeId(2),
                            root_kind: InodeKind::File,
                            deleted_binding: loonfs_types::format::manifest::DeletedBinding {
                                parent_inode_id: ROOT_INODE_ID,
                                name_key: NameKey::parse("report.txt").expect("valid name key"),
                                display_name: loonfs_types::DisplayName::parse("Report.TXT")
                                    .expect("valid display name"),
                            },
                        },
                    },
                    WalCommitDelta {
                        semantic_operation_index: 0,
                        delta_index: 2,
                        delta: WalDelta::RevokeSubtreeTombstone {
                            root_inode_id: InodeId(2),
                            target: DeltaPosition {
                                committed_seq: CommitSeq(4),
                                delta_index: 3,
                            },
                        },
                    },
                ],
            )
            .expect("tombstone events should not touch the bindings");

        assert_eq!(
            applied
                .subtree_tombstones
                .iter()
                .map(|tombstone| tombstone.action.clone())
                .collect::<Vec<_>>(),
            vec![
                SubtreeTombstoneAction::Set {
                    root_kind: InodeKind::File,
                    deleted_binding: DeletedBinding {
                        parent_inode_id: ROOT_INODE_ID,
                        name_key: "report.txt".to_owned(),
                        display_name: "Report.TXT".to_owned(),
                    },
                },
                SubtreeTombstoneAction::Revoke {
                    target: super::DeltaPosition {
                        seq: CommitSeq(4),
                        delta_index: 3,
                    },
                },
            ]
        );
    }
}
