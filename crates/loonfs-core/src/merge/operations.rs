//! What a merge's commit does to each inode, and the operation that makes
//! each change.

use super::state::{Edge, InodeState};
use crate::error::{CoreError, Result};
use crate::metadata::RevisionRecord;
use crate::metadata::{access_revision_no, attributes_revision_no};
use loonfs_types::{
    BindingVersion, CommitPrecondition, CommitSeq, ContentRef, DeleteDirectoryBehavior,
    DisplayName, FilesystemOperation, InodeId, InodeKind, NamespaceId, RevisionNo,
};

/// What a merge's commit does to one inode.
pub(super) struct InodePlan {
    pub(super) inode_id: InodeId,
    pub(super) kind: InodeKind,
    /// The create, move, delete, or restore, if the merge changes the
    /// inode's binding.
    pub(super) binding: Option<BindingChange>,
    /// The revision, attribute, and access updates, in that order.
    pub(super) updates: Vec<FilesystemOperation>,
    /// Whether the inode isn't visible at the merged-into namespace's head:
    /// the namespace doesn't have it, or a deletion hides it.
    pub(super) hidden: bool,
}

/// What a replay commit leaves out of an inode's plan because of a conflict.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Skip {
    /// The move. The replay commit applies the inode's updates where the
    /// inode is.
    Binding,
    /// The whole change.
    Whole,
}

impl InodePlan {
    /// Returns what a conflict on this plan's inode skips: the whole change
    /// of a delete or of an inode that isn't visible at the merged-into
    /// namespace's head, which includes a create and a restore, and only the
    /// move of any other inode.
    pub(super) fn skip(&self) -> Skip {
        if self.hidden || matches!(self.binding, Some(BindingChange::Delete { .. })) {
            Skip::Whole
        } else {
            Skip::Binding
        }
    }

    /// Returns the plan's operations: the binding change, then the updates.
    pub(super) fn operations(&self) -> Vec<FilesystemOperation> {
        self.binding
            .as_ref()
            .map(|binding| binding.operation(self.inode_id, self.kind))
            .into_iter()
            .chain(self.updates.iter().cloned())
            .collect()
    }
}

/// Returns the plan of the create of `inode_id`, with its parent, name,
/// content, attributes, and access at `source`, its state in the fork, for a
/// merge into a namespace that doesn't have the inode, or `None` when the
/// inode isn't visible in the fork. An inode that the fork created and then
/// deleted or hid has nothing to create.
pub(super) fn create_plan(inode_id: InodeId, source: &InodeState) -> Result<Option<InodePlan>> {
    let Some(edge) = source.edge().filter(|_| source.is_visible()) else {
        return Ok(None);
    };
    let binding = BindingChange::Create {
        parent_inode_id: edge.parent_inode_id,
        display_name: display_name(&edge.display_name)?,
        content_ref: source.revision.as_ref().map(|row| row.content_ref.clone()),
    };
    let updates = source
        .attributes
        .is_some()
        .then(|| attributes_update(inode_id, source, None))
        .into_iter()
        .chain(
            source
                .access
                .is_some()
                .then(|| access_update(inode_id, source, None)),
        )
        .collect();
    Ok(Some(InodePlan {
        inode_id,
        kind: source.kind,
        binding: Some(binding),
        updates,
        hidden: true,
    }))
}

/// Returns the move of an inode whose row is bound both in `target`, its
/// state in the merged-into namespace `namespace_id`, and in `source`, its
/// state in the fork, to the place where `source` has it, or `None` when the
/// rows have the same parent and name or either row is unbound.
pub(super) fn move_change(
    namespace_id: &NamespaceId,
    source: &InodeState,
    target: &InodeState,
) -> Result<Option<BindingChange>> {
    let (Some(from), Some(to)) = (target.edge(), source.edge()) else {
        return Ok(None);
    };
    if source.same_binding(target) {
        return Ok(None);
    }
    Ok(Some(BindingChange::Move {
        expected_binding_version: crate::binding_version::encode(from.binding, namespace_id),
        parent_inode_id: to.parent_inode_id,
        display_name: display_name(&to.display_name)?,
    }))
}

/// Returns the delete of an inode at `from`, the row that binds it in
/// `target`, its state in the merged-into namespace `namespace_id`.
pub(super) fn delete_change(
    namespace_id: &NamespaceId,
    target: &InodeState,
    from: &Edge,
) -> BindingChange {
    BindingChange::Delete {
        expected_binding_version: crate::binding_version::encode(from.binding, namespace_id),
        expected_revision_no: target
            .revision
            .as_ref()
            .filter(|_| target.is_visible())
            .map(|row| row.revision_no),
    }
}

/// Returns the restore that undoes the deletion at `deletion_seq` and binds
/// the inode where `source`, its state in the fork, has it, or `None` for the
/// root, which has no binding row.
pub(super) fn restore_change(
    deletion_seq: CommitSeq,
    source: &InodeState,
) -> Result<Option<BindingChange>> {
    let Some(to) = source.edge() else {
        return Ok(None);
    };
    Ok(Some(BindingChange::RestoreDeleted {
        deletion_seq,
        parent_inode_id: to.parent_inode_id,
        display_name: display_name(&to.display_name)?,
    }))
}

/// How a merge changes an inode's binding.
pub(super) enum BindingChange {
    /// The inode doesn't exist in the merged-into namespace, so the merge
    /// creates it under its ID in the fork.
    Create {
        parent_inode_id: InodeId,
        display_name: DisplayName,
        /// A file's content. A directory has none.
        content_ref: Option<ContentRef>,
    },
    Move {
        expected_binding_version: BindingVersion,
        parent_inode_id: InodeId,
        display_name: DisplayName,
    },
    Delete {
        expected_binding_version: BindingVersion,
        /// A file's revision in the merged-into namespace, which the commit
        /// expects with a precondition, because another writer can change
        /// the file's content without changing its binding version. A
        /// directory has none, and the subtree check and the head
        /// precondition cover its delete. A file that a deletion hides at
        /// the head has none either, because the precondition reads the
        /// state before the commit's restore, and no writer can change a
        /// hidden file's content without undoing the deletion that the
        /// commit's restore expects.
        expected_revision_no: Option<RevisionNo>,
    },
    /// The merged-into namespace deleted the inode in an earlier merge of
    /// the fork, and the fork undid the deletion, so the merge undoes it too
    /// and gives the inode its parent and name in the fork. The deletion's
    /// sequence identifies the deletion that the restore reverses.
    RestoreDeleted {
        deletion_seq: CommitSeq,
        parent_inode_id: InodeId,
        display_name: DisplayName,
    },
}

impl BindingChange {
    /// Returns the parent and name that a create, a move or a restore binds
    /// the inode to, or `None` for a delete.
    pub(super) fn destination(&self) -> Option<(InodeId, &DisplayName)> {
        match self {
            Self::Create {
                parent_inode_id,
                display_name,
                ..
            }
            | Self::Move {
                parent_inode_id,
                display_name,
                ..
            }
            | Self::RestoreDeleted {
                parent_inode_id,
                display_name,
                ..
            } => Some((*parent_inode_id, display_name)),
            Self::Delete { .. } => None,
        }
    }

    /// Returns the precondition that the change to `inode_id` needs beyond
    /// its operation, which only a file's delete has.
    pub(super) fn precondition(&self, inode_id: InodeId) -> Option<CommitPrecondition> {
        match self {
            Self::Delete {
                expected_revision_no: Some(expected_revision_no),
                ..
            } => Some(CommitPrecondition::FileRevision {
                inode_id,
                expected_revision_no: *expected_revision_no,
            }),
            _ => None,
        }
    }

    /// Returns the operation that makes the change to `inode_id`.
    pub(super) fn operation(&self, inode_id: InodeId, kind: InodeKind) -> FilesystemOperation {
        match self {
            Self::Create {
                parent_inode_id,
                display_name,
                content_ref,
                ..
            } => match content_ref {
                Some(content_ref) => FilesystemOperation::CreateFileByInode {
                    parent_inode_id: *parent_inode_id,
                    display_name: display_name.clone(),
                    content: loonfs_types::FileContent::Ref(content_ref.clone()),
                },
                None => FilesystemOperation::CreateDirectoryByInode {
                    parent_inode_id: *parent_inode_id,
                    display_name: display_name.clone(),
                },
            },
            Self::Move {
                expected_binding_version,
                parent_inode_id,
                display_name,
            } => FilesystemOperation::MoveByInode {
                inode_id,
                expected_binding_version: expected_binding_version.clone(),
                destination_parent_inode_id: *parent_inode_id,
                destination_display_name: display_name.clone(),
                precondition: loonfs_types::DestinationPrecondition::default(),
            },
            Self::RestoreDeleted {
                deletion_seq,
                parent_inode_id,
                display_name,
            } => FilesystemOperation::RestoreDeleted {
                inode_id,
                deletion_seq: *deletion_seq,
                destination: loonfs_types::options::RestoreDeletedDestination::Name {
                    parent_inode_id: *parent_inode_id,
                    display_name: display_name.clone(),
                },
            },
            Self::Delete {
                expected_binding_version,
                ..
            } => FilesystemOperation::DeleteByInode {
                inode_id,
                expected_binding_version: expected_binding_version.clone(),
                behavior: match kind {
                    InodeKind::Directory => DeleteDirectoryBehavior::Recursive,
                    InodeKind::File => DeleteDirectoryBehavior::NonRecursive,
                },
            },
        }
    }
}

/// Builds the revision update that sets a file's content to the fork's
/// revision `source`, against the revision `target`.
pub(super) fn revision_update(
    inode_id: InodeId,
    source: &RevisionRecord,
    target: &RevisionRecord,
) -> FilesystemOperation {
    FilesystemOperation::PutFileRevisionByInode {
        inode_id,
        content: loonfs_types::FileContent::Ref(source.content_ref.clone()),
        expected_revision_no: target.revision_no,
    }
}

/// Builds the attribute update that sets an inode's attributes to the
/// fork's, against `target`, or against no attributes for an inode that the
/// merge creates.
pub(super) fn attributes_update(
    inode_id: InodeId,
    source: &InodeState,
    target: Option<&InodeState>,
) -> FilesystemOperation {
    let source_attributes = source.attributes();
    let target_attributes = target.map(InodeState::attributes).unwrap_or_default();
    FilesystemOperation::UpdateAttributesByInode {
        inode_id,
        set: source_attributes
            .iter()
            .filter(|(key, value)| target_attributes.get(key) != Some(value))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect(),
        remove: target_attributes
            .iter()
            .filter(|(key, _)| source_attributes.get(key).is_none())
            .map(|(key, _)| key.clone())
            .collect(),
        expected_attributes_revision_no: target
            .map(|target| attributes_revision_no(target.attributes.as_ref())),
    }
}

/// Builds the access update that sets an inode's boundary flag and direct
/// grants to the fork's, against `target`, or against no access row for an
/// inode that the merge creates.
pub(super) fn access_update(
    inode_id: InodeId,
    source: &InodeState,
    target: Option<&InodeState>,
) -> FilesystemOperation {
    let (boundary, grants) = source.access();
    FilesystemOperation::UpdateAccessByInode {
        inode_id,
        boundary,
        grants,
        expected_access_revision_no: target
            .map(|target| access_revision_no(target.access.as_ref())),
    }
}

/// Parses a display name that a binding row stores.
pub(super) fn display_name(stored: &str) -> Result<DisplayName> {
    DisplayName::parse(stored).map_err(|error| {
        CoreError::NamespaceCorrupt(format!(
            "a binding row stores the display name {stored:?}, which isn't valid: {error}"
        ))
    })
}
