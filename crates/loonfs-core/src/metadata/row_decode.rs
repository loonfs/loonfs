//! Decodes durable manifest rows into the in-memory metadata record types.
//!
//! Every segment scan is family-scoped, so a row of any other kind in the
//! result is namespace corruption, not a case to skip: each decoder
//! hard-rejects foreign rows instead of filtering them out.

use crate::error::{CoreError, Result};
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, CommitReceiptRecord, ContentLayoutRecord,
    DirentryBindingRecord, InodeRecord, RevisionRecord, SubtreeTombstoneRecord, TrashRecord,
};
use loonfs_types::format::manifest::{ChainBytesRecord, MergeIndexRecord, MetadataRow};
use loonfs_types::format::wal::{WalCommitPayload, MAX_WAL_INLINE_CONTENT_BYTES};
use loonfs_types::u64_from_usize;

/// The scanned segment can only contain `expected_kind` rows; the foreign row's
/// self-keyed row key names its actual kind and identity.
fn foreign_row(expected_kind: &str, row: &MetadataRow) -> CoreError {
    CoreError::NamespaceCorrupt(format!(
        "manifest segment scan expected `{expected_kind}` rows but found foreign row `{}`",
        row.row_key()
    ))
}

pub(crate) fn inode_from_manifest_row(row: MetadataRow) -> Result<InodeRecord> {
    match row {
        MetadataRow::Inode(record) => Ok(record),
        other => Err(foreign_row("inode", &other)),
    }
}

pub(crate) fn direntry_binding_from_manifest_row(
    row: MetadataRow,
) -> Result<DirentryBindingRecord> {
    match row {
        MetadataRow::DirentryBinding(record) => Ok(record),
        other => Err(foreign_row("direntry_binding", &other)),
    }
}

pub(crate) fn revision_from_manifest_row(row: MetadataRow) -> Result<RevisionRecord> {
    match row {
        MetadataRow::FileRevision(record) => Ok(record),
        other => Err(foreign_row("file_revision", &other)),
    }
}

pub(crate) fn tombstone_from_manifest_row(row: MetadataRow) -> Result<SubtreeTombstoneRecord> {
    match row {
        MetadataRow::Tombstone(record) => Ok(record),
        other => Err(foreign_row("tombstone", &other)),
    }
}

pub(crate) fn trash_from_manifest_row(row: MetadataRow) -> Result<TrashRecord> {
    match row {
        MetadataRow::Trash(record) => Ok(record),
        other => Err(foreign_row("trash", &other)),
    }
}

pub(crate) fn content_layout_from_manifest_row(row: MetadataRow) -> Result<ContentLayoutRecord> {
    match row {
        MetadataRow::ContentLayout(record) => Ok(record),
        other => Err(foreign_row("content_layout", &other)),
    }
}

/// Returns the chain offset where the bytes of `record`, a decoded bytes
/// row, end, after checking the bounds that a fold writes every bytes row
/// within: the row's bytes aren't empty, are at most
/// `MAX_WAL_INLINE_CONTENT_BYTES`, and end at or below the largest offset
/// (format spec, "Metadata rows and row keys").
pub(crate) fn chain_bytes_row_end(record: &ChainBytesRecord) -> Result<u64> {
    let corrupt = |reason: &str| {
        CoreError::NamespaceCorrupt(format!(
            "the bytes row of content `{}` at offset {} {reason}",
            record.content_id, record.offset
        ))
    };
    if record.bytes.is_empty() {
        return Err(corrupt("has no bytes"));
    }
    if record.bytes.len() > MAX_WAL_INLINE_CONTENT_BYTES {
        return Err(corrupt(
            "has more than `MAX_WAL_INLINE_CONTENT_BYTES` bytes",
        ));
    }
    record
        .offset
        .checked_add(u64_from_usize(record.bytes.len()))
        .ok_or_else(|| corrupt("ends past the largest chain offset"))
}

pub(crate) fn commit_receipt_from_manifest_row(row: MetadataRow) -> Result<CommitReceiptRecord> {
    match row {
        MetadataRow::CommitReceipt(record) => Ok(record),
        other => Err(foreign_row("commit_receipt", &other)),
    }
}

pub(crate) fn merge_index_from_manifest_row(row: MetadataRow) -> Result<MergeIndexRecord> {
    match row {
        MetadataRow::Merge(record) => Ok(record),
        other => Err(foreign_row("merge", &other)),
    }
}

pub(crate) fn commit_from_manifest_row(row: MetadataRow) -> Result<WalCommitPayload> {
    match row {
        MetadataRow::Commit(record) if record.inline_content.is_empty() => Ok(record),
        MetadataRow::Commit(record) => Err(CoreError::NamespaceCorrupt(format!(
            "commit row at sequence `{}` carries inline content",
            record.committed_seq
        ))),
        other => Err(foreign_row("commit", &other)),
    }
}

pub(crate) fn attributes_revision_from_manifest_row(
    row: MetadataRow,
) -> Result<AttributesRevisionRecord> {
    match row {
        MetadataRow::AttributesRevision(record) => Ok(record),
        other => Err(foreign_row("attributes_revision", &other)),
    }
}

pub(crate) fn access_revision_from_manifest_row(row: MetadataRow) -> Result<AccessRevisionRecord> {
    match row {
        MetadataRow::AccessRevision(record) => Ok(record),
        other => Err(foreign_row("access_revision", &other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::format::manifest::TombstoneRowAction;
    use loonfs_types::ROOT_INODE_ID;
    use loonfs_types::{CommitId, CommitSeq, InodeId};
    use std::assert_matches;

    fn foreign() -> MetadataRow {
        MetadataRow::Inode(InodeRecord {
            inode_id: InodeId(7),
            inode_kind: loonfs_types::InodeKind::File,
            committed_seq: CommitSeq(3),
            commit_id: CommitId::parse("c_foreign_inode").expect("commit id"),
            committed_by: loonfs_types::ActorId::loonfs(),
            committed_at_ms: 4_000,
        })
    }

    #[test]
    fn wrong_kind_rows_are_namespace_corruption() {
        let error = direntry_binding_from_manifest_row(foreign())
            .expect_err("foreign row must be rejected");
        assert_matches!(&error, CoreError::NamespaceCorrupt(_));
        let message = error.to_string();
        assert!(message.contains("`direntry_binding`"), "{message}");
        assert!(
            message.contains("inode-00000000000000000000000007"),
            "{message}"
        );

        assert_matches!(
            revision_from_manifest_row(foreign())
                .expect_err("a revision decoder should reject a foreign row"),
            CoreError::NamespaceCorrupt(_)
        );
        assert_matches!(
            tombstone_from_manifest_row(foreign())
                .expect_err("a tombstone decoder should reject a foreign row"),
            CoreError::NamespaceCorrupt(_)
        );
        assert_matches!(
            commit_receipt_from_manifest_row(foreign())
                .expect_err("a commit receipt decoder should reject a foreign row"),
            CoreError::NamespaceCorrupt(_)
        );
        assert_matches!(
            attributes_revision_from_manifest_row(foreign())
                .expect_err("an attributes revision decoder should reject a foreign row"),
            CoreError::NamespaceCorrupt(_)
        );
        let tombstone = MetadataRow::Tombstone(SubtreeTombstoneRecord {
            root_inode_id: ROOT_INODE_ID,
            committed_seq: CommitSeq(1),
            delta_index: 0,
            commit_id: CommitId::parse("c_foreign_tombstone").expect("commit id"),
            action: TombstoneRowAction::Set {
                root_kind: loonfs_types::InodeKind::File,
                deleted_binding: loonfs_types::format::manifest::DeletedBinding {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: loonfs_types::NameKey::parse("foreign").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("foreign")
                        .expect("valid display name"),
                },
            },
            committed_at_ms: 4_000,
            committed_by: loonfs_types::ActorId::loonfs(),
        });
        assert_matches!(
            inode_from_manifest_row(tombstone)
                .expect_err("an inode decoder should reject a tombstone row"),
            CoreError::NamespaceCorrupt(_)
        );
    }
}
