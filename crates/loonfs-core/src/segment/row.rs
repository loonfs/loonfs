//! Converts in-memory metadata state into manifest rows, per family and in
//! row-key order.

use crate::metadata::{trash_record_from_tombstone, MetadataState};
use loonfs_types::format::manifest::{ContentLayoutRecord, MergeIndexRecord};
use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily, TrashRowAction};
use loonfs_types::{CommitSeq, ContentId};
use std::collections::HashMap;

#[cfg(test)]
pub(crate) fn metadata_states_equivalent(left: &MetadataState, right: &MetadataState) -> bool {
    MetadataRowFamily::ALL.into_iter().all(|family| {
        manifest_rows_for_family(left, family) == manifest_rows_for_family(right, family)
    })
}

pub(crate) fn manifest_rows_for_family(
    metadata_state: &MetadataState,
    family: MetadataRowFamily,
) -> Vec<MetadataRow> {
    let mut rows = match family {
        MetadataRowFamily::Inodes => metadata_state
            .inodes()
            .iter()
            .cloned()
            .map(MetadataRow::Inode)
            .collect::<Vec<_>>(),
        MetadataRowFamily::DirentryBindings => metadata_state
            .direntry_bindings()
            .iter()
            .cloned()
            .map(MetadataRow::DirentryBinding)
            .collect::<Vec<_>>(),
        // The child index stores the binding events, without the slot
        // index's summary rows.
        MetadataRowFamily::DirentryBindingsByChild => metadata_state
            .direntry_bindings()
            .iter()
            .filter(|binding| binding.is_binding_event())
            .cloned()
            .map(MetadataRow::DirentryBinding)
            .collect::<Vec<_>>(),
        MetadataRowFamily::FileRevisions => metadata_state
            .revisions()
            .iter()
            .cloned()
            .map(MetadataRow::FileRevision)
            .collect::<Vec<_>>(),
        MetadataRowFamily::Tombstones => metadata_state
            .subtree_tombstones()
            .iter()
            .cloned()
            .map(MetadataRow::Tombstone)
            .collect::<Vec<_>>(),
        MetadataRowFamily::Trash => metadata_state
            .subtree_tombstones()
            .iter()
            .map(trash_record_from_tombstone)
            .map(MetadataRow::Trash)
            .collect::<Vec<_>>(),
        MetadataRowFamily::ContentLayouts => metadata_state
            .content_layouts()
            .iter()
            .cloned()
            .map(MetadataRow::ContentLayout)
            .collect::<Vec<_>>(),
        MetadataRowFamily::CommitReceipts => metadata_state
            .commit_receipts()
            .iter()
            .cloned()
            .map(MetadataRow::CommitReceipt)
            .collect::<Vec<_>>(),
        MetadataRowFamily::Commits => metadata_state
            .commits()
            .iter()
            .cloned()
            .map(MetadataRow::Commit)
            .collect::<Vec<_>>(),
        MetadataRowFamily::Merges => metadata_state
            .commits()
            .iter()
            .flat_map(MergeIndexRecord::from_commit)
            .map(MetadataRow::Merge)
            .collect::<Vec<_>>(),
        MetadataRowFamily::AttributesRevisions => metadata_state
            .attributes_revisions()
            .iter()
            .cloned()
            .map(MetadataRow::AttributesRevision)
            .collect::<Vec<_>>(),
        MetadataRowFamily::AccessRevisions => metadata_state
            .access_revisions()
            .iter()
            .cloned()
            .map(MetadataRow::AccessRevision)
            .collect::<Vec<_>>(),
    };
    rows.sort_by_key(|row| row.row_key_for_family(family));
    if family == MetadataRowFamily::ContentLayouts {
        rows.dedup_by_key(|row| row.row_key_for_family(family));
    }
    rows
}

pub(crate) fn manifest_rows_for_family_after_seq(
    metadata_state: &MetadataState,
    family: MetadataRowFamily,
    after_seq: CommitSeq,
) -> Vec<MetadataRow> {
    manifest_rows_for_family(metadata_state, family)
        .into_iter()
        .filter(|row| manifest_row_commit_seq(row) > after_seq)
        .collect()
}

/// Adds the layout rows that the fold wrote to the tail's rows and restores
/// row-key order.
///
/// The tail's layout rows of a chain stay next to the fold's row, because a
/// commit unit (a commit batch, which keeps the engine from its plan through
/// its WAL put) that planned from the tail before the fold can list an object
/// that only a layout row in the tail lists, such as an extent that the fold
/// merged into a new object. Only a compaction drops a layout row, and a
/// compaction's install waits for the commit unit in flight.
pub(super) fn with_layouts(
    family: MetadataRowFamily,
    mut rows: Vec<MetadataRow>,
    layouts: &HashMap<ContentId, ContentLayoutRecord>,
) -> Vec<MetadataRow> {
    if family == MetadataRowFamily::ContentLayouts {
        // A fold writes a chain's layout only when the tail's pieces reach
        // past the greatest layout in the fold's view, and that view includes
        // the tail's rows. So the fold's row is the chain's longest, and no
        // tail row has the fold's row key.
        for row in &rows {
            if let MetadataRow::ContentLayout(record) = row {
                if let Some(folded) = layouts.get(&record.content_id) {
                    assert!(
                        record.size_bytes < folded.size_bytes,
                        "the fold's layout of chain `{}` ({} bytes) should be longer than the \
                         tail's layout at sequence {} ({} bytes)",
                        record.content_id,
                        folded.size_bytes,
                        record.committed_seq,
                        record.size_bytes,
                    );
                }
            }
        }
        rows.extend(layouts.values().cloned().map(MetadataRow::ContentLayout));
        rows.sort_by_key(MetadataRow::row_key);
    }
    rows
}

pub(crate) fn manifest_row_commit_seq(row: &MetadataRow) -> CommitSeq {
    match row {
        MetadataRow::Inode(record) => record.committed_seq,
        MetadataRow::DirentryBinding(record) => record.committed_seq,
        MetadataRow::FileRevision(record) => record.committed_seq,
        MetadataRow::Tombstone(record) => record.committed_seq,
        // A removal marker belongs to the run of the restore that produced
        // it, not to the run of the deletion whose key it repeats.
        MetadataRow::Trash(record) => match &record.action {
            TrashRowAction::Listed { .. } => record.deletion_seq,
            TrashRowAction::Removed { removed_seq } => *removed_seq,
        },
        MetadataRow::CommitReceipt(record) => record.committed_seq,
        MetadataRow::Commit(record) => record.committed_seq,
        MetadataRow::Merge(record) => record.committed_seq,
        MetadataRow::ContentLayout(record) => record.committed_seq,
        MetadataRow::AttributesRevision(record) => record.committed_seq,
        MetadataRow::AccessRevision(record) => record.committed_seq,
    }
}

#[cfg(test)]
pub(crate) fn manifest_row_kind(row: &MetadataRow) -> &'static str {
    match row {
        MetadataRow::Inode(_) => "inode",
        MetadataRow::DirentryBinding(_) => "direntry_binding",
        MetadataRow::FileRevision(_) => "file_revision",
        MetadataRow::Tombstone(_) => "tombstone",
        MetadataRow::Trash(_) => "trash",
        MetadataRow::CommitReceipt(_) => "commit_receipt",
        MetadataRow::Commit(_) => "commit",
        MetadataRow::Merge(_) => "merge",
        MetadataRow::ContentLayout(_) => "content_layout",
        MetadataRow::AttributesRevision(_) => "attributes_revision",
        MetadataRow::AccessRevision(_) => "access_revision",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::{
        Checksum, ContentExtent, ContentLayout, ExtentObject, NamespaceId, SpanObjectId,
    };

    /// A fold's run lists every object that the tail's layout rows of a
    /// chain list, next to the fold's longer row of the chain, which lists an
    /// object that merged them.
    #[test]
    fn a_folds_layouts_keep_every_tail_layout_row() {
        let creator = NamespaceId::parse("creator").expect("namespace");
        let chain = ContentId::generate();
        let upload = ContentId::generate();
        let layout_row = |committed_seq, extent: ContentExtent| ContentLayoutRecord {
            content_id: chain.clone(),
            committed_seq: CommitSeq(committed_seq),
            size_bytes: extent.length,
            layout: ContentLayout {
                creator_namespace_id: creator.clone(),
                extents: vec![extent],
                inline_extent_bytes: 0,
            },
            inline_extent: bytes::Bytes::new(),
        };
        let extent = |content_id: &ContentId, object, length| ContentExtent {
            content_id: content_id.clone(),
            object,
            object_bytes: length,
            object_checksum: Checksum::crc64nvme(b"x"),
            offset: 0,
            length,
        };
        let tail = [3, 4].map(|seq| layout_row(seq, extent(&upload, ExtentObject::Whole {}, 128)));
        let merged = ExtentObject::Span {
            object_id: SpanObjectId::generate(),
        };
        let folded = layout_row(5, extent(&chain, merged, 256));

        let rows = with_layouts(
            MetadataRowFamily::ContentLayouts,
            tail.iter()
                .cloned()
                .map(MetadataRow::ContentLayout)
                .collect(),
            &HashMap::from([(chain.clone(), folded.clone())]),
        );

        let mut expected: Vec<_> = tail
            .into_iter()
            .chain([folded])
            .map(MetadataRow::ContentLayout)
            .collect();
        expected.sort_by_key(MetadataRow::row_key);
        assert_eq!(rows, expected);
        assert!(matches!(&rows[0], MetadataRow::ContentLayout(row) if row.size_bytes == 256));
    }
}
