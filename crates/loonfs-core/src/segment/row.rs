//! Converts in-memory metadata state into manifest rows, per family and in
//! row-key order.

use crate::metadata::{trash_record_from_tombstone, MetadataState};
use crate::storage::tail_content::FoldedTailContent;
use loonfs_types::format::manifest::MergeIndexRecord;
use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily, TrashRowAction};
use loonfs_types::CommitSeq;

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
        // Only a fold writes a bytes row, so metadata state stores none (see
        // `with_fold_rows`).
        MetadataRowFamily::ChainBytes => Vec::new(),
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

/// Replaces the tail's layouts of the chains that a fold wrote with the
/// fold's layouts, moves the fold's bytes rows in, and restores row-key
/// order. Each family takes its rows out of `folded`, so the fold's output
/// is never copied.
pub(super) fn with_fold_rows(
    family: MetadataRowFamily,
    mut rows: Vec<MetadataRow>,
    folded: &mut FoldedTailContent,
) -> Vec<MetadataRow> {
    match family {
        MetadataRowFamily::ContentLayouts => {
            rows.retain(|row| !matches!(row, MetadataRow::ContentLayout(record) if folded.layouts.contains_key(&record.content_id)));
            rows.extend(
                std::mem::take(&mut folded.layouts)
                    .into_values()
                    .map(MetadataRow::ContentLayout),
            );
        }
        MetadataRowFamily::ChainBytes => {
            rows.extend(
                std::mem::take(&mut folded.rows)
                    .into_iter()
                    .map(MetadataRow::ChainBytes),
            );
        }
        _ => return rows,
    }
    rows.sort_by_key(MetadataRow::row_key);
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
        MetadataRow::ChainBytes(record) => record.committed_seq,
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
        MetadataRow::ChainBytes(_) => "chain_bytes",
        MetadataRow::AttributesRevision(_) => "attributes_revision",
        MetadataRow::AccessRevision(_) => "access_revision",
    }
}
