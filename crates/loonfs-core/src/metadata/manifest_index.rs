//! Seq-scoped metadata lookups served from manifest segments via verified
//! scans.

use super::row_decode::{
    access_revision_from_manifest_row, attributes_revision_from_manifest_row, chain_bytes_row_end,
    commit_from_manifest_row, commit_receipt_from_manifest_row, direntry_binding_from_manifest_row,
    inode_from_manifest_row, merge_index_from_manifest_row, revision_from_manifest_row,
    tombstone_from_manifest_row, trash_from_manifest_row,
};
use crate::error::{CoreError, Result};
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, CommitReceiptRecord, ContentLayoutRecord,
    DirentryBindingRecord, InodeRecord, RevisionRecord, SubtreeTombstoneRecord, TrashRecord,
};
use crate::segment::{BlocksPerRefill, PageBounds, VerifiedMetadataSegments};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::lookup_keys;
use loonfs_types::format::manifest::{
    ChainBytesRecord, MergeIndexRecord, MetadataRow, MetadataRowFamily,
};
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::format::wal::WalCommitPayload;
use loonfs_types::{CommitId, CommitSeq, ContentId, InodeId, NameKey, NamespaceId, RevisionNo};

/// Returns the inode's row if the inode was created at or below
/// `visible_seq`.
pub(super) async fn inode_at_seq<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Option<InodeRecord>> {
    let key = lookup_keys::inode_key(inode_id);
    Ok(segments
        .find_row(MetadataRowFamily::Inodes, &key, &key, blocks_per_refill)
        .await?
        .map(inode_from_manifest_row)
        .transpose()?
        .filter(|inode| inode.committed_seq <= visible_seq))
}

pub(super) async fn commit_at_seq<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    seq: CommitSeq,
) -> Result<Option<WalCommitPayload>> {
    let key = lookup_keys::commit_row_key(seq);
    segments
        .find_row(MetadataRowFamily::Commits, &key, &key, BlocksPerRefill::One)
        .await?
        .map(commit_from_manifest_row)
        .transpose()
}

/// Up to `limit` commit records after `after_seq`, ending with the record
/// that takes the records' heap bytes to `max_bytes` or past.
pub(crate) async fn commits_after_page<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    after_seq: CommitSeq,
    limit: usize,
    max_bytes: usize,
) -> Result<Vec<WalCommitPayload>> {
    segments
        .scan_range_bounded(
            MetadataRowFamily::Commits,
            &lookup_keys::after_row_key(&lookup_keys::commit_row_key(after_seq)),
            string_prefix_upper_bound(lookup_keys::COMMIT_ROW_PREFIX).as_deref(),
            PageBounds {
                max_rows: limit,
                max_bytes,
            },
            None,
            BlocksPerRefill::KeyRange,
        )
        .await?
        .into_iter()
        .map(|(_, row)| commit_from_manifest_row(row))
        .collect()
}

/// One page of a directory's `direntry_bindings` rows from `lower_bound`, with
/// each row's stored key.
///
/// The scan probes each segment's filter with the parent's probe, so it
/// skips the segments of a run that has no row under the parent. Its
/// refills read ahead past the parent's last row, because a recursive
/// listing scans the tree's next directories right after this one (see
/// [`BlocksPerRefill::ReadAhead`]).
pub(crate) async fn direntry_bindings_page<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    parent_inode_id: InodeId,
    lower_bound: &str,
    limit: usize,
) -> Result<Vec<(String, DirentryBindingRecord)>> {
    let upper_bound =
        string_prefix_upper_bound(&lookup_keys::direntry_parent_prefix(parent_inode_id));
    segments
        .scan_range(
            MetadataRowFamily::DirentryBindings,
            lower_bound,
            upper_bound.as_deref(),
            limit,
            Some(&lookup_keys::direntry_parent_probe(parent_inode_id)),
            BlocksPerRefill::ReadAhead,
        )
        .await?
        .into_iter()
        .map(|(row_key, row)| Ok((row_key, direntry_binding_from_manifest_row(row)?)))
        .collect()
}

/// The first row at or below `visible_seq` of each edge of one directory
/// slot, which the slot's value at that sequence is among.
pub(super) async fn direntry_bindings_for_parent_name<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    parent_inode_id: InodeId,
    name_key: &NameKey,
    visible_seq: CommitSeq,
) -> Result<Vec<DirentryBindingRecord>> {
    newest_edge_rows(
        segments,
        MetadataRowFamily::DirentryBindings,
        &lookup_keys::direntry_bind_prefix(parent_inode_id, name_key),
        &lookup_keys::direntry_bind_probe(parent_inode_id, name_key),
        slot_edge_end,
        BlocksPerRefill::KeyRange,
        visible_seq,
    )
    .await
}

/// The first binding event at or below `visible_seq` of each edge of one
/// child, which the child's binding at that sequence is among.
pub(super) async fn direntry_bindings_for_child<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    child_inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Vec<DirentryBindingRecord>> {
    newest_edge_rows(
        segments,
        MetadataRowFamily::DirentryBindingsByChild,
        &lookup_keys::direntry_child_prefix(child_inode_id),
        &lookup_keys::direntry_child_probe(child_inode_id),
        child_edge_end,
        blocks_per_refill,
        visible_seq,
    )
    .await
}

/// Rows one page of an edge walk reads. An edge's first row at or below the
/// read's sequence is usually the edge's first row, so a page covers a few
/// edges, and an edge with more rows costs one more page.
const EDGE_WALK_PAGE_ROWS: usize = 16;

/// Returns the key just past every row of `record`'s edge in the slot index,
/// where a scan that has read the edge's value resumes.
pub(crate) fn slot_edge_end(record: &DirentryBindingRecord) -> String {
    let edge_prefix = lookup_keys::direntry_bind_edge_prefix(
        record.parent_inode_id,
        &record.name_key,
        record.child_inode_id,
    );
    string_prefix_upper_bound(&edge_prefix).expect("an edge prefix should end in a hyphen")
}

/// Returns the key just past every row of `record`'s edge in the child index.
fn child_edge_end(record: &DirentryBindingRecord) -> String {
    let edge_prefix = lookup_keys::direntry_child_bind_edge_prefix(
        record.child_inode_id,
        record.parent_inode_id,
        &record.name_key,
    );
    string_prefix_upper_bound(&edge_prefix).expect("an edge prefix should end in a hyphen")
}

/// The first row at or below `visible_seq` of each edge under `prefix`, in
/// key order.
///
/// Both binding families sort an edge's rows newest first, so the walk takes
/// an edge's first row at or below the sequence and then starts its next
/// page past the edge, without reading the edge's older rows. A file whose
/// edge has ten thousand summary rows costs one row to resolve.
///
/// A read that sees every row of the manifest reads the newest run that has
/// a row in the remaining range, as
/// [`VerifiedMetadataSegments::scan_prefix_in_newest_run_for_lookup`]
/// describes, and a read below a run's sequence merges every run.
async fn newest_edge_rows<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    family: MetadataRowFamily,
    prefix: &str,
    filter_probe: &str,
    edge_end: fn(&DirentryBindingRecord) -> String,
    blocks_per_refill: BlocksPerRefill,
    visible_seq: CommitSeq,
) -> Result<Vec<DirentryBindingRecord>> {
    let newest_run_only = segments.every_row_is_visible_at(visible_seq);
    // A merge of the runs reads the prefix as a key range.
    let every_run_refill = match blocks_per_refill {
        BlocksPerRefill::One => BlocksPerRefill::KeyRange,
        reads_more => reads_more,
    };
    let upper_bound = string_prefix_upper_bound(prefix);
    let mut lower_bound = prefix.to_owned();
    let mut edges: Vec<DirentryBindingRecord> = Vec::new();
    loop {
        let page = if newest_run_only {
            segments
                .scan_prefix_in_newest_run_for_lookup(
                    family,
                    prefix,
                    &lower_bound,
                    filter_probe,
                    EDGE_WALK_PAGE_ROWS,
                    blocks_per_refill,
                )
                .await?
        } else {
            segments
                .scan_range(
                    family,
                    &lower_bound,
                    upper_bound.as_deref(),
                    EDGE_WALK_PAGE_ROWS,
                    Some(filter_probe),
                    every_run_refill,
                )
                .await?
        };
        let full = page.len() == EDGE_WALK_PAGE_ROWS;
        let Some(mut next_lower_bound) = page
            .last()
            .map(|(row_key, _)| lookup_keys::after_row_key(row_key))
        else {
            break;
        };
        let mut read_edge_end: Option<String> = None;
        for (row_key, row) in page {
            if read_edge_end
                .as_deref()
                .is_some_and(|end| row_key.as_str() < end)
            {
                continue;
            }
            let record = direntry_binding_from_manifest_row(row)?;
            if record.committed_seq > visible_seq {
                continue;
            }
            read_edge_end = Some(edge_end(&record));
            edges.push(record);
        }
        if !full {
            break;
        }
        if let Some(end) = read_edge_end {
            next_lower_bound = next_lower_bound.max(end);
        }
        lower_bound = next_lower_bound;
    }
    Ok(edges)
}

/// Returns the inode's newest revision at or below `visible_seq`.
///
/// An inode's revision numbers increase with the sequence, so the family's
/// order (highest revision number first) is also newest sequence first, and
/// the first row at or below `visible_seq` is the newest revision at that
/// sequence.
pub(super) async fn latest_revision_by_inode<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Option<RevisionRecord>> {
    newest_row_under_prefix(
        segments,
        MetadataRowFamily::FileRevisions,
        lookup_keys::revision_prefix(inode_id),
        lookup_keys::revision_probe(inode_id),
        visible_seq,
        blocks_per_refill,
        revision_from_manifest_row,
        |record| record.committed_seq,
    )
    .await
}

/// Returns revision `revision_no` of the inode if that revision was
/// committed at or below `visible_seq`.
pub(super) async fn revision_by_inode_no<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    inode_id: InodeId,
    revision_no: RevisionNo,
    visible_seq: CommitSeq,
) -> Result<Option<RevisionRecord>> {
    let exact_prefix = lookup_keys::revision_no_prefix(inode_id, revision_no);
    let filter_probe = lookup_keys::revision_probe(inode_id);
    Ok(segments
        .scan_range(
            MetadataRowFamily::FileRevisions,
            &exact_prefix,
            string_prefix_upper_bound(&exact_prefix).as_deref(),
            1,
            Some(&filter_probe),
            BlocksPerRefill::One,
        )
        .await?
        .into_iter()
        .next()
        .map(|(_, row)| revision_from_manifest_row(row))
        .transpose()?
        .filter(|revision| revision.committed_seq <= visible_seq))
}

/// Returns up to `limit` rows of the revisions family from `lower_bound`, in
/// key order, with each row's stored key, whatever their sequences. With an
/// `inode_id`, the page holds only that inode's revisions.
pub(super) async fn revisions_page<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    lower_bound: &str,
    inode_id: Option<InodeId>,
    limit: usize,
) -> Result<Vec<(String, RevisionRecord)>> {
    let rows = match inode_id {
        Some(inode_id) => {
            segments
                .scan_range(
                    MetadataRowFamily::FileRevisions,
                    lower_bound,
                    string_prefix_upper_bound(&lookup_keys::revision_prefix(inode_id)).as_deref(),
                    limit,
                    Some(&lookup_keys::revision_probe(inode_id)),
                    BlocksPerRefill::KeyRange,
                )
                .await?
        }
        None => {
            segments
                .scan_range(
                    MetadataRowFamily::FileRevisions,
                    lower_bound,
                    string_prefix_upper_bound(lookup_keys::FILE_REVISION_ROW_PREFIX).as_deref(),
                    limit,
                    None,
                    BlocksPerRefill::KeyRange,
                )
                .await?
        }
    };
    rows.into_iter()
        .map(|(row_key, row)| Ok((row_key, revision_from_manifest_row(row)?)))
        .collect()
}

/// One key-ordered page of the derived trash family, with each
/// row's stored key. The trash listing's whole durable read: the family is
/// keyed by deletion position, so a page is a range scan whose cost follows
/// the page, not the namespace's deletion history.
pub(crate) async fn trash_rows_page<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    lower_bound: &str,
    upper_bound: Option<&str>,
    limit: usize,
) -> Result<Vec<(String, TrashRecord)>> {
    segments
        .scan_range(
            MetadataRowFamily::Trash,
            lower_bound,
            upper_bound,
            limit,
            None,
            BlocksPerRefill::KeyRange,
        )
        .await?
        .into_iter()
        .map(|(row_key, row)| Ok((row_key, trash_from_manifest_row(row)?)))
        .collect()
}

/// The root's newest tombstone event at or below `visible_seq`, which
/// decides whether the root hides its subtree at that sequence.
pub(super) async fn newest_tombstone_for_root<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    root_inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Option<SubtreeTombstoneRecord>> {
    newest_row_under_prefix(
        segments,
        MetadataRowFamily::Tombstones,
        lookup_keys::tombstone_prefix(root_inode_id),
        lookup_keys::tombstone_probe(root_inode_id),
        visible_seq,
        blocks_per_refill,
        tombstone_from_manifest_row,
        |record| record.committed_seq,
    )
    .await
}

/// Returns the longest layout of `content_id` in the manifest, whatever the
/// read's sequence.
///
/// Layout rows aren't history, and a longer layout of a chain covers every
/// shorter prefix, so a read that takes a revision's size from its revision
/// row locates the same bytes through a layout committed after the read's
/// sequence. The callers that use a layout's own size or its presence
/// (append planning and the published-content checks) run on views at or
/// above the manifest's head.
pub(super) async fn content_layout<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    content_id: &loonfs_types::ContentId,
) -> Result<Option<ContentLayoutRecord>> {
    let prefix = lookup_keys::content_layout_prefix(content_id);
    let upper_bound = string_prefix_upper_bound(&prefix);
    let rows = segments
        .scan_range(
            MetadataRowFamily::ContentLayouts,
            &prefix,
            upper_bound.as_deref(),
            1,
            Some(&lookup_keys::content_layout_probe(content_id)),
            BlocksPerRefill::One,
        )
        .await?;
    rows.into_iter()
        .next()
        .map(|(_, row)| super::row_decode::content_layout_from_manifest_row(row))
        .transpose()
}

/// Returns the bytes rows of `content_id` whose keys are at or after
/// `lower_bound` and whose offsets are below `end_offset`, in offset order,
/// with each row's stored key. The page ends with the row that takes the
/// rows' bytes to `max_bytes` or past (see [`PageBounds`]).
///
/// A row of another kind, a bytes row whose fields don't match its key, or
/// a bytes row outside the bounds of [`chain_bytes_row_end`] is corruption,
/// because a reader finds a row by its key and then reads the row's fields. The error includes the stored key, which identifies the
/// chain and the offset.
pub(crate) async fn chain_bytes_page<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    content_id: &ContentId,
    lower_bound: &str,
    end_offset: u64,
    max_bytes: usize,
) -> Result<Vec<(String, ChainBytesRecord)>> {
    let rows = segments
        .scan_range_bounded(
            MetadataRowFamily::ChainBytes,
            lower_bound,
            Some(&lookup_keys::chain_bytes_row_key(content_id, end_offset)),
            PageBounds {
                max_rows: usize::MAX,
                max_bytes,
            },
            Some(&lookup_keys::chain_bytes_probe(content_id)),
            BlocksPerRefill::KeyRange,
        )
        .await?;
    rows.into_iter()
        .map(|(row_key, row)| {
            let MetadataRow::ChainBytes(record) = row else {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "bytes row key `{row_key}` of content `{content_id}` stores the foreign row `{}`",
                    row.row_key()
                )));
            };
            if record.content_id != *content_id
                || row_key != lookup_keys::chain_bytes_row_key(&record.content_id, record.offset)
            {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "bytes row `{row_key}` of content `{content_id}` records content `{}` at offset {}",
                    record.content_id, record.offset
                )));
            }
            chain_bytes_row_end(&record)?;
            Ok((row_key, record))
        })
        .collect()
}

/// Returns the newest receipt of `commit_id` at or below `visible_seq`.
pub(super) async fn commit_receipt<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    commit_id: &CommitId,
    visible_seq: CommitSeq,
) -> Result<Option<CommitReceiptRecord>> {
    let filter_probe = lookup_keys::commit_receipt_probe(commit_id);
    let prefix = lookup_keys::commit_receipt_prefix(commit_id);
    let receipts: Vec<CommitReceiptRecord> = segments
        .scan_range(
            MetadataRowFamily::CommitReceipts,
            &prefix,
            string_prefix_upper_bound(&prefix).as_deref(),
            usize::MAX,
            Some(&filter_probe),
            BlocksPerRefill::KeyRange,
        )
        .await?
        .into_iter()
        .map(|(_, row)| commit_receipt_from_manifest_row(row))
        .collect::<Result<_>>()?;
    Ok(receipts
        .into_iter()
        .filter(|receipt| receipt.committed_seq <= visible_seq)
        .max_by_key(|receipt| receipt.committed_seq))
}

/// Returns the newest merge from `source_namespace_id` at or below
/// `visible_seq`.
pub(super) async fn newest_merge<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    source_namespace_id: &NamespaceId,
    visible_seq: CommitSeq,
) -> Result<Option<MergeIndexRecord>> {
    newest_row_under_prefix(
        segments,
        MetadataRowFamily::Merges,
        lookup_keys::merge_prefix(source_namespace_id),
        lookup_keys::merge_probe(source_namespace_id),
        visible_seq,
        BlocksPerRefill::One,
        merge_index_from_manifest_row,
        |record| record.committed_seq,
    )
    .await
}

/// Rows that one attribute lookup below a run's sequence fetches per
/// manifest round-trip, as it walks past the revisions committed after its
/// sequence.
const WHOLE_STATE_RAW_SCAN_LIMIT: usize = 16;

pub(super) async fn attributes_by_inode<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Option<AttributesRevisionRecord>> {
    newest_row_under_prefix(
        segments,
        MetadataRowFamily::AttributesRevisions,
        lookup_keys::attributes_prefix(inode_id),
        lookup_keys::attributes_probe(inode_id),
        visible_seq,
        blocks_per_refill,
        attributes_revision_from_manifest_row,
        |record| record.committed_seq,
    )
    .await
}

pub(super) async fn access_by_inode<S: ObjectStore + ?Sized>(
    segments: &VerifiedMetadataSegments<'_, S>,
    inode_id: InodeId,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
) -> Result<Option<AccessRevisionRecord>> {
    newest_row_under_prefix(
        segments,
        MetadataRowFamily::AccessRevisions,
        lookup_keys::access_prefix(inode_id),
        lookup_keys::access_probe(inode_id),
        visible_seq,
        blocks_per_refill,
        access_revision_from_manifest_row,
        |record| record.committed_seq,
    )
    .await
}

/// Returns the newest row under `prefix` at or below `visible_seq` in a
/// family whose keys sort the rows of one prefix newest first (`revisions`
/// or a whole-state family, which invert the revision number, the
/// sequence, and the delta index, `tombstones`, which inverts the sequence
/// and the delta index, or `merges`, which inverts the sequence), so the
/// first row at or below the sequence is the result.
///
/// A read that sees every row of the manifest takes the first row of the
/// newest run that has one. A read below a run's sequence merges every run,
/// because the newest run's rows could all be above the read.
///
/// With [`BlocksPerRefill::One`], the lookup fetches the blocks that contain
/// the prefix's rows and no others. With [`BlocksPerRefill::ReadAhead`], a
/// fetch continues into the blocks after the prefix's rows, which helps a
/// read that looks up the rows of many inodes in turn.
#[allow(
    clippy::too_many_arguments,
    reason = "each family's lookup passes its own prefix, probe, and row decoder"
)]
async fn newest_row_under_prefix<S, R>(
    segments: &VerifiedMetadataSegments<'_, S>,
    family: MetadataRowFamily,
    prefix: String,
    filter_probe: String,
    visible_seq: CommitSeq,
    blocks_per_refill: BlocksPerRefill,
    decode: fn(MetadataRow) -> Result<R>,
    committed_seq: fn(&R) -> CommitSeq,
) -> Result<Option<R>>
where
    S: ObjectStore + ?Sized,
{
    if segments.every_row_is_visible_at(visible_seq) {
        return segments
            .scan_prefix_in_newest_run_for_lookup(
                family,
                &prefix,
                &prefix,
                &filter_probe,
                1,
                blocks_per_refill,
            )
            .await?
            .into_iter()
            .next()
            .map(|(_, row)| decode(row))
            .transpose();
    }
    // A merge of the runs reads the prefix as a key range.
    let blocks_per_refill = match blocks_per_refill {
        BlocksPerRefill::One => BlocksPerRefill::KeyRange,
        reads_more => reads_more,
    };
    let upper_bound = string_prefix_upper_bound(&prefix);
    let mut lower_bound = prefix;
    loop {
        let page = segments
            .scan_range(
                family,
                &lower_bound,
                upper_bound.as_deref(),
                WHOLE_STATE_RAW_SCAN_LIMIT,
                Some(&filter_probe),
                blocks_per_refill,
            )
            .await?;
        let page_len = page.len();
        let last_row_key = page.last().map(|(row_key, _)| row_key.clone());
        for (_, row) in page {
            let record = decode(row)?;
            if committed_seq(&record) <= visible_seq {
                return Ok(Some(record));
            }
        }
        if page_len < WHOLE_STATE_RAW_SCAN_LIMIT {
            return Ok(None);
        }
        let Some(last_row_key) = last_row_key else {
            return Ok(None);
        };
        lower_bound = lookup_keys::after_row_key(&last_row_key);
    }
}
