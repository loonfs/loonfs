//! Durable row keys, lookup prefixes, and Bloom filter probes for metadata
//! rows ([metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys)).

use crate::metadata_rows::{MetadataRow, MetadataRowFamily, TrashRecord, TrashRowAction};

impl MetadataRowFamily {
    /// Returns the fixed prefix before the first variable component in this
    /// family's row keys.
    ///
    /// Compaction uses the remaining components to group rows for retention.
    pub const fn row_key_prefix(self) -> &'static str {
        match self {
            Self::Inodes => lookup_keys::INODE_ROW_PREFIX,
            Self::DirentryBindings => lookup_keys::DIRENTRY_BINDING_ROW_PREFIX,
            Self::DirentryBindingsByChild => lookup_keys::DIRENTRY_BINDING_BY_CHILD_ROW_PREFIX,
            Self::FileRevisions => lookup_keys::FILE_REVISION_ROW_PREFIX,
            Self::Tombstones => lookup_keys::TOMBSTONE_ROW_PREFIX,
            Self::Trash => lookup_keys::TRASH_ROW_PREFIX,
            Self::CommitReceipts => lookup_keys::COMMIT_RECEIPT_ROW_PREFIX,
            Self::Commits => lookup_keys::COMMIT_ROW_PREFIX,
            Self::ContentLayouts => lookup_keys::CONTENT_LAYOUT_ROW_PREFIX,
            Self::ChainBytes => lookup_keys::CHAIN_BYTES_ROW_PREFIX,
            Self::AttributesRevisions => lookup_keys::ATTRIBUTES_REVISION_ROW_PREFIX,
            Self::AccessRevisions => lookup_keys::ACCESS_REVISION_ROW_PREFIX,
            Self::Merges => lookup_keys::MERGE_ROW_PREFIX,
        }
    }
}

impl TrashRowAction {
    /// The row-key component that orders a removal ahead of the row it
    /// removes.
    fn sort_rank(&self) -> u32 {
        match self {
            Self::Removed { .. } => lookup_keys::TRASH_RANK_REMOVED,
            Self::Listed { .. } => lookup_keys::TRASH_RANK_LISTED,
        }
    }
}

impl TrashRecord {
    /// Builds this row's durable key in trash-listing order.
    pub fn row_key(&self) -> String {
        lookup_keys::trash_row_key(
            self.deletion_seq,
            self.root_inode_id,
            self.action.sort_rank(),
        )
    }
}

impl MetadataRow {
    /// Builds this row's canonical durable key in its primary row family.
    ///
    /// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
    pub fn row_key(&self) -> String {
        self.row_key_for_family(match self {
            Self::Inode(_) => MetadataRowFamily::Inodes,
            Self::DirentryBinding(_) => MetadataRowFamily::DirentryBindings,
            Self::FileRevision(_) => MetadataRowFamily::FileRevisions,
            Self::Tombstone(_) => MetadataRowFamily::Tombstones,
            Self::Trash(_) => MetadataRowFamily::Trash,
            Self::CommitReceipt(_) => MetadataRowFamily::CommitReceipts,
            Self::Commit(_) => MetadataRowFamily::Commits,
            Self::Merge(_) => MetadataRowFamily::Merges,
            Self::ContentLayout(_) => MetadataRowFamily::ContentLayouts,
            Self::ChainBytes(_) => MetadataRowFamily::ChainBytes,
            Self::AttributesRevision(_) => MetadataRowFamily::AttributesRevisions,
            Self::AccessRevision(_) => MetadataRowFamily::AccessRevisions,
        })
    }

    /// Builds this row's durable key using the selected primary or secondary ordering.
    ///
    /// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
    pub fn row_key_for_family(&self, family: MetadataRowFamily) -> String {
        match self {
            Self::Inode(record) => lookup_keys::inode_key(record.inode_id),
            Self::DirentryBinding(record) => match family {
                MetadataRowFamily::DirentryBindings => Some(lookup_keys::direntry_bind_row_key(
                    record.parent_inode_id,
                    &record.name_key,
                    record.child_inode_id,
                    record.committed_seq,
                    record.delta_index,
                )),
                MetadataRowFamily::DirentryBindingsByChild => {
                    Some(lookup_keys::direntry_child_bind_row_key(
                        record.child_inode_id,
                        record.parent_inode_id,
                        &record.name_key,
                        record.committed_seq,
                        record.delta_index,
                    ))
                }
                MetadataRowFamily::Inodes
                | MetadataRowFamily::FileRevisions
                | MetadataRowFamily::Tombstones
                | MetadataRowFamily::Trash
                | MetadataRowFamily::CommitReceipts
                | MetadataRowFamily::Commits
                | MetadataRowFamily::ContentLayouts
                | MetadataRowFamily::ChainBytes
                | MetadataRowFamily::AttributesRevisions
                | MetadataRowFamily::AccessRevisions
                | MetadataRowFamily::Merges => None,
            }
            .expect("a binding row should use a binding family"),
            Self::FileRevision(record) => lookup_keys::revision_row_key(
                record.inode_id,
                record.revision_no,
                record.committed_seq,
                record.delta_index,
            ),
            Self::Tombstone(record) => lookup_keys::tombstone_row_key(
                record.root_inode_id,
                record.committed_seq,
                record.delta_index,
            ),
            Self::Trash(record) => lookup_keys::trash_row_key(
                record.deletion_seq,
                record.root_inode_id,
                record.action.sort_rank(),
            ),
            Self::CommitReceipt(record) => {
                lookup_keys::commit_receipt_row_key(&record.commit_id, record.committed_seq)
            }
            Self::Commit(record) => lookup_keys::commit_row_key(record.committed_seq),
            Self::Merge(record) => {
                lookup_keys::merge_row_key(&record.source_namespace_id, record.committed_seq)
            }
            Self::ContentLayout(record) => lookup_keys::content_layout_row_key(
                &record.content_id,
                record.size_bytes,
                record.committed_seq,
            ),
            Self::ChainBytes(record) => {
                lookup_keys::chain_bytes_row_key(&record.content_id, record.offset)
            }
            Self::AttributesRevision(record) => lookup_keys::attributes_row_key(
                record.inode_id,
                record.attributes_revision_no,
                record.committed_seq,
                record.delta_index,
            ),
            Self::AccessRevision(record) => lookup_keys::access_row_key(
                record.inode_id,
                record.access_revision_no,
                record.committed_seq,
                record.delta_index,
            ),
        }
    }

    /// Returns the Bloom filter key for this row in `family`.
    pub fn filter_key_for_family(&self, family: MetadataRowFamily) -> String {
        match self {
            Self::Inode(_) => self.row_key_for_family(family),
            Self::DirentryBinding(record) => match family {
                MetadataRowFamily::DirentryBindings => Some(lookup_keys::direntry_bind_probe(
                    record.parent_inode_id,
                    &record.name_key,
                )),
                MetadataRowFamily::DirentryBindingsByChild => {
                    Some(lookup_keys::direntry_child_probe(record.child_inode_id))
                }
                MetadataRowFamily::Inodes
                | MetadataRowFamily::FileRevisions
                | MetadataRowFamily::Tombstones
                | MetadataRowFamily::Trash
                | MetadataRowFamily::CommitReceipts
                | MetadataRowFamily::Commits
                | MetadataRowFamily::ContentLayouts
                | MetadataRowFamily::ChainBytes
                | MetadataRowFamily::AttributesRevisions
                | MetadataRowFamily::AccessRevisions
                | MetadataRowFamily::Merges => None,
            }
            .expect("a binding row should use a binding family"),
            Self::FileRevision(record) => lookup_keys::revision_probe(record.inode_id),
            Self::Tombstone(record) => lookup_keys::tombstone_probe(record.root_inode_id),
            Self::Trash(record) => {
                lookup_keys::trash_probe(record.deletion_seq, record.root_inode_id)
            }
            Self::CommitReceipt(record) => lookup_keys::commit_receipt_probe(&record.commit_id),
            Self::Commit(_) => self.row_key_for_family(family),
            Self::Merge(record) => lookup_keys::merge_probe(&record.source_namespace_id),
            Self::ContentLayout(record) => lookup_keys::content_layout_probe(&record.content_id),
            Self::ChainBytes(record) => lookup_keys::chain_bytes_probe(&record.content_id),
            Self::AttributesRevision(record) => lookup_keys::attributes_probe(record.inode_id),
            Self::AccessRevision(record) => lookup_keys::access_probe(record.inode_id),
        }
    }

    /// Returns the second Bloom filter key that a `direntry_bindings` row adds,
    /// which a directory listing probes for the parent's rows, or `None` for
    /// every other family.
    ///
    /// Consecutive rows of one parent share the key, so a writer adds it
    /// once per run of those rows.
    pub fn parent_filter_key_for_family(&self, family: MetadataRowFamily) -> Option<String> {
        match (self, family) {
            (Self::DirentryBinding(record), MetadataRowFamily::DirentryBindings) => {
                Some(lookup_keys::direntry_parent_probe(record.parent_inode_id))
            }
            _ => None,
        }
    }
}

/// Encodes an arbitrary string so it can occupy one component of a durable row key.
///
/// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
pub fn hex_encode_row_key_component(value: &str) -> String {
    crate::hex::hex_encode_bytes(value.as_bytes())
}

/// Builders for metadata row keys, lookup prefixes, and Bloom filter probes.
///
/// See [metadata rows and row keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
pub mod lookup_keys {
    use super::hex_encode_row_key_component;
    use crate::{
        AccessRevisionNo, AttributesRevisionNo, CommitId, CommitSeq, ContentId, InodeId, NameKey,
        NamespaceId, RevisionNo,
    };

    /// Prefix for inode row keys.
    pub const INODE_ROW_PREFIX: &str = "inode-";

    /// Prefix for file revision row keys.
    pub const FILE_REVISION_ROW_PREFIX: &str = "file-revision-";

    /// Prefix for commit row keys.
    pub const COMMIT_ROW_PREFIX: &str = "commit-";

    pub(super) const DIRENTRY_BINDING_ROW_PREFIX: &str = "direntry-binding-";
    pub(super) const DIRENTRY_BINDING_BY_CHILD_ROW_PREFIX: &str = "direntry-binding-by-child-";
    pub(super) const TOMBSTONE_ROW_PREFIX: &str = "tombstone-";
    pub(super) const CONTENT_LAYOUT_ROW_PREFIX: &str = "content-layout-";
    pub(super) const CHAIN_BYTES_ROW_PREFIX: &str = "chain-bytes-";
    pub(super) const COMMIT_RECEIPT_ROW_PREFIX: &str = "commit-receipt-";
    pub(super) const ATTRIBUTES_REVISION_ROW_PREFIX: &str = "attributes-revision-";
    pub(super) const ACCESS_REVISION_ROW_PREFIX: &str = "access-revision-";
    pub(super) const MERGE_ROW_PREFIX: &str = "merge-";

    /// Builds the exclusive lower bound after `row_key`.
    pub fn after_row_key(row_key: &str) -> String {
        format!("{row_key}\0")
    }

    /// Builds a commit row key.
    pub fn commit_row_key(seq: CommitSeq) -> String {
        format!("{COMMIT_ROW_PREFIX}{:020}", seq.0)
    }

    /// Builds an inode row key.
    pub fn inode_key(inode_id: InodeId) -> String {
        format!("{INODE_ROW_PREFIX}{}", inode_id.body())
    }

    /// Builds a scan bound immediately after an inode row.
    pub fn inode_key_after(inode_id: InodeId) -> String {
        after_row_key(&inode_key(inode_id))
    }

    /// Builds the Bloom filter probe for every binding under one parent.
    pub fn direntry_parent_probe(parent_inode_id: InodeId) -> String {
        format!("{DIRENTRY_BINDING_ROW_PREFIX}{}", parent_inode_id.body())
    }

    /// Builds the prefix for directory bindings under one parent.
    pub fn direntry_parent_prefix(parent_inode_id: InodeId) -> String {
        format!("{}-", direntry_parent_probe(parent_inode_id))
    }

    /// Builds the Bloom filter probe for a parent/name binding.
    pub fn direntry_bind_probe(parent_inode_id: InodeId, name_key: &NameKey) -> String {
        format!(
            "{}{}",
            direntry_parent_prefix(parent_inode_id),
            hex_encode_row_key_component(name_key.as_str())
        )
    }

    /// Builds the prefix for every version of a parent/name slot.
    pub fn direntry_bind_prefix(parent_inode_id: InodeId, name_key: &NameKey) -> String {
        format!("{}-", direntry_bind_probe(parent_inode_id, name_key))
    }

    /// Builds the prefix for every value of one edge in the slot index,
    /// newest first.
    pub fn direntry_bind_edge_prefix(
        parent_inode_id: InodeId,
        name_key: &NameKey,
        child_inode_id: InodeId,
    ) -> String {
        format!(
            "{}{}-",
            direntry_bind_prefix(parent_inode_id, name_key),
            child_inode_id.body()
        )
    }

    /// Builds a newest-first row key for one value of an edge in the slot
    /// index.
    pub fn direntry_bind_row_key(
        parent_inode_id: InodeId,
        name_key: &NameKey,
        child_inode_id: InodeId,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:010}",
            direntry_bind_edge_prefix(parent_inode_id, name_key, child_inode_id),
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }

    /// Builds the Bloom filter probe for bindings to one child inode.
    pub fn direntry_child_probe(child_inode_id: InodeId) -> String {
        format!(
            "{DIRENTRY_BINDING_BY_CHILD_ROW_PREFIX}{}",
            child_inode_id.body()
        )
    }

    /// Builds the reverse-index prefix for bindings to one child inode.
    pub fn direntry_child_prefix(child_inode_id: InodeId) -> String {
        format!("{}-", direntry_child_probe(child_inode_id))
    }

    /// Builds the prefix for every binding event of one edge in the child
    /// index, newest first.
    pub fn direntry_child_bind_edge_prefix(
        child_inode_id: InodeId,
        parent_inode_id: InodeId,
        name_key: &NameKey,
    ) -> String {
        format!(
            "{}{}-{}-",
            direntry_child_prefix(child_inode_id),
            parent_inode_id.body(),
            hex_encode_row_key_component(name_key.as_str())
        )
    }

    /// Builds a newest-first child-index row key for one binding event of an
    /// edge.
    pub(super) fn direntry_child_bind_row_key(
        child_inode_id: InodeId,
        parent_inode_id: InodeId,
        name_key: &NameKey,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:010}",
            direntry_child_bind_edge_prefix(child_inode_id, parent_inode_id, name_key),
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }

    /// Builds the Bloom filter probe for one tombstone root.
    pub fn tombstone_probe(root_inode_id: InodeId) -> String {
        format!("{TOMBSTONE_ROW_PREFIX}{}", root_inode_id.body())
    }

    /// Builds the prefix for a root inode's tombstone history.
    pub fn tombstone_prefix(root_inode_id: InodeId) -> String {
        format!("{}-", tombstone_probe(root_inode_id))
    }

    /// Builds a newest-first row key for one tombstone event.
    ///
    /// The action is stored in the value, so delete and revoke rows for one
    /// position share a key.
    pub(super) fn tombstone_row_key(
        root_inode_id: InodeId,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:010}",
            tombstone_prefix(root_inode_id),
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }

    /// Prefix for trash row keys.
    pub const TRASH_ROW_PREFIX: &str = "trash-";

    /// Rank of a restore's removal marker within one deletion position.
    /// It is the lowest rank on purpose: an ascending scan sees the removal
    /// before the row it removes, so a page never lists a deletion whose
    /// marker was going to arrive one page later.
    pub(super) const TRASH_RANK_REMOVED: u32 = 0;

    /// Rank of the listed row within one deletion position, and the highest
    /// rank the family defines.
    pub(super) const TRASH_RANK_LISTED: u32 = 1;

    /// Builds the Bloom filter probe for one deletion's listed and removed
    /// rows.
    pub(super) fn trash_probe(deletion_seq: CommitSeq, root_inode_id: InodeId) -> String {
        format!(
            "{TRASH_ROW_PREFIX}{:020}-{}",
            deletion_seq.0,
            root_inode_id.body()
        )
    }

    /// Builds a trash row key.
    pub(super) fn trash_row_key(
        deletion_seq: CommitSeq,
        root_inode_id: InodeId,
        sort_rank: u32,
    ) -> String {
        format!(
            "{}-{sort_rank:010}",
            trash_probe(deletion_seq, root_inode_id)
        )
    }

    /// Builds a trash scan bound after one deletion position.
    pub fn trash_key_after(deletion_seq: CommitSeq, root_inode_id: InodeId) -> String {
        after_row_key(&trash_row_key(
            deletion_seq,
            root_inode_id,
            TRASH_RANK_LISTED,
        ))
    }

    /// Builds a scan bound after every trash row whose deletion
    /// sequence is at or below `deletion_seq`.
    pub fn trash_key_after_seq(deletion_seq: CommitSeq) -> String {
        // `.` is the byte after the `-` that ends the sequence component, so
        // the bound sorts after every key of this sequence and before every
        // key of the next one.
        format!("{TRASH_ROW_PREFIX}{:020}.", deletion_seq.0)
    }

    /// Selects one chain in the Bloom filter.
    pub fn content_layout_probe(content_id: &ContentId) -> String {
        format!("{CONTENT_LAYOUT_ROW_PREFIX}{}", content_id.body())
    }

    /// Selects the rows for one content identity.
    pub fn content_layout_prefix(content_id: &ContentId) -> String {
        format!("{}-", content_layout_probe(content_id))
    }

    /// Orders the longest layout first, then the newest commit.
    pub fn content_layout_row_key(
        content_id: &ContentId,
        size_bytes: u64,
        committed_seq: CommitSeq,
    ) -> String {
        format!(
            "{}{:020}-{:020}",
            content_layout_prefix(content_id),
            u64::MAX - size_bytes,
            u64::MAX - committed_seq.0
        )
    }

    /// Builds the Bloom filter probe for one chain's bytes rows.
    pub fn chain_bytes_probe(content_id: &ContentId) -> String {
        format!("{CHAIN_BYTES_ROW_PREFIX}{}", content_id.body())
    }

    /// Builds the prefix for one chain's bytes rows, in offset order.
    pub fn chain_bytes_prefix(content_id: &ContentId) -> String {
        format!("{}-", chain_bytes_probe(content_id))
    }

    /// Builds a bytes row key, which orders one chain's rows by offset.
    pub(super) fn chain_bytes_row_key(content_id: &ContentId, offset: u64) -> String {
        format!("{}{offset:020}", chain_bytes_prefix(content_id))
    }

    /// Builds the Bloom filter probe for one commit ID.
    pub fn commit_receipt_probe(commit_id: &CommitId) -> String {
        format!(
            "{COMMIT_RECEIPT_ROW_PREFIX}{}",
            hex_encode_row_key_component(commit_id.as_str())
        )
    }

    /// Builds the prefix for receipts with one commit ID.
    pub fn commit_receipt_prefix(commit_id: &CommitId) -> String {
        format!("{}-", commit_receipt_probe(commit_id))
    }

    /// Builds a commit receipt row key.
    pub(super) fn commit_receipt_row_key(commit_id: &CommitId, committed_seq: CommitSeq) -> String {
        format!(
            "{}{:020}",
            commit_receipt_prefix(commit_id),
            committed_seq.0
        )
    }

    /// Builds the Bloom filter probe for the merges of one fork.
    pub fn merge_probe(source_namespace_id: &NamespaceId) -> String {
        format!(
            "{MERGE_ROW_PREFIX}{}",
            hex_encode_row_key_component(source_namespace_id.as_str())
        )
    }

    /// Builds the prefix for the newest-first merges of one fork.
    pub fn merge_prefix(source_namespace_id: &NamespaceId) -> String {
        format!("{}-", merge_probe(source_namespace_id))
    }

    /// Builds a newest-first merge index row key.
    pub(super) fn merge_row_key(
        source_namespace_id: &NamespaceId,
        committed_seq: CommitSeq,
    ) -> String {
        format!(
            "{}{:020}",
            merge_prefix(source_namespace_id),
            u64::MAX - committed_seq.0
        )
    }

    /// Builds the Bloom filter probe for an inode's revisions.
    pub fn revision_probe(inode_id: InodeId) -> String {
        format!("{FILE_REVISION_ROW_PREFIX}{}", inode_id.body())
    }

    /// Builds the prefix for an inode's newest-first revisions.
    pub fn revision_prefix(inode_id: InodeId) -> String {
        format!("{}-", revision_probe(inode_id))
    }

    /// Builds a prefix for one revision number within an inode.
    pub fn revision_no_prefix(inode_id: InodeId, revision_no: RevisionNo) -> String {
        format!(
            "{}{:020}-",
            revision_prefix(inode_id),
            u64::MAX - revision_no.0
        )
    }

    /// Builds a newest-first revision row key.
    pub fn revision_row_key(
        inode_id: InodeId,
        revision_no: RevisionNo,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:010}",
            revision_no_prefix(inode_id, revision_no),
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }

    /// Builds the Bloom filter probe for an inode's attribute revisions.
    pub fn attributes_probe(inode_id: InodeId) -> String {
        format!("{ATTRIBUTES_REVISION_ROW_PREFIX}{}", inode_id.body())
    }

    /// Builds the prefix for an inode's newest-first attribute revisions.
    pub fn attributes_prefix(inode_id: InodeId) -> String {
        format!("{}-", attributes_probe(inode_id))
    }

    /// Builds a row key for an attribute revision.
    pub(super) fn attributes_row_key(
        inode_id: InodeId,
        attributes_revision_no: AttributesRevisionNo,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:020}-{:010}",
            attributes_prefix(inode_id),
            u64::MAX - attributes_revision_no.0,
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }

    /// Builds the Bloom filter probe for an inode's access revisions.
    pub fn access_probe(inode_id: InodeId) -> String {
        format!("{ACCESS_REVISION_ROW_PREFIX}{}", inode_id.body())
    }

    /// Builds the prefix for an inode's newest-first access revisions.
    pub fn access_prefix(inode_id: InodeId) -> String {
        format!("{}-", access_probe(inode_id))
    }

    /// Builds a row key for an access revision.
    pub(super) fn access_row_key(
        inode_id: InodeId,
        access_revision_no: AccessRevisionNo,
        committed_seq: CommitSeq,
        delta_index: u32,
    ) -> String {
        format!(
            "{}{:020}-{:020}-{:010}",
            access_prefix(inode_id),
            u64::MAX - access_revision_no.0,
            u64::MAX - committed_seq.0,
            u32::MAX - delta_index
        )
    }
}

#[cfg(test)]
mod tests {
    use super::lookup_keys;
    use crate::metadata_rows::{
        AccessRevisionRecord, AttributesRevisionRecord, ChainBytesRecord, CommitReceiptRecord,
        ContentLayoutRecord, DeletedBinding, DirentryBindingRecord, DirentryBindingState,
        InodeRecord, MergeIndexRecord, MetadataRow, MetadataRowFamily, RevisionRecord,
        SubtreeTombstoneRecord, TombstoneRowAction, TrashRecord, TrashRowAction,
    };
    use crate::{CommitId, CommitSeq, InodeId, NameKey, NamespaceId};

    fn row_commit_id() -> CommitId {
        CommitId::parse("c_metadata_row").expect("commit id")
    }

    fn deleted_binding() -> DeletedBinding {
        DeletedBinding {
            parent_inode_id: InodeId(9),
            name_key: NameKey::parse("report.txt").expect("valid name key"),
            display_name: crate::DisplayName::parse("report.txt").expect("valid display name"),
        }
    }

    #[test]
    fn inode_row_keys_sort_by_ascending_inode_id() {
        // The inode family's durable order IS ascending inode id, which is
        // what lets a whole-namespace file walk resume from one bound.
        let ids = [9_u128, 0, 1 << 100, 10, u128::MAX];
        let key_of = |id: u128| lookup_keys::inode_key(InodeId(id));
        let mut keys: Vec<String> = ids.iter().copied().map(key_of).collect();
        keys.sort();

        let mut ascending_ids = ids;
        ascending_ids.sort_unstable();
        assert_eq!(
            keys,
            ascending_ids
                .iter()
                .copied()
                .map(key_of)
                .collect::<Vec<_>>(),
            "row-key order must agree with inode-id order"
        );
        assert!(keys
            .iter()
            .all(|key| key.starts_with(lookup_keys::INODE_ROW_PREFIX)));
    }

    #[test]
    fn the_inode_resume_bound_skips_its_own_row_and_nothing_after_it() {
        let resume = lookup_keys::inode_key_after(InodeId(7));
        assert!(resume > lookup_keys::inode_key(InodeId(7)));
        assert!(resume < lookup_keys::inode_key(InodeId(8)));
    }

    fn binding_record(name: &str, display_name: &str) -> DirentryBindingRecord {
        DirentryBindingRecord {
            parent_inode_id: InodeId(9),
            name_key: NameKey::parse(name).expect("valid name key"),
            state: DirentryBindingState::Bound {
                display_name: crate::DisplayName::parse(display_name).expect("valid display name"),
                revision: Some(crate::metadata_rows::RevisionSummary {
                    revision_no: crate::RevisionNo(1),
                    content_ref: crate::ContentRef::blob_v1(
                        crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                            .expect("valid content id"),
                        b"hello",
                        crate::ChecksumAlgorithm::Crc64nvme,
                    ),
                    revision_committed_by: crate::ActorId::loonfs(),
                    revision_committed_at_ms: 4_200,
                }),
            },
            child_inode_id: InodeId(42),
            child_kind: crate::InodeKind::File,
            child_created_by: crate::ActorId::loonfs(),
            child_created_at_ms: 4_200,
            committed_seq: CommitSeq(17),
            delta_index: 3,
            commit_id: row_commit_id(),
            committed_by: crate::ActorId::loonfs(),
            committed_at_ms: 4_200,
            bind_position: crate::metadata_rows::DeltaPosition {
                committed_seq: CommitSeq(17),
                delta_index: 3,
            },
        }
    }

    #[test]
    fn direntry_bind_row_key_supports_parent_and_child_indexes() {
        let row = MetadataRow::DirentryBinding(binding_record("report.txt", "Report.txt"));

        assert_eq!(
            row.row_key_for_family(MetadataRowFamily::DirentryBindings),
            "direntry-binding-00000000000000000000000009-7265706f72742e747874-0000000000000000000000001a-18446744073709551598-4294967292"
        );
        assert_eq!(
            row.row_key_for_family(MetadataRowFamily::DirentryBindingsByChild),
            "direntry-binding-by-child-0000000000000000000000001a-00000000000000000000000009-7265706f72742e747874-18446744073709551598-4294967292"
        );
        assert_eq!(
            row.parent_filter_key_for_family(MetadataRowFamily::DirentryBindings),
            Some("direntry-binding-00000000000000000000000009".to_owned())
        );
        assert_eq!(
            row.parent_filter_key_for_family(MetadataRowFamily::DirentryBindingsByChild),
            None
        );
    }

    /// Checks that the binding and tombstone histories sort newest first, so
    /// the first row at or below a sequence is the value at that sequence.
    #[test]
    fn binding_and_tombstone_histories_sort_newest_first() {
        let at = |seq: u64, delta_index: u32| {
            let mut record = binding_record("report.txt", "report.txt");
            record.committed_seq = CommitSeq(seq);
            record.delta_index = delta_index;
            MetadataRow::DirentryBinding(record)
        };
        let tombstone_at = |seq: u64, delta_index: u32| {
            MetadataRow::Tombstone(SubtreeTombstoneRecord {
                root_inode_id: InodeId(42),
                committed_seq: CommitSeq(seq),
                delta_index,
                commit_id: row_commit_id(),
                action: TombstoneRowAction::Set {
                    root_kind: crate::InodeKind::File,
                    deleted_binding: deleted_binding(),
                },
                committed_at_ms: 12_000,
                committed_by: crate::ActorId::loonfs(),
            })
        };
        for family in [
            MetadataRowFamily::DirentryBindings,
            MetadataRowFamily::DirentryBindingsByChild,
        ] {
            let keys = [at(12, 1), at(12, 0), at(11, 4)].map(|row| row.row_key_for_family(family));
            assert!(
                keys.windows(2).all(|pair| pair[0] < pair[1]),
                "{family:?}: {keys:?}"
            );
        }
        let keys = [
            tombstone_at(12, 1),
            tombstone_at(12, 0),
            tombstone_at(11, 4),
        ]
        .map(|row| row.row_key_for_family(MetadataRowFamily::Tombstones));
        assert!(keys.windows(2).all(|pair| pair[0] < pair[1]), "{keys:?}");
        assert_eq!(
            keys[0],
            "tombstone-0000000000000000000000001a-18446744073709551603-4294967294"
        );
        // Every value of an edge sorts under the edge's prefix.
        let edge = lookup_keys::direntry_bind_edge_prefix(
            InodeId(9),
            &NameKey::parse("report.txt").expect("valid name key"),
            InodeId(42),
        );
        assert!(at(12, 1)
            .row_key_for_family(MetadataRowFamily::DirentryBindings)
            .starts_with(&edge));
    }

    #[test]
    fn a_deletions_listed_and_removed_rows_share_one_filter_key() {
        let row = |action| {
            MetadataRow::Trash(TrashRecord {
                root_inode_id: InodeId(42),
                deletion_seq: CommitSeq(12),
                action,
            })
        };
        let listed = row(TrashRowAction::Listed {
            root_kind: crate::InodeKind::File,
            deleted_at_ms: 12_000,
            deleted_by: crate::ActorId::loonfs(),
            deleted_binding: deleted_binding(),
        });
        let removed = row(TrashRowAction::Removed {
            removed_seq: CommitSeq(15),
        });

        let filter_key = listed.filter_key_for_family(MetadataRowFamily::Trash);
        assert_eq!(
            filter_key,
            "trash-00000000000000000012-0000000000000000000000001a"
        );
        assert_eq!(
            removed.filter_key_for_family(MetadataRowFamily::Trash),
            filter_key
        );
        for row in [listed, removed] {
            assert!(row.row_key().starts_with(&format!("{filter_key}-")));
        }
    }

    #[test]
    fn whole_state_row_keys_sort_newest_revision_first_under_the_inode_prefix() {
        let row_of = |revision: u64, seq: u64, delta_index: u32| {
            MetadataRow::AttributesRevision(AttributesRevisionRecord {
                inode_id: InodeId(42),
                attributes_revision_no: crate::AttributesRevisionNo(revision),
                committed_seq: CommitSeq(seq),
                commit_id: row_commit_id(),
                delta_index,
                committed_by: crate::ActorId::loonfs(),
                committed_at_ms: 12_000 + seq,
                attributes: crate::Attributes::default(),
            })
        };
        let newest = row_of(3, 12, 1);
        let older = row_of(2, 11, 0);

        assert_eq!(
            newest.row_key_for_family(MetadataRowFamily::AttributesRevisions),
            "attributes-revision-0000000000000000000000001a-18446744073709551612-18446744073709551603-4294967294"
        );
        assert_eq!(
            newest.row_key(),
            newest.row_key_for_family(MetadataRowFamily::AttributesRevisions)
        );
        assert!(
            newest.row_key() < older.row_key(),
            "an ascending scan must reach the newest revision first"
        );
        let prefix = lookup_keys::attributes_prefix(InodeId(42));
        assert!(newest.row_key().starts_with(&prefix));
        assert!(older.row_key().starts_with(&prefix));
        // A point lookup probes the filter with the inode's shared key, and
        // the writer stores exactly that key.
        assert_eq!(
            newest.filter_key_for_family(MetadataRowFamily::AttributesRevisions),
            lookup_keys::attributes_probe(InodeId(42))
        );
        // Another inode's rows sort outside the prefix.
        assert!(!row_of(3, 12, 1)
            .row_key()
            .starts_with(&lookup_keys::attributes_prefix(InodeId(43))));

        let access_row = |revision, seq, delta_index| {
            MetadataRow::AccessRevision(AccessRevisionRecord {
                inode_id: InodeId(42),
                access_revision_no: crate::AccessRevisionNo(revision),
                committed_seq: CommitSeq(seq),
                commit_id: crate::CommitId::parse("c_access").expect("commit"),
                delta_index,
                committed_by: crate::ActorId::loonfs(),
                committed_at_ms: 1_000,
                boundary: false,
                grants: crate::AccessGrants::default(),
            })
        };
        let newest = access_row(3, 12, 1);
        let older = access_row(2, 11, 0);
        assert_eq!(
            newest.row_key(),
            "access-revision-0000000000000000000000001a-18446744073709551612-18446744073709551603-4294967294"
        );
        assert!(newest.row_key() < older.row_key());
        assert_eq!(
            newest.filter_key_for_family(MetadataRowFamily::AccessRevisions),
            lookup_keys::access_probe(InodeId(42))
        );
    }

    fn chain_bytes_row(offset: u64, bytes: Vec<u8>) -> ChainBytesRecord {
        ChainBytesRecord {
            content_id: crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                .expect("content id"),
            offset,
            committed_seq: CommitSeq(12),
            bytes,
        }
    }

    /// Checks that one chain's bytes rows share a prefix and a filter key,
    /// and sort by offset in number order.
    #[test]
    fn chain_bytes_rows_sort_one_chains_rows_by_offset() {
        let row = MetadataRow::ChainBytes(chain_bytes_row(9, b"nine".to_vec()));
        assert_eq!(
            row.row_key(),
            "chain-bytes-014d2pf2dbsqqg28t5cy4tqkff-00000000000000000009"
        );
        assert_eq!(
            row.filter_key_for_family(MetadataRowFamily::ChainBytes),
            "chain-bytes-014d2pf2dbsqqg28t5cy4tqkff"
        );
        let content_id =
            crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff").expect("content id");
        assert_eq!(
            row.filter_key_for_family(MetadataRowFamily::ChainBytes),
            lookup_keys::chain_bytes_probe(&content_id)
        );
        let mut keys = [10, u64::MAX, 9, 0, 100].map(|offset| {
            (
                MetadataRow::ChainBytes(chain_bytes_row(offset, vec![])).row_key(),
                offset,
            )
        });
        keys.sort();
        assert_eq!(
            keys.iter().map(|(_, offset)| *offset).collect::<Vec<_>>(),
            [0, 9, 10, 100, u64::MAX]
        );
        assert!(keys
            .iter()
            .all(|(key, _)| key.starts_with(&lookup_keys::chain_bytes_prefix(&content_id))));
    }

    fn merge_row(source: &str, committed_seq: u64) -> MergeIndexRecord {
        let source_namespace_id = NamespaceId::parse(source).expect("namespace");
        MergeIndexRecord {
            covered_by_namespace_id: source_namespace_id.clone(),
            source_namespace_id,
            committed_seq: CommitSeq(committed_seq),
            source_after_seq: CommitSeq(3),
            source_through_seq: CommitSeq(8),
        }
    }

    /// Checks that one fork's merges share a prefix and a filter key, sort
    /// newest first, and never sort among another fork's merges, even when
    /// one fork's ID begins with the other's.
    #[test]
    fn merge_rows_sort_each_forks_merges_newest_first() {
        let mut keys = [
            ("demo", 9),
            ("demo-fork", 4),
            ("demo", 30),
            ("demo-fork", 12),
        ]
        .map(|(source, committed_seq)| {
            let row = MetadataRow::Merge(merge_row(source, committed_seq));
            (row.row_key(), source, committed_seq)
        });
        keys.sort();
        assert_eq!(
            keys.map(|(_, source, committed_seq)| (source, committed_seq)),
            [
                ("demo", 30),
                ("demo", 9),
                ("demo-fork", 12),
                ("demo-fork", 4)
            ]
        );
        let source = NamespaceId::parse("demo-fork").expect("namespace");
        let row = MetadataRow::Merge(merge_row("demo-fork", 12));
        assert_eq!(
            row.row_key(),
            "merge-64656d6f2d666f726b-18446744073709551603"
        );
        assert!(row
            .row_key()
            .starts_with(&lookup_keys::merge_prefix(&source)));
        assert_eq!(
            row.filter_key_for_family(MetadataRowFamily::Merges),
            lookup_keys::merge_probe(&source)
        );
    }

    #[test]
    fn row_key_prefixes_match_the_row_keys_they_front() {
        let bind = MetadataRow::DirentryBinding(binding_record("report.txt", "report.txt"));
        let revision = MetadataRow::FileRevision(RevisionRecord {
            inode_id: InodeId(42),
            revision_no: crate::RevisionNo(7),
            committed_seq: CommitSeq(12),
            commit_id: row_commit_id(),
            committed_at_ms: 12_000,
            committed_by: crate::ActorId::loonfs(),
            delta_index: 3,
            content_ref: crate::ContentRef::blob_v1(
                crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                    .expect("valid content id"),
                b"row key prefix sample",
                crate::ChecksumAlgorithm::Crc64nvme,
            ),
        });
        let rows: [(MetadataRowFamily, MetadataRow); 11] = [
            (
                MetadataRowFamily::Inodes,
                MetadataRow::Inode(InodeRecord {
                    inode_id: InodeId(42),
                    inode_kind: crate::InodeKind::File,
                    committed_seq: CommitSeq(3),
                    commit_id: row_commit_id(),
                    committed_by: crate::ActorId::loonfs(),
                    committed_at_ms: 3_000,
                }),
            ),
            (MetadataRowFamily::DirentryBindings, bind.clone()),
            (MetadataRowFamily::DirentryBindingsByChild, bind),
            (MetadataRowFamily::FileRevisions, revision),
            (
                MetadataRowFamily::ContentLayouts,
                MetadataRow::ContentLayout(ContentLayoutRecord {
                    content_id: crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                        .expect("content id"),
                    committed_seq: CommitSeq(12),
                    size_bytes: 5,
                    layout: crate::ContentLayout {
                        creator_namespace_id: NamespaceId::parse("demo").expect("namespace"),
                        extents: vec![crate::ContentExtent {
                            content_id: crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                                .expect("content id"),
                            object: crate::ExtentObject::Whole {},
                            object_bytes: 5,
                            object_checksum: crate::Checksum::crc64nvme(b""),
                            offset: 0,
                            length: 5,
                        }],
                        rows_bytes: 0,
                    },
                }),
            ),
            (
                MetadataRowFamily::ChainBytes,
                MetadataRow::ChainBytes(chain_bytes_row(12, b"bytes".to_vec())),
            ),
            (
                MetadataRowFamily::Tombstones,
                MetadataRow::Tombstone(SubtreeTombstoneRecord {
                    root_inode_id: InodeId(42),
                    committed_seq: CommitSeq(12),
                    delta_index: 0,
                    commit_id: row_commit_id(),
                    action: TombstoneRowAction::Set {
                        root_kind: crate::InodeKind::File,
                        deleted_binding: deleted_binding(),
                    },
                    committed_at_ms: 12_000,
                    committed_by: crate::ActorId::loonfs(),
                }),
            ),
            (
                MetadataRowFamily::Trash,
                MetadataRow::Trash(TrashRecord {
                    root_inode_id: InodeId(42),
                    deletion_seq: CommitSeq(12),
                    action: TrashRowAction::Removed {
                        removed_seq: CommitSeq(15),
                    },
                }),
            ),
            (
                MetadataRowFamily::CommitReceipts,
                MetadataRow::CommitReceipt(CommitReceiptRecord {
                    commit_id: CommitId::parse("c_00000000000000000000000000000001")
                        .expect("commit id"),
                    committed_seq: CommitSeq(12),
                }),
            ),
            (
                MetadataRowFamily::AttributesRevisions,
                MetadataRow::AttributesRevision(AttributesRevisionRecord {
                    inode_id: InodeId(42),
                    attributes_revision_no: crate::AttributesRevisionNo(3),
                    committed_seq: CommitSeq(12),
                    commit_id: row_commit_id(),
                    delta_index: 0,
                    committed_by: crate::ActorId::loonfs(),
                    committed_at_ms: 12_000,
                    attributes: crate::Attributes::default(),
                }),
            ),
            (
                MetadataRowFamily::Merges,
                MetadataRow::Merge(merge_row("demo-fork", 12)),
            ),
        ];

        for (family, row) in rows {
            let row_key = row.row_key_for_family(family);
            let prefix = family.row_key_prefix();
            assert!(
                !prefix.is_empty(),
                "`{family:?}` declares no row-key prefix"
            );
            assert!(
                row_key.starts_with(prefix),
                "row key `{row_key}` for `{family:?}` does not start with `{prefix}`"
            );
        }
    }

    #[test]
    fn attribution_values_never_change_row_or_index_keys() {
        fn rows(actor: crate::ActorId) -> Vec<(MetadataRowFamily, MetadataRow)> {
            let mut binding = binding_record("report.txt", "report.txt");
            binding.committed_by = actor.clone();
            binding.child_created_by = actor.clone();
            if let DirentryBindingState::Bound {
                revision: Some(revision),
                ..
            } = &mut binding.state
            {
                revision.revision_committed_by = actor.clone();
            }
            vec![
                (
                    MetadataRowFamily::DirentryBindings,
                    MetadataRow::DirentryBinding(binding.clone()),
                ),
                (
                    MetadataRowFamily::DirentryBindingsByChild,
                    MetadataRow::DirentryBinding(binding),
                ),
                (
                    MetadataRowFamily::Inodes,
                    MetadataRow::Inode(InodeRecord {
                        inode_id: InodeId(42),
                        inode_kind: crate::InodeKind::File,
                        committed_seq: CommitSeq(3),
                        commit_id: row_commit_id(),
                        committed_by: actor.clone(),
                        committed_at_ms: 3_000,
                    }),
                ),
                (
                    MetadataRowFamily::FileRevisions,
                    MetadataRow::FileRevision(RevisionRecord {
                        inode_id: InodeId(42),
                        revision_no: crate::RevisionNo(7),
                        committed_seq: CommitSeq(12),
                        commit_id: row_commit_id(),
                        committed_at_ms: 12_000,
                        committed_by: actor.clone(),
                        delta_index: 3,
                        content_ref: crate::ContentRef::blob_v1(
                            crate::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                                .expect("content id"),
                            b"attribution key test",
                            crate::ChecksumAlgorithm::Crc64nvme,
                        ),
                    }),
                ),
                (
                    MetadataRowFamily::Tombstones,
                    MetadataRow::Tombstone(SubtreeTombstoneRecord {
                        root_inode_id: InodeId(42),
                        committed_seq: CommitSeq(12),
                        delta_index: 3,
                        commit_id: row_commit_id(),
                        action: TombstoneRowAction::Set {
                            root_kind: crate::InodeKind::File,
                            deleted_binding: deleted_binding(),
                        },
                        committed_at_ms: 12_000,
                        committed_by: actor.clone(),
                    }),
                ),
                (
                    MetadataRowFamily::Trash,
                    MetadataRow::Trash(TrashRecord {
                        root_inode_id: InodeId(42),
                        deletion_seq: CommitSeq(12),
                        action: TrashRowAction::Listed {
                            root_kind: crate::InodeKind::File,
                            deleted_at_ms: 12_000,
                            deleted_by: actor.clone(),
                            deleted_binding: deleted_binding(),
                        },
                    }),
                ),
                (
                    MetadataRowFamily::AttributesRevisions,
                    MetadataRow::AttributesRevision(AttributesRevisionRecord {
                        inode_id: InodeId(42),
                        attributes_revision_no: crate::AttributesRevisionNo(2),
                        committed_seq: CommitSeq(12),
                        commit_id: row_commit_id(),
                        delta_index: 3,
                        committed_by: actor,
                        committed_at_ms: 12_000,
                        attributes: crate::Attributes::default(),
                    }),
                ),
            ]
        }

        let actors = [
            crate::ActorId::parse("auth0|x").expect("actor id"),
            crate::ActorId::parse("x".repeat(256)).expect("256-byte actor id"),
            crate::ActorId::parse("external|actor").expect("external actor id"),
        ];
        let baseline = rows(actors[0].clone());
        for actor in actors.into_iter().skip(1) {
            let changed = rows(actor);
            for ((family, baseline), (changed_family, changed)) in baseline.iter().zip(&changed) {
                assert_eq!(family, changed_family);
                assert_eq!(
                    baseline.row_key_for_family(*family),
                    changed.row_key_for_family(*family)
                );
                assert_eq!(
                    baseline.filter_key_for_family(*family),
                    changed.filter_key_for_family(*family)
                );
            }
        }
    }
}
