//! At-head indexes over the in-memory metadata rows, maintained
//! incrementally as deltas apply so head reads skip the row scans.

use super::{
    AccessRevisionRecord, AttributesRevisionRecord, CommitReceiptRecord, ContentLayoutRecord,
    DirentryBindingRecord, InodeRecord, MetadataState, RevisionRecord, SubtreeTombstoneRecord,
};
use crate::heap_bytes::{hash_map_table_bytes, HeapBytes};
use loonfs_types::{
    AccessRevisionNo, AttributesRevisionNo, CommitId, CommitSeq, ContentId, InodeId, NameKey,
    RevisionNo,
};
use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MetadataIndexes {
    indexed_seq: CommitSeq,
    inode_by_id: HashMap<InodeId, InodeRecord>,
    latest_bind_by_parent_name: HashMap<(InodeId, NameKey), DirentryBindingRecord>,
    latest_binding_by_child: HashMap<InodeId, DirentryBindingRecord>,
    tombstone_by_root: HashMap<InodeId, SubtreeTombstoneRecord>,
    commit_receipt_by_id: HashMap<CommitId, CommitReceiptRecord>,
    content_layout_by_id: HashMap<loonfs_types::ContentId, ContentLayoutRecord>,
    latest_revision_by_inode: HashMap<InodeId, RevisionRecord>,
    latest_attributes_by_inode: HashMap<InodeId, AttributesRevisionRecord>,
    latest_access_by_inode: HashMap<InodeId, AccessRevisionRecord>,
    /// The largest `size_bytes` of the state's revisions of each content ID.
    revision_size_by_content: HashMap<ContentId, u64>,
    /// What the indexed keys and records own, since each index keeps its
    /// own copy of a row.
    owned_heap_bytes: usize,
}

impl Default for MetadataIndexes {
    fn default() -> Self {
        Self {
            indexed_seq: CommitSeq(0),
            inode_by_id: HashMap::new(),
            latest_bind_by_parent_name: HashMap::new(),
            latest_binding_by_child: HashMap::new(),
            tombstone_by_root: HashMap::new(),
            commit_receipt_by_id: HashMap::new(),
            content_layout_by_id: HashMap::new(),
            latest_revision_by_inode: HashMap::new(),
            latest_attributes_by_inode: HashMap::new(),
            latest_access_by_inode: HashMap::new(),
            revision_size_by_content: HashMap::new(),
            owned_heap_bytes: 0,
        }
    }
}

impl MetadataIndexes {
    pub(super) fn rebuild(state: &MetadataState) -> Self {
        let mut indexes = Self::default();

        for inode in &state.inodes {
            indexes.record_inode(inode);
        }

        for binding in &state.direntry_bindings {
            indexes.record_binding(binding);
        }

        for revision in &state.revisions {
            indexes.record_revision(revision);
        }

        for tombstone in &state.subtree_tombstones {
            indexes.record_tombstone(tombstone);
        }

        for layout in &state.content_layouts {
            indexes.record_content_layout(layout);
        }
        for receipt in &state.commit_receipts {
            indexes.record_commit_receipt(receipt);
        }

        for attributes_revision in &state.attributes_revisions {
            indexes.record_attributes_revision(attributes_revision);
        }

        for access_revision in &state.access_revisions {
            indexes.record_access_revision(access_revision);
        }

        indexes
    }

    pub(super) fn indexed_seq(&self) -> CommitSeq {
        self.indexed_seq
    }

    /// The index tables plus what their keys and records own.
    pub(super) fn heap_bytes(&self) -> usize {
        hash_map_table_bytes(&self.inode_by_id)
            + hash_map_table_bytes(&self.latest_bind_by_parent_name)
            + hash_map_table_bytes(&self.latest_binding_by_child)
            + hash_map_table_bytes(&self.tombstone_by_root)
            + hash_map_table_bytes(&self.commit_receipt_by_id)
            + hash_map_table_bytes(&self.content_layout_by_id)
            + hash_map_table_bytes(&self.latest_revision_by_inode)
            + hash_map_table_bytes(&self.latest_attributes_by_inode)
            + hash_map_table_bytes(&self.latest_access_by_inode)
            + hash_map_table_bytes(&self.revision_size_by_content)
            + self.owned_heap_bytes
    }

    pub(super) fn inode(&self, inode_id: InodeId) -> Option<InodeRecord> {
        self.inode_by_id.get(&inode_id).cloned()
    }

    pub(super) fn active_child(
        &self,
        parent_inode_id: InodeId,
        name_key: &NameKey,
    ) -> Option<DirentryBindingRecord> {
        self.latest_bind(parent_inode_id, name_key)
            .filter(DirentryBindingRecord::is_bound)
    }

    pub(super) fn latest_bind(
        &self,
        parent_inode_id: InodeId,
        name_key: &NameKey,
    ) -> Option<DirentryBindingRecord> {
        self.latest_bind_in_slot(&(parent_inode_id, name_key.clone()))
    }

    /// Returns the newest binding in a directory slot (a parent inode ID and a
    /// name key), like [`Self::latest_bind`], for a caller that builds the slot
    /// once and looks up the same slot in several row states.
    pub(super) fn latest_bind_in_slot(
        &self,
        slot: &(InodeId, NameKey),
    ) -> Option<DirentryBindingRecord> {
        self.latest_bind_by_parent_name.get(slot).cloned()
    }

    pub(super) fn active_parent_for_child(
        &self,
        child_inode_id: InodeId,
    ) -> Option<DirentryBindingRecord> {
        self.latest_binding_by_child
            .get(&child_inode_id)
            .filter(|row| row.is_bound())
            .cloned()
    }

    /// Returns the child's newest binding, bound or unbound.
    pub(super) fn latest_binding_for_child(
        &self,
        child_inode_id: InodeId,
    ) -> Option<DirentryBindingRecord> {
        self.latest_binding_by_child.get(&child_inode_id).cloned()
    }

    /// Returns the root's newest tombstone event, whatever its action.
    pub(super) fn latest_tombstone(
        &self,
        root_inode_id: InodeId,
    ) -> Option<SubtreeTombstoneRecord> {
        self.tombstone_by_root.get(&root_inode_id).cloned()
    }

    pub(super) fn hiding_tombstone(
        &self,
        root_inode_id: InodeId,
    ) -> Option<SubtreeTombstoneRecord> {
        // The index keeps the newest record per root, whatever its action;
        // a revoke as the newest record means the subtree isn't hidden.
        self.tombstone_by_root
            .get(&root_inode_id)
            .filter(|tombstone| tombstone.action.hides_subtree())
            .cloned()
    }

    pub(super) fn commit_receipt(&self, commit_id: &CommitId) -> Option<&CommitReceiptRecord> {
        self.commit_receipt_by_id.get(commit_id)
    }

    pub(super) fn record_inode(&mut self, record: &InodeRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        self.owned_heap_bytes += record.heap_bytes();
        if let Some(replaced) = self.inode_by_id.insert(record.inode_id, record.clone()) {
            self.owned_heap_bytes -= replaced.heap_bytes();
        }
    }

    pub(super) fn record_binding(&mut self, record: &DirentryBindingRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.latest_bind_by_parent_name,
            &mut self.owned_heap_bytes,
            (record.parent_inode_id, record.name_key.clone()),
            record.clone(),
            DirentryBindingRecord::position,
        );
        // The child index stores binding events alone, like the durable
        // `direntry_bindings_by_child` family.
        if record.is_binding_event() {
            replace_if_newer(
                &mut self.latest_binding_by_child,
                &mut self.owned_heap_bytes,
                record.child_inode_id,
                record.clone(),
                DirentryBindingRecord::position,
            );
        }
    }

    pub(super) fn record_revision(&mut self, record: &RevisionRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.latest_revision_by_inode,
            &mut self.owned_heap_bytes,
            record.inode_id,
            record.clone(),
            revision_order_key,
        );
        replace_if_newer(
            &mut self.revision_size_by_content,
            &mut self.owned_heap_bytes,
            record.content_ref.content_id.clone(),
            record.content_ref.size_bytes,
            |size_bytes| *size_bytes,
        );
    }

    pub(super) fn record_attributes_revision(&mut self, record: &AttributesRevisionRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.latest_attributes_by_inode,
            &mut self.owned_heap_bytes,
            record.inode_id,
            record.clone(),
            attributes_order_key,
        );
    }

    pub(super) fn record_access_revision(&mut self, record: &AccessRevisionRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.latest_access_by_inode,
            &mut self.owned_heap_bytes,
            record.inode_id,
            record.clone(),
            access_order_key,
        );
    }

    pub(super) fn latest_revision(&self, inode_id: InodeId) -> Option<&RevisionRecord> {
        self.latest_revision_by_inode.get(&inode_id)
    }

    pub(super) fn latest_attributes_revision(
        &self,
        inode_id: InodeId,
    ) -> Option<&AttributesRevisionRecord> {
        self.latest_attributes_by_inode.get(&inode_id)
    }

    pub(super) fn latest_access_revision(
        &self,
        inode_id: InodeId,
    ) -> Option<&AccessRevisionRecord> {
        self.latest_access_by_inode.get(&inode_id)
    }

    /// Returns the largest `size_bytes` of the state's revisions of
    /// `content_id`.
    pub(super) fn revision_size(&self, content_id: &ContentId) -> Option<u64> {
        self.revision_size_by_content.get(content_id).copied()
    }

    pub(super) fn record_tombstone(&mut self, record: &SubtreeTombstoneRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.tombstone_by_root,
            &mut self.owned_heap_bytes,
            record.root_inode_id,
            record.clone(),
            tombstone_order_key,
        );
    }

    pub(super) fn content_layout(
        &self,
        content_id: &loonfs_types::ContentId,
    ) -> Option<&ContentLayoutRecord> {
        self.content_layout_by_id.get(content_id)
    }

    pub(super) fn record_content_layout(&mut self, record: &ContentLayoutRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.content_layout_by_id,
            &mut self.owned_heap_bytes,
            record.content_id.clone(),
            record.clone(),
            |row| (row.size_bytes, row.committed_seq),
        );
    }

    pub(super) fn record_commit_receipt(&mut self, record: &CommitReceiptRecord) {
        self.indexed_seq = self.indexed_seq.max(record.committed_seq);
        replace_if_newer(
            &mut self.commit_receipt_by_id,
            &mut self.owned_heap_bytes,
            record.commit_id.clone(),
            record.clone(),
            |receipt| receipt.committed_seq,
        );
    }
}

fn replace_if_newer<K, V, O>(
    map: &mut HashMap<K, V>,
    owned_heap_bytes: &mut usize,
    key: K,
    value: V,
    order: impl Fn(&V) -> O,
) where
    K: Eq + std::hash::Hash + HeapBytes,
    V: HeapBytes,
    O: Ord,
{
    match map.get_mut(&key) {
        Some(existing) if order(&value) > order(existing) => {
            *owned_heap_bytes += value.heap_bytes();
            *owned_heap_bytes -= existing.heap_bytes();
            *existing = value;
        }
        Some(_) => {}
        None => {
            *owned_heap_bytes += key.heap_bytes() + value.heap_bytes();
            map.insert(key, value);
        }
    }
}

fn tombstone_order_key(record: &SubtreeTombstoneRecord) -> (CommitSeq, u32) {
    (record.committed_seq, record.delta_index)
}

/// Returns the key that orders an inode's revisions, with the newest row largest.
pub(super) fn revision_order_key(record: &RevisionRecord) -> (RevisionNo, CommitSeq, u32) {
    (record.revision_no, record.committed_seq, record.delta_index)
}

/// Returns the key that orders an inode's attributes revisions, with the newest row largest.
pub(super) fn attributes_order_key(
    record: &AttributesRevisionRecord,
) -> (AttributesRevisionNo, CommitSeq, u32) {
    (
        record.attributes_revision_no,
        record.committed_seq,
        record.delta_index,
    )
}

/// Returns the key that orders an inode's access revisions, with the newest row largest.
pub(super) fn access_order_key(
    record: &AccessRevisionRecord,
) -> (AccessRevisionNo, CommitSeq, u32) {
    (
        record.access_revision_no,
        record.committed_seq,
        record.delta_index,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::{AccessGrants, Attributes, ChecksumAlgorithm, ContentRef, NameKey};

    fn bind(parent: u64, name: &str, child: u64, seq: u64) -> DirentryBindingRecord {
        crate::test_support::binding_row(parent, name, child, seq)
    }

    fn content_id(number: u64) -> ContentId {
        ContentId::parse(format!("con_{number:026}")).expect("content id")
    }

    fn revision(revision_no: u64, seq: u64, delta_index: u32, size_bytes: usize) -> RevisionRecord {
        RevisionRecord {
            inode_id: InodeId(7),
            revision_no: RevisionNo(revision_no),
            committed_seq: CommitSeq(seq),
            commit_id: CommitId::parse(format!("c_{seq}")).expect("commit id"),
            committed_by: loonfs_test_support::test_actor(),
            committed_at_ms: 0,
            delta_index,
            content_ref: ContentRef::blob_v1(
                content_id(1),
                &vec![0; size_bytes],
                ChecksumAlgorithm::Crc64nvme,
            ),
        }
    }

    fn attributes(
        revision_no: u64,
        seq: u64,
        delta_index: u32,
        value: &str,
    ) -> AttributesRevisionRecord {
        AttributesRevisionRecord {
            inode_id: InodeId(7),
            attributes_revision_no: AttributesRevisionNo(revision_no),
            committed_seq: CommitSeq(seq),
            commit_id: CommitId::parse(format!("c_{seq}")).expect("commit id"),
            delta_index,
            committed_by: loonfs_test_support::test_actor(),
            committed_at_ms: 0,
            attributes: Attributes::new(
                [(
                    loonfs_types::AttributeKey::parse("owner").expect("attribute key"),
                    loonfs_types::AttributeValue::parse(value).expect("attribute value"),
                )]
                .into_iter()
                .collect(),
            )
            .expect("attributes"),
        }
    }

    fn access(revision_no: u64, seq: u64, delta_index: u32) -> AccessRevisionRecord {
        AccessRevisionRecord {
            inode_id: InodeId(7),
            access_revision_no: AccessRevisionNo(revision_no),
            committed_seq: CommitSeq(seq),
            commit_id: CommitId::parse(format!("c_{seq}")).expect("commit id"),
            delta_index,
            committed_by: loonfs_test_support::test_actor(),
            committed_at_ms: 0,
            boundary: false,
            grants: AccessGrants::default(),
        }
    }

    /// Each family's rows arrive out of order: a larger revision number at
    /// an earlier sequence, a smaller one at a later sequence, and two rows
    /// of one commit in reverse delta order.
    #[test]
    fn each_inode_index_keeps_the_newest_row_when_rows_arrive_out_of_order() {
        let mut indexes = MetadataIndexes::default();
        for (revision_no, seq, delta_index) in [(2, 30, 0), (1, 40, 0), (2, 30, 1), (1, 20, 0)] {
            indexes.record_revision(&revision(revision_no, seq, delta_index, 4));
            indexes.record_attributes_revision(&attributes(revision_no, seq, delta_index, "ada"));
            indexes.record_access_revision(&access(revision_no, seq, delta_index));
        }

        let newest = (RevisionNo(2), CommitSeq(30), 1);
        assert_eq!(
            indexes.latest_revision(InodeId(7)).map(revision_order_key),
            Some(newest)
        );
        assert_eq!(
            indexes
                .latest_attributes_revision(InodeId(7))
                .map(attributes_order_key),
            Some((AttributesRevisionNo(2), CommitSeq(30), 1))
        );
        assert_eq!(
            indexes
                .latest_access_revision(InodeId(7))
                .map(access_order_key),
            Some((AccessRevisionNo(2), CommitSeq(30), 1))
        );
        assert_eq!(indexes.latest_revision(InodeId(8)), None);
        assert_eq!(indexes.indexed_seq(), CommitSeq(40));
    }

    #[test]
    fn the_content_index_keeps_the_largest_revision_size_when_a_shorter_revision_follows() {
        let mut indexes = MetadataIndexes::default();
        for (revision_no, size_bytes) in [(1, 3), (2, 9), (3, 5)] {
            indexes.record_revision(&revision(revision_no, revision_no, 0, size_bytes));
        }

        assert_eq!(indexes.revision_size(&content_id(1)), Some(9));
        assert_eq!(indexes.revision_size(&content_id(2)), None);
    }

    /// A newer row with a longer value replaces the indexed row and raises
    /// the heap by the difference, an older row changes nothing, and a newer
    /// row with a shorter value lowers the heap again.
    #[test]
    fn index_heap_bytes_rise_and_fall_with_a_replaced_row() {
        let mut indexes = MetadataIndexes::default();
        let empty = indexes.heap_bytes();
        let short = attributes(1, 10, 0, "ada");
        indexes.record_attributes_revision(&short);
        let one_row = indexes.heap_bytes();
        assert!(one_row >= empty + short.heap_bytes());

        let long = attributes(2, 20, 0, &"v".repeat(4_096));
        indexes.record_attributes_revision(&long);
        assert_eq!(
            indexes.heap_bytes(),
            one_row + long.heap_bytes() - short.heap_bytes()
        );
        indexes.record_attributes_revision(&attributes(1, 5, 0, &"v".repeat(2_048)));
        assert_eq!(
            indexes.heap_bytes(),
            one_row + long.heap_bytes() - short.heap_bytes()
        );
        indexes.record_attributes_revision(&attributes(3, 30, 0, "ada"));
        assert_eq!(indexes.heap_bytes(), one_row);

        let before_revisions = indexes.heap_bytes();
        let first = revision(1, 10, 0, 4);
        indexes.record_revision(&first);
        let with_revision = indexes.heap_bytes();
        assert!(
            with_revision >= before_revisions + first.heap_bytes() + content_id(1).heap_bytes()
        );
        indexes.record_revision(&revision(2, 20, 0, 9));
        assert_eq!(indexes.heap_bytes(), with_revision);
        indexes.record_access_revision(&access(1, 10, 0));
        let with_access = indexes.heap_bytes();
        indexes.record_access_revision(&access(2, 20, 0));
        assert_eq!(indexes.heap_bytes(), with_access);
    }

    #[test]
    fn an_out_of_order_bind_does_not_evict_the_childs_newer_binding() {
        let mut indexes = MetadataIndexes::default();
        let newer = bind(2, "renamed", 7, 30);
        let older = bind(1, "original", 7, 10);

        let mut unbound = older.clone();
        unbound.committed_seq = CommitSeq(20);
        unbound.state = loonfs_types::format::manifest::DirentryBindingState::Unbound {};
        indexes.record_binding(&unbound);
        indexes.record_binding(&newer);
        indexes.record_binding(&older);

        let parent = indexes
            .active_parent_for_child(InodeId(7))
            .expect("the child keeps its newer binding");
        assert_eq!(parent.committed_seq, CommitSeq(30));
        assert!(indexes
            .active_child(
                InodeId(2),
                &NameKey::parse("renamed").expect("valid name key")
            )
            .is_some());
        assert!(indexes
            .active_child(
                InodeId(1),
                &NameKey::parse("original").expect("valid name key")
            )
            .is_none());
    }

    #[test]
    fn a_stale_bind_does_not_orphan_the_name_slots_current_child() {
        let mut indexes = MetadataIndexes::default();
        indexes.record_binding(&bind(1, "original", 8, 20));
        indexes.record_binding(&bind(1, "renamed", 7, 30));
        indexes.record_binding(&bind(1, "original", 7, 10));

        let seven = indexes
            .active_parent_for_child(InodeId(7))
            .expect("child 7 keeps its newer binding");
        assert_eq!(seven.committed_seq, CommitSeq(30));
        let eight = indexes
            .active_parent_for_child(InodeId(8))
            .expect("child 8 keeps its binding");
        assert_eq!(eight.committed_seq, CommitSeq(20));
        let original = indexes
            .active_child(
                InodeId(1),
                &NameKey::parse("original").expect("valid name key"),
            )
            .expect("the name slot still holds child 8");
        assert_eq!(original.child_inode_id, InodeId(8));
    }
}
