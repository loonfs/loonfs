//! Metadata rows and unfolded content pieces from the WAL tail.

use super::frame::WalObjectError;
use crate::heap_bytes::{arc_bytes, hash_map_table_bytes, HeapBytes};
use crate::metadata::{ContentLayoutRecord, MetadataState, RevisionRecord, RowOrders};
use bytes::Bytes;
use loonfs_types::format::manifest::ManifestActivity;
use loonfs_types::format::wal::{
    committed_activity, WalCommitPayload, WalCommits, WalDelta, WalInlineContent, WalObjectBody,
};
use loonfs_types::{CommitSeq, ContentId, ContentRef, NamespaceId};
use std::collections::{hash_map::Entry, HashMap};
use std::mem::size_of;
use std::sync::Arc;

/// Contains the WAL tail after a manifest as one chunk per WAL object, oldest
/// first.
///
/// Replay already downloaded the resident bytes, so reads need no content
/// request for them. The WAL-tail budget bounds the bytes of the tails
/// that the read cache keeps. A writer session keeps its own tail, which the
/// write stop and the inline tail limit bound.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProjectedWalTail {
    chunks: Vec<Arc<TailChunk>>,
    activity: ManifestActivity,
    inline_bytes: usize,
    wal_bytes: usize,
}

/// One WAL object's commits: its rows, its content pieces, and its activity.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TailChunk {
    pub(crate) first_seq: CommitSeq,
    pub(crate) rows: MetadataState,
    /// The order of each listed family's rows, which listings merge.
    pub(crate) orders: RowOrders,
    activity: ManifestActivity,
    contents: Vec<ProjectedContent>,
    content_positions: HashMap<ContentId, usize>,
    inline_bytes: usize,
    /// The WAL object's size in the store.
    wal_bytes: usize,
    /// What the content entries own besides their bytes: content ids,
    /// references, checksums, creators, and piece slots.
    inline_entry_heap_bytes: usize,
}

/// One content id's unfolded pieces, ordered by offset, with the longest
/// reference the tail has to it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProjectedContent {
    pub(crate) content_ref: ContentRef,
    pub(crate) committed_seq: CommitSeq,
    pub(crate) pieces: Vec<ProjectedPiece>,
    /// The namespace whose WAL object includes the chain's first piece in
    /// the tail. A namespace's WAL includes pieces only for chains that the
    /// namespace created (rule 1 of the WAL records), so this is the chain's
    /// creator.
    pub(crate) creator_namespace_id: NamespaceId,
}

impl ProjectedContent {
    pub(crate) fn new(
        content_ref: &ContentRef,
        committed_seq: CommitSeq,
        creator_namespace_id: &NamespaceId,
    ) -> Self {
        Self {
            content_ref: content_ref.clone(),
            committed_seq,
            pieces: Vec::new(),
            creator_namespace_id: creator_namespace_id.clone(),
        }
    }

    pub(crate) fn insert_piece(
        &mut self,
        content_ref: &ContentRef,
        piece: ProjectedPiece,
        committed_seq: CommitSeq,
    ) -> Option<ProjectedPiece> {
        if content_ref.size_bytes > self.content_ref.size_bytes {
            self.content_ref = content_ref.clone();
            self.committed_seq = committed_seq;
        }
        match self
            .pieces
            .binary_search_by_key(&piece.offset, |piece| piece.offset)
        {
            Ok(index) => Some(std::mem::replace(&mut self.pieces[index], piece)),
            Err(index) => {
                self.pieces.insert(index, piece);
                None
            }
        }
    }

    fn combine(&mut self, later: &ProjectedContent) {
        for piece in &later.pieces {
            self.insert_piece(&later.content_ref, piece.clone(), later.committed_seq);
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ProjectedPiece {
    pub(crate) offset: u64,
    pub(crate) bytes: Bytes,
}

impl ProjectedPiece {
    pub(crate) fn end(&self) -> u64 {
        self.offset + self.bytes.len() as u64
    }
}

impl ProjectedWalTail {
    pub(crate) fn from_rows(rows: MetadataState) -> Self {
        Self {
            chunks: vec![Arc::new(TailChunk::new(CommitSeq(0), rows))],
            ..Self::default()
        }
    }

    /// Appends the body of one WAL object in `namespace_id`. `wal_bytes` is
    /// that object's stored size. A data WAL object adds a chunk, and a fence
    /// adds no chunk and no bytes.
    pub(crate) fn push_object(
        &mut self,
        namespace_id: &NamespaceId,
        body: &WalObjectBody,
        wal_bytes: usize,
    ) -> Result<(), WalObjectError> {
        match body {
            WalObjectBody::Commits(commits) => self.push_chunk(Arc::new(TailChunk::from_records(
                namespace_id,
                commits,
                wal_bytes,
            )?)),
            WalObjectBody::Fence => Ok(()),
        }
    }

    fn push_chunk(&mut self, chunk: Arc<TailChunk>) -> Result<(), WalObjectError> {
        self.activity = self
            .activity
            .checked_add(chunk.activity)
            .ok_or(WalObjectError::ActivityOverflow)?;
        self.inline_bytes += chunk.inline_bytes;
        self.wal_bytes += chunk.wal_bytes;
        self.chunks.push(chunk);
        Ok(())
    }

    /// Returns the chunks of the commits after `seq`, which are the tail above
    /// a manifest that folded this tail's WAL through the commit at `seq`.
    /// `head_seq` is the newest commit in this tail. Returns `None` when `seq`
    /// isn't the last commit of a chunk.
    ///
    /// A fold folds whole WAL objects and commit sequences have no gaps, so
    /// the first chunk after the fold starts at the sequence after `seq`.
    pub(crate) fn after_seq(&self, seq: CommitSeq, head_seq: CommitSeq) -> Option<Self> {
        let mut after = Self::default();
        for chunk in self.chunks.iter().filter(|chunk| chunk.first_seq > seq) {
            after
                .push_chunk(Arc::clone(chunk))
                .expect("part of a tail's activity should fit, because the whole tail's does");
        }
        let ends_a_chunk = match after.chunks.first() {
            Some(first) => seq.successor().ok() == Some(first.first_seq),
            None => seq == head_seq,
        };
        ends_a_chunk.then_some(after)
    }

    #[cfg(test)]
    pub(crate) fn chunks(&self) -> &[Arc<TailChunk>] {
        &self.chunks
    }

    /// The rows of every chunk a view at `visible_seq` can see, newest first.
    pub(crate) fn row_states(
        &self,
        visible_seq: CommitSeq,
    ) -> impl Iterator<Item = &MetadataState> {
        self.visible_chunks(visible_seq).map(|chunk| &chunk.rows)
    }

    /// Returns the earliest `committed_at_ms` of the commits that a view at
    /// `visible_seq` can see, or `None` when the view sees no commit in the
    /// tail, such as a tail of fences alone.
    pub(crate) fn oldest_commit_at_ms(&self, visible_seq: CommitSeq) -> Option<u64> {
        self.row_states(visible_seq)
            .flat_map(MetadataState::commits)
            .map(|commit| commit.committed_at_ms)
            .min()
    }

    /// Returns whether a commit that a view at `visible_seq` can see is older
    /// than [`MAX_TAIL_COMMIT_AGE_MS`](crate::limits::MAX_TAIL_COMMIT_AGE_MS)
    /// at `now_ms`, by the commit's `committed_at_ms`.
    pub(crate) fn has_commit_older_than_max_age(
        &self,
        visible_seq: CommitSeq,
        now_ms: u64,
    ) -> bool {
        self.oldest_commit_at_ms(visible_seq)
            .is_some_and(|committed_at_ms| {
                now_ms.saturating_sub(committed_at_ms) > crate::limits::MAX_TAIL_COMMIT_AGE_MS
            })
    }

    /// Every chunk a view at `visible_seq` can see, newest first.
    pub(crate) fn visible_chunks(
        &self,
        visible_seq: CommitSeq,
    ) -> impl Iterator<Item = &TailChunk> {
        self.chunks
            .iter()
            .rev()
            .filter(move |chunk| chunk.first_seq <= visible_seq)
            .map(Arc::as_ref)
    }

    /// The unfolded pieces of the content `content_ref` names, when the
    /// tail contains any.
    pub(crate) fn content(&self, content_ref: &ContentRef) -> Option<ProjectedContent> {
        let mut found = self
            .chunks
            .iter()
            .filter_map(|chunk| chunk.content(content_ref));
        let mut combined = found.next()?.clone();
        for later in found {
            combined.combine(later);
        }
        Some(combined)
    }

    /// Contents with pieces, in the order the tail first named them.
    pub(crate) fn contents(&self) -> Vec<ProjectedContent> {
        let mut positions: HashMap<&ContentId, usize> = HashMap::new();
        let mut combined: Vec<ProjectedContent> = Vec::new();
        for content in self.chunks.iter().flat_map(|chunk| &chunk.contents) {
            match positions.entry(&content.content_ref.content_id) {
                Entry::Occupied(position) => combined[*position.get()].combine(content),
                Entry::Vacant(vacant) => {
                    vacant.insert(combined.len());
                    combined.push(content.clone());
                }
            }
        }
        combined
    }

    pub(crate) fn combined_rows(&self) -> MetadataState {
        let rows = || self.chunks.iter().map(|chunk| &chunk.rows);
        MetadataState::from_rows(
            rows().flat_map(MetadataState::inodes).cloned().collect(),
            rows()
                .flat_map(MetadataState::direntry_bindings)
                .cloned()
                .collect(),
            rows().flat_map(MetadataState::revisions).cloned().collect(),
            rows()
                .flat_map(MetadataState::subtree_tombstones)
                .cloned()
                .collect(),
            rows()
                .flat_map(MetadataState::commit_receipts)
                .cloned()
                .collect(),
            rows().flat_map(MetadataState::commits).cloned().collect(),
            rows()
                .flat_map(MetadataState::attributes_revisions)
                .cloned()
                .collect(),
            rows()
                .flat_map(MetadataState::content_layouts)
                .cloned()
                .collect(),
            rows()
                .flat_map(MetadataState::access_revisions)
                .cloned()
                .collect(),
        )
    }

    pub(crate) fn revisions(&self) -> impl Iterator<Item = &RevisionRecord> {
        self.chunks.iter().flat_map(|chunk| chunk.rows.revisions())
    }

    pub(crate) fn content_layouts(&self) -> impl Iterator<Item = &ContentLayoutRecord> {
        self.chunks
            .iter()
            .flat_map(|chunk| chunk.rows.content_layouts())
    }

    #[cfg(test)]
    pub(crate) fn find_commit_receipt(
        &self,
        commit_id: &loonfs_types::CommitId,
    ) -> Option<&crate::metadata::CommitReceiptRecord> {
        self.chunks
            .iter()
            .rev()
            .find_map(|chunk| chunk.rows.find_commit_receipt(commit_id))
    }

    pub(crate) fn activity(&self) -> ManifestActivity {
        self.activity
    }

    pub(crate) fn inline_bytes(&self) -> usize {
        self.inline_bytes
    }

    /// Returns the stored sizes of the tail's WAL objects with commits.
    pub(crate) fn wal_bytes(&self) -> usize {
        self.wal_bytes
    }

    /// The heap the projection keeps behind the `Arc` that every owner shares.
    /// Each tail counts every chunk it contains, including chunks another tail
    /// shares.
    pub fn decoded_bytes(&self) -> usize {
        arc_bytes::<Self>()
            + self.chunks.capacity() * size_of::<Arc<TailChunk>>()
            + self
                .chunks
                .iter()
                .map(|chunk| chunk.decoded_bytes())
                .sum::<usize>()
    }
}

impl TailChunk {
    fn new(first_seq: CommitSeq, rows: MetadataState) -> Self {
        Self {
            first_seq,
            orders: RowOrders::new(&rows),
            rows,
            activity: ManifestActivity::default(),
            contents: Vec::new(),
            content_positions: HashMap::new(),
            inline_bytes: 0,
            wal_bytes: 0,
            inline_entry_heap_bytes: 0,
        }
    }

    /// Applies each commit of one WAL object of `namespace_id`, whose size in
    /// the store is `wal_bytes`: its pieces, then its rows.
    fn from_records(
        namespace_id: &NamespaceId,
        records: &WalCommits,
        wal_bytes: usize,
    ) -> Result<Self, WalObjectError> {
        let first_seq = records.oldest().committed_seq;
        let mut chunk = Self {
            wal_bytes,
            ..Self::new(first_seq, MetadataState::default())
        };
        for record in records.iter() {
            let activity = committed_activity(record)
                .and_then(|activity| chunk.activity.checked_add(activity))
                .ok_or(WalObjectError::ActivityOverflow)?;
            for (content_ref, entry) in inline_content_refs(record) {
                chunk.insert_piece(namespace_id, content_ref, entry, record.committed_seq);
            }
            chunk.rows.apply_committed_wal_record_mut(record);
            chunk.activity = activity;
        }
        chunk.orders = RowOrders::new(&chunk.rows);
        chunk.inline_bytes = inline_piece_bytes(records);
        Ok(chunk)
    }

    fn content(&self, content_ref: &ContentRef) -> Option<&ProjectedContent> {
        self.content_positions
            .get(&content_ref.content_id)
            .map(|position| &self.contents[*position])
    }

    fn decoded_bytes(&self) -> usize {
        arc_bytes::<Self>()
            + self.rows.decoded_bytes()
            + self.orders.heap_bytes()
            + hash_map_table_bytes(&self.content_positions)
            + self.contents.capacity() * size_of::<ProjectedContent>()
            + self.inline_entry_heap_bytes
            + self.inline_bytes
    }

    fn insert_piece(
        &mut self,
        namespace_id: &NamespaceId,
        content_ref: &ContentRef,
        entry: &WalInlineContent,
        committed_seq: CommitSeq,
    ) {
        let position = match self.content_positions.entry(content_ref.content_id.clone()) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(vacant) => {
                self.inline_entry_heap_bytes += content_ref.content_id.heap_bytes()
                    + content_ref.heap_bytes()
                    + namespace_id.heap_bytes();
                vacant.insert(self.contents.len());
                self.contents.push(ProjectedContent::new(
                    content_ref,
                    committed_seq,
                    namespace_id,
                ));
                self.contents.len() - 1
            }
        };
        let content = &mut self.contents[position];
        let reference_bytes = content.content_ref.heap_bytes();
        let slots = content.pieces.capacity();
        let piece = ProjectedPiece {
            offset: entry.offset,
            bytes: Bytes::copy_from_slice(&entry.bytes),
        };
        content.insert_piece(content_ref, piece, committed_seq);
        self.inline_entry_heap_bytes = self.inline_entry_heap_bytes
            + content.content_ref.heap_bytes()
            + (content.pieces.capacity() - slots) * size_of::<ProjectedPiece>()
            - reference_bytes;
    }
}

/// Returns the bytes of every inline piece in `records`, the count of inline
/// content bytes that the inline tail limit and its fold trigger read.
pub(crate) fn inline_piece_bytes(records: &WalCommits) -> usize {
    records
        .iter()
        .flat_map(|record| &record.inline_content)
        .map(|piece| piece.bytes.len())
        .sum()
}

/// Pairs each inline entry of `record` with the largest same-commit
/// reference to its content ID.
///
/// A WAL includes pieces only for chains that its namespace created (rule 1
/// of the WAL records), so the content ID alone identifies the chain.
pub(crate) fn inline_content_refs(
    record: &WalCommitPayload,
) -> impl Iterator<Item = (&ContentRef, &WalInlineContent)> + '_ {
    let mut largest_refs: HashMap<&ContentId, &ContentRef> = HashMap::new();
    for delta in &record.deltas {
        let WalDelta::AppendFileRevision { content_ref, .. } = &delta.delta else {
            continue;
        };
        let largest = largest_refs
            .entry(&content_ref.content_id)
            .or_insert(content_ref);
        // Of several references with the largest size, the last one wins.
        if content_ref.size_bytes >= largest.size_bytes {
            *largest = content_ref;
        }
    }
    record.inline_content.iter().map(move |entry| {
        let content_ref = largest_refs
            .get(&entry.content_id)
            .copied()
            .expect("`validate_wal_inline_content` should reject inline content without a same-commit reference");
        (content_ref, entry)
    })
}

#[cfg(test)]
mod tests {
    use super::ProjectedWalTail;
    use crate::metadata::MetadataState;
    use loonfs_types::format::wal::{
        WalCommitDelta, WalCommitPayload, WalCommits, WalInlineContent, WalObjectBody,
    };
    use loonfs_types::{
        CommitId, CommitSeq, ContentId, ContentRef, InodeId, NamespaceId, RevisionNo,
    };

    fn namespace() -> NamespaceId {
        NamespaceId::parse("demo").expect("namespace")
    }

    /// Returns a data WAL object's body with one commit.
    fn commit(seq: u64, content_id: &ContentId, whole: &[u8], offset: usize) -> WalObjectBody {
        let commit = WalCommitPayload {
            committed_seq: CommitSeq(seq),
            commit_id: CommitId::parse(format!("c_{seq:032x}")).expect("commit id"),
            committed_by: loonfs_test_support::test_actor(),
            semantic_commit_fingerprint: loonfs_test_support::ids::commit_fingerprint("test"),
            committed_at_ms: 0,
            message: None,
            merge: None,
            deltas: vec![WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 0,
                delta: crate::test_support::file_revision_delta(
                    InodeId(2),
                    RevisionNo(seq),
                    ContentRef::blob_v1(
                        content_id.clone(),
                        whole,
                        loonfs_types::ChecksumAlgorithm::Crc64nvme,
                    ),
                    None,
                ),
            }],
            inline_content: vec![WalInlineContent {
                content_id: content_id.clone(),
                offset: offset as u64,
                bytes: whole[offset..].to_vec(),
            }],
        };
        WalObjectBody::Commits(WalCommits::new(vec![commit]).expect("commits"))
    }

    #[test]
    fn contents_keep_first_commit_order_and_count_piece_bytes() {
        let ids: Vec<_> = (0..64)
            .rev()
            .map(|number| ContentId::parse(format!("con_{number:026}")).expect("content id"))
            .collect();
        let mut tail = ProjectedWalTail::default();
        for (seq, content_id) in (1..).zip(&ids) {
            tail.push_object(&namespace(), &commit(seq, content_id, b"value", 0), 100)
                .expect("value");
        }
        tail.push_object(
            &namespace(),
            &commit(65, &ids[17], b"value appended", 5),
            100,
        )
        .expect("append");

        let contents = tail.contents();
        assert_eq!(
            contents
                .iter()
                .map(|content| &content.content_ref.content_id)
                .collect::<Vec<_>>(),
            ids.iter().collect::<Vec<_>>()
        );
        let appended = &contents[17];
        assert_eq!(appended.content_ref.size_bytes, 14);
        assert_eq!(
            appended
                .pieces
                .iter()
                .map(|piece| (piece.offset, piece.end()))
                .collect::<Vec<_>>(),
            [(0, 5), (5, 14)]
        );
        assert_eq!(tail.inline_bytes(), 64 * 5 + 9);
        assert_eq!(tail.wal_bytes(), 65 * 100);
    }

    #[test]
    fn appended_pieces_combine_across_chunks_and_an_earlier_view_skips_later_chunks() {
        let content_id = ContentId::parse(format!("con_{:026}", 1)).expect("content id");
        let mut tail = ProjectedWalTail::default();
        for (seq, whole, offset) in [
            (1, &b"value"[..], 0),
            (2, b"value appended", 5),
            (3, b"value appended twice", 14),
        ] {
            tail.push_object(&namespace(), &commit(seq, &content_id, whole, offset), 100)
                .expect("chunk");
        }
        let newest = ContentRef::blob_v1(
            content_id.clone(),
            b"value appended twice",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );

        let content = tail.content(&newest).expect("combined content");
        assert_eq!(content.content_ref, newest);
        assert_eq!(content.committed_seq, CommitSeq(3));
        assert_eq!(content.creator_namespace_id, namespace());
        assert_eq!(
            content
                .pieces
                .iter()
                .map(|piece| (piece.offset, piece.end()))
                .collect::<Vec<_>>(),
            [(0, 5), (5, 14), (14, 20)]
        );
        assert_eq!(tail.contents(), [content]);
        assert_eq!(
            tail.row_states(CommitSeq(1))
                .flat_map(MetadataState::commits)
                .map(|record| record.committed_seq)
                .collect::<Vec<_>>(),
            [CommitSeq(1)]
        );
    }

    #[test]
    fn inline_pieces_pair_with_the_largest_reference_to_their_content() {
        let content_id = ContentId::parse(format!("con_{:026}", 1)).expect("content id");
        let WalObjectBody::Commits(commits) = commit(1, &content_id, b"value", 0) else {
            panic!("expected commits");
        };
        let mut record = commits.oldest().clone();
        let reference = |bytes: &[u8]| {
            ContentRef::blob_v1(
                content_id.clone(),
                bytes,
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            )
        };
        let longest = reference(b"value appended");
        record.deltas = [b"value".as_slice(), b"value appended", b"value"]
            .into_iter()
            .zip(1..)
            .map(|(bytes, revision_no)| WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: revision_no - 1,
                delta: crate::test_support::file_revision_delta(
                    InodeId(2),
                    RevisionNo(u64::from(revision_no)),
                    reference(bytes),
                    None,
                ),
            })
            .collect();
        record.inline_content.push(WalInlineContent {
            content_id: content_id.clone(),
            offset: 5,
            bytes: b" appended".to_vec(),
        });

        assert_eq!(
            super::inline_content_refs(&record)
                .map(|(content_ref, piece)| (content_ref, piece.offset))
                .collect::<Vec<_>>(),
            [(&longest, 0), (&longest, 5)]
        );
    }
}
