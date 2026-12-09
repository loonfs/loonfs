//! [`CommitSession`]: the state of one commit that its writes check and
//! change, over the loaded metadata and the rows that the commit's earlier
//! writes would persist.

use super::numbering::{CommitNumbering, OperationIndex};
use crate::commit::engine::CommitCandidate;
use crate::commit::AppendedContent;
use crate::metadata::{MetadataState, MetadataView};
use crate::storage::content_admission::PreparedContent;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::{WalCommitDelta, WalDelta, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES};
use loonfs_types::{ActorId, CommitId, CommitSeq, ContentLayout, ContentRef, NamespaceId};
use std::collections::HashMap;

/// One commit's state: the loaded [`MetadataView`], the rows the batch's
/// earlier commits and this commit's earlier writes would persist, the
/// commit's numbering and header, the deltas that its writes built, and the
/// content that its appends, copies, and restores add.
pub(crate) struct CommitSession<'a, S: ObjectStore + ?Sized> {
    base_view: MetadataView<'a, 'a, S>,
    batch_accepted: &'a MetadataState,
    pub(super) committed_seq: CommitSeq,
    overlay: MetadataState,
    pub(super) numbering: CommitNumbering,
    commit_id: &'a CommitId,
    pub(super) actor_id: &'a ActorId,
    pub(super) committed_at_ms: u64,
    namespace_id: &'a NamespaceId,
    proofs: HashMap<&'a ContentRef, &'a PreparedContent>,
    appended: Vec<AppendedContent>,
    appended_positions: HashMap<ContentRef, usize>,
    /// The inline bytes that the commit's WAL record includes so far: the
    /// request's inline values and the bytes in `appended`.
    inline_bytes: usize,
    deltas: Vec<WalCommitDelta>,
}

impl<'a, S: ObjectStore + ?Sized> CommitSession<'a, S> {
    pub(crate) fn new(
        base_view: MetadataView<'a, 'a, S>,
        batch_accepted: &'a MetadataState,
        namespace_id: &'a NamespaceId,
        candidate: &'a CommitCandidate,
        committed_seq: CommitSeq,
        committed_at_ms: u64,
    ) -> Self {
        let request = candidate.intent();
        Self {
            base_view,
            batch_accepted,
            committed_seq,
            overlay: MetadataState::default(),
            numbering: CommitNumbering::default(),
            commit_id: &request.commit_id,
            actor_id: &request.actor_id,
            committed_at_ms,
            namespace_id,
            proofs: candidate.proofs_by_reference(),
            appended: Vec::new(),
            appended_positions: HashMap::new(),
            inline_bytes: candidate
                .inline_content()
                .iter()
                .map(|value| value.bytes().len())
                .fold(0, usize::saturating_add),
            deltas: Vec::new(),
        }
    }

    /// The metadata the next read resolves against: the loaded publish view
    /// plus every row that this commit's earlier writes would persist. The
    /// planner reads through this view, so an operation resolves paths
    /// against the rows that earlier writes built.
    pub(crate) fn view(&self) -> MetadataView<'_, 'a, S> {
        self.base_view
            .with_overlay(Some(&self.overlay), self.batch_accepted, self.committed_seq)
    }

    /// The deltas that the commit's writes have built so far, in order.
    pub(crate) fn deltas(&self) -> &[WalCommitDelta] {
        &self.deltas
    }

    /// Records the bytes that an append, a copy, or a restore adds, so that
    /// the revision that refers to `value.content_ref` includes
    /// `value.layout`.
    pub(crate) fn record_appended(&mut self, value: AppendedContent) {
        self.inline_bytes = value
            .pieces
            .iter()
            .map(|piece| piece.bytes.len())
            .fold(self.inline_bytes, usize::saturating_add);
        self.appended_positions
            .entry(value.content_ref.clone())
            .or_insert(self.appended.len());
        self.appended.push(value);
    }

    /// Fails with `CommitTooLarge`, the error that the check after planning
    /// returns, when `added_bytes` more inline bytes would take the commit's
    /// WAL record past `MAX_WAL_OBJECT_INLINE_CONTENT_BYTES`. A copy or a
    /// restore checks this before it reads a source's bytes, so that a
    /// commit of many copies fails before it holds their bytes.
    pub(crate) fn ensure_inline_room(&self, added_bytes: u64) -> crate::error::Result<()> {
        let estimated_bytes = self
            .inline_bytes
            .saturating_add(loonfs_types::usize_from_u64(added_bytes));
        if estimated_bytes > MAX_WAL_OBJECT_INLINE_CONTENT_BYTES {
            return Err(crate::error::CoreError::CommitTooLarge {
                estimated_bytes,
                max_bytes: MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
            });
        }
        Ok(())
    }

    /// Moves the written deltas out of the session, for the commit's plan.
    pub(crate) fn take_deltas(&mut self) -> Vec<WalCommitDelta> {
        std::mem::take(&mut self.deltas)
    }

    /// Moves the recorded content out of the session, for the commit's plan.
    pub(crate) fn take_appended(&mut self) -> Vec<AppendedContent> {
        self.appended_positions.clear();
        std::mem::take(&mut self.appended)
    }

    /// Records `deltas`, each with its delta index, under `op_index`, the
    /// index that the write reserved.
    ///
    /// It sets the layout of each revision that the deltas write, applies the
    /// deltas to the overlay so that later reads see them, and records them
    /// with the index.
    pub(super) fn record_operation(
        &mut self,
        op_index: OperationIndex,
        deltas: Vec<(u32, WalDelta)>,
    ) {
        let semantic_operation_index = op_index.into_u32();
        for (delta_index, mut delta) in deltas {
            if let WalDelta::AppendFileRevision {
                content_ref,
                layout,
                ..
            } = &mut delta
            {
                *layout = self.revision_layout(content_ref);
            }
            let delta = WalCommitDelta {
                semantic_operation_index,
                delta_index,
                delta,
            };
            self.overlay.apply_committed_wal_delta_mut(
                self.committed_seq,
                self.commit_id,
                self.actor_id,
                self.committed_at_ms,
                &delta,
            );
            self.deltas.push(delta);
        }
    }

    /// Returns the layout that a revision of `content_ref` includes: the
    /// layout of the content that this commit appended under that reference,
    /// or else the layout that the reference's preparation proof records.
    fn revision_layout(&self, content_ref: &ContentRef) -> Option<ContentLayout> {
        if let Some(&position) = self.appended_positions.get(content_ref) {
            return self.appended[position].layout.clone();
        }
        self.proofs
            .get(content_ref)
            .and_then(|proof| proof.revision_layout(self.namespace_id))
    }
}
