//! The plan of one commit: its deltas and what its WAL record
//! needs for publication.

use super::CommitFingerprint;
use crate::storage::inline_content::InlineContent;

use loonfs_types::format::wal::{MergeRecord, WalCommitDelta, WalInlineContent};
use loonfs_types::{ActorId, CommitId, CommitSeq, ContentRef, NamespaceId, WriterEpoch};

/// The bytes that one append, copy, or restore adds to the commit, the
/// reference that its revision records, and the layout that the commit
/// records for that reference, which is `None` for a copy or a restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AppendedContent {
    pub(crate) content_ref: ContentRef,
    pub(crate) layout: Option<loonfs_types::ContentLayout>,
    pub(crate) pieces: Vec<WalInlineContent>,
}

/// One planned commit, ready for its WAL record.
///
/// The request's identity moves in here when planning succeeds, so there
/// is no second copy that would need an equality check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CommitPlan {
    pub(crate) namespace_id: NamespaceId,
    pub(crate) commit_id: CommitId,
    pub(crate) actor_id: ActorId,
    pub(crate) writer_epoch: WriterEpoch,
    pub(crate) message: Option<String>,
    pub(crate) merge: Option<MergeRecord>,
    pub(crate) semantic_identity: CommitFingerprint,
    pub(crate) apply_after_seq: CommitSeq,
    pub(crate) assigned_seq: CommitSeq,
    pub(crate) committed_at_ms: u64,
    pub(crate) deltas: Vec<WalCommitDelta>,
    pub(crate) appended: Vec<WalInlineContent>,
    pub(crate) inline_content: Vec<InlineContent>,
}
