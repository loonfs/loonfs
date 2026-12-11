//! [`CommitIntent`]: the one filesystem commit language, before planning.

use super::publish_path_planning::Target;
use loonfs_types::options::RestoreDeletedDestination;
use loonfs_types::{ActorId, CommitId, CommitPrecondition, Subject};

/// The operation language a commit is written in, owned by `loonfs-types` and
/// used here unchanged.
///
/// There is one spelling of a pre-planning operation across the workspace:
/// what a client sends is what the planner matches on, so no surface
/// translates between two versions of the same language. The durable
/// fingerprint preimage is a separate, frozen spelling, and
/// `operation_fingerprint_input` in `loonfs-types`, which
/// [`CommitFingerprintInput::fingerprint`](loonfs_types::CommitFingerprintInput::fingerprint)
/// calls, is the only function that renames this spelling into the preimage
/// spelling.
pub use loonfs_types::FilesystemOperation;

/// A request to commit one or more filesystem operations.
///
/// Operations run in order, and each operation sees the changes made by the
/// previous ones. Either all operations are committed or none are. Requests
/// with one operation use the same planning, fingerprint, and retry logic.
///
/// This is the wire [`CreateCommitRequest`](loonfs_types::CreateCommitRequest) minus the
/// content tokens: proofs are checked at the surface that accepts them, and
/// what reaches the planner is the commit itself.
///
/// Paths are parsed once at the surface that accepts the raw string
/// ([`parse_mutation_path`]); a request always contains validated, normalized
/// paths.
///
/// [`parse_mutation_path`]: crate::path::parse_mutation_path
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitIntent {
    /// Client idempotency key for the whole request.
    pub commit_id: CommitId,
    /// Actor responsible for the commit, as supplied by the application.
    pub actor_id: ActorId,
    /// The subject the request acts as, or `None` in the service context.
    pub subject: Option<Subject>,
    /// Caller annotation recorded on the commit. Part of the request's
    /// identity: reusing a commit id with a different message conflicts.
    pub message: Option<String>,
    /// Ordered operations. Must be non-empty.
    pub operations: Vec<FilesystemOperation>,
    /// Ordered admission conditions evaluated before any operations.
    pub preconditions: Vec<CommitPrecondition>,
}

impl CommitIntent {
    /// Sets the subject the request acts as.
    pub fn with_subject(mut self, subject: Subject) -> Self {
        self.subject = Some(subject);
        self
    }

    /// Sets the admission conditions in caller order.
    pub fn preconditions(mut self, preconditions: Vec<CommitPrecondition>) -> Self {
        self.preconditions = preconditions;
        self
    }

    /// A request that contains exactly one operation.
    pub fn single(
        commit_id: CommitId,
        actor: ActorId,
        message: Option<String>,
        operation: FilesystemOperation,
    ) -> Self {
        Self {
            commit_id,
            actor_id: actor,
            subject: None,
            message,
            operations: vec![operation],
            preconditions: Vec::new(),
        }
    }
}

/// A path or inode that a request refers to, and whether the request's load
/// also looks up the head of the chain that the target file's newest
/// revision refers to.
pub(super) struct NamedTarget<'a> {
    pub(super) target: Target<'a>,
    pub(super) chain_head: ChainHeadPreload,
}

/// Whether a request's load looks up the head of a target file's chain. An
/// append's plan reads the head of the chain that the append extends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ChainHeadPreload {
    Preload,
    Skip,
}

impl CommitIntent {
    /// Returns each path and inode that the request's preconditions and
    /// operations refer to, whose resolution the request's load reads before
    /// the request is queued (see [`super::load_commit_rows`]). For the target
    /// of an append, the load also looks up the head of the file's chain.
    ///
    /// The deleted inode of a restore isn't a target, because no resolution
    /// finds it, and neither is the parent and name that the deletion
    /// recorded.
    pub(super) fn named_targets(&self) -> Vec<NamedTarget<'_>> {
        let mut targets = Vec::new();
        let mut push = |target, chain_head| targets.push(NamedTarget { target, chain_head });
        for precondition in &self.preconditions {
            match precondition {
                CommitPrecondition::NamespaceHead { .. } => {}
                CommitPrecondition::PathBinding { path, .. }
                | CommitPrecondition::PathAbsence { path } => {
                    push(Target::path(path, None), ChainHeadPreload::Skip)
                }
                CommitPrecondition::FileRevision { inode_id, .. }
                | CommitPrecondition::InodeBinding { inode_id, .. }
                | CommitPrecondition::AttributesRevision { inode_id, .. }
                | CommitPrecondition::AccessRevision { inode_id, .. }
                | CommitPrecondition::NameAbsence {
                    parent_inode_id: inode_id,
                    ..
                } => push(Target::Inode(*inode_id), ChainHeadPreload::Skip),
            }
        }
        for operation in &self.operations {
            match operation {
                FilesystemOperation::AppendFile { path, .. } => {
                    push(Target::path(path, None), ChainHeadPreload::Preload);
                }
                FilesystemOperation::AppendFileByInode { inode_id, .. } => {
                    push(Target::Inode(*inode_id), ChainHeadPreload::Preload);
                }
                FilesystemOperation::CreateDirectory { path, .. }
                | FilesystemOperation::PutFile { path, .. }
                | FilesystemOperation::DeletePath { path, .. }
                | FilesystemOperation::RestoreRevision { path, .. }
                | FilesystemOperation::UpdateAttributes { path, .. }
                | FilesystemOperation::UpdateAccess { path, .. } => {
                    push(Target::path(path, None), ChainHeadPreload::Skip);
                }
                FilesystemOperation::CreateDirectoryByInode {
                    parent_inode_id: inode_id,
                    ..
                }
                | FilesystemOperation::CreateFileByInode {
                    parent_inode_id: inode_id,
                    ..
                }
                | FilesystemOperation::PutFileRevisionByInode { inode_id, .. }
                | FilesystemOperation::DeleteByInode { inode_id, .. }
                | FilesystemOperation::RestoreRevisionByInode { inode_id, .. }
                | FilesystemOperation::UpdateAttributesByInode { inode_id, .. }
                | FilesystemOperation::UpdateAccessByInode { inode_id, .. } => {
                    push(Target::Inode(*inode_id), ChainHeadPreload::Skip);
                }
                FilesystemOperation::MovePath {
                    source_path,
                    destination_path,
                    ..
                }
                | FilesystemOperation::CopyPath {
                    source_path,
                    destination_path,
                    ..
                } => {
                    push(Target::path(source_path, None), ChainHeadPreload::Skip);
                    push(Target::path(destination_path, None), ChainHeadPreload::Skip);
                }
                FilesystemOperation::MoveByInode {
                    inode_id,
                    destination_parent_inode_id,
                    ..
                }
                | FilesystemOperation::CopyByInode {
                    inode_id,
                    destination_parent_inode_id,
                    ..
                } => {
                    push(Target::Inode(*inode_id), ChainHeadPreload::Skip);
                    push(
                        Target::Inode(*destination_parent_inode_id),
                        ChainHeadPreload::Skip,
                    );
                }
                FilesystemOperation::RestoreDeleted { destination, .. } => match destination {
                    RestoreDeletedDestination::Recorded => {}
                    RestoreDeletedDestination::Path(path) => {
                        push(Target::path(path, None), ChainHeadPreload::Skip)
                    }
                    RestoreDeletedDestination::Name {
                        parent_inode_id, ..
                    } => push(Target::Inode(*parent_inode_id), ChainHeadPreload::Skip),
                },
            }
        }
        targets
    }
}
