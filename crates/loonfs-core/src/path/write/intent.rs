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

impl CommitIntent {
    /// Returns each path and inode that the request's preconditions and
    /// operations refer to, whose resolution the request's load reads before
    /// the request is queued (see [`super::load_commit_rows`]).
    ///
    /// The deleted inode of a restore isn't a target, because no resolution
    /// finds it, and neither is the parent and name that the deletion
    /// recorded.
    pub(super) fn named_targets(&self) -> Vec<Target<'_>> {
        let mut targets = Vec::new();
        for precondition in &self.preconditions {
            match precondition {
                CommitPrecondition::NamespaceHead { .. } => {}
                CommitPrecondition::PathBinding { path, .. }
                | CommitPrecondition::PathAbsence { path } => {
                    targets.push(Target::path(path, None))
                }
                CommitPrecondition::FileRevision { inode_id, .. }
                | CommitPrecondition::InodeBinding { inode_id, .. }
                | CommitPrecondition::AttributesRevision { inode_id, .. }
                | CommitPrecondition::AccessRevision { inode_id, .. }
                | CommitPrecondition::NameAbsence {
                    parent_inode_id: inode_id,
                    ..
                } => targets.push(Target::Inode(*inode_id)),
            }
        }
        for operation in &self.operations {
            match operation {
                FilesystemOperation::CreateDirectory { path, .. }
                | FilesystemOperation::PutFile { path, .. }
                | FilesystemOperation::AppendFile { path, .. }
                | FilesystemOperation::DeletePath { path, .. }
                | FilesystemOperation::RestoreRevision { path, .. }
                | FilesystemOperation::UpdateAttributes { path, .. }
                | FilesystemOperation::UpdateAccess { path, .. } => {
                    targets.push(Target::path(path, None));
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
                | FilesystemOperation::AppendFileByInode { inode_id, .. }
                | FilesystemOperation::DeleteByInode { inode_id, .. }
                | FilesystemOperation::RestoreRevisionByInode { inode_id, .. }
                | FilesystemOperation::UpdateAttributesByInode { inode_id, .. }
                | FilesystemOperation::UpdateAccessByInode { inode_id, .. } => {
                    targets.push(Target::Inode(*inode_id));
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
                    targets.push(Target::path(source_path, None));
                    targets.push(Target::path(destination_path, None));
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
                    targets.push(Target::Inode(*inode_id));
                    targets.push(Target::Inode(*destination_parent_inode_id));
                }
                FilesystemOperation::RestoreDeleted { destination, .. } => match destination {
                    RestoreDeletedDestination::Recorded => {}
                    RestoreDeletedDestination::Path(path) => targets.push(Target::path(path, None)),
                    RestoreDeletedDestination::Name {
                        parent_inode_id, ..
                    } => targets.push(Target::Inode(*parent_inode_id)),
                },
            }
        }
        targets
    }
}
