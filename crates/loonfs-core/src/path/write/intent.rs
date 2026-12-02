//! [`CommitIntent`]: the one filesystem commit language, before planning.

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
