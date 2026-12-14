//! The error response body for the v0 HTTP API.

use super::merges::{MergeBound, MergeConflict};
use crate::control::WriterBlock;
use crate::ErrorCode;
use crate::{
    AccessRevisionNo, AttributesRevisionNo, BindingVersion, CommitFingerprint, CommitId, CommitSeq,
    InodeId, NamespaceId, RevisionNo, WriterEpoch, WriterId,
};
use serde::{Deserialize, Serialize};

/// The JSON body that LoonFS APIs return with an HTTP error status.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ErrorResponse {
    /// The stable, machine-readable error code.
    pub code: String,
    /// The capability feature that isn't supported, when the code is `not_supported`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub feature: Option<String>,
    /// A human-readable description of the error.
    pub message: String,
    /// The invalid input, as a JSON Pointer, a parameter name, a CLI flag, or a CLI argument.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub param: Option<String>,
    /// The request ID. The server also sends this ID in the `x-request-id` response header.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub request_id: Option<String>,
    /// Optional machine-readable context for the error code.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub details: Option<Box<ErrorDetails>>,
}

impl ErrorResponse {
    /// Builds the body of an error with `code` and `message` and no other fields.
    pub fn new(code: ErrorCode, message: &str) -> Self {
        Self {
            code: code.as_str().to_owned(),
            feature: None,
            message: message.to_owned(),
            param: None,
            request_id: None,
            details: None,
        }
    }
}

/// The machine-readable identifiers and state that explain an error response.
///
/// Every field is optional.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ErrorDetails {
    /// Which of the causes that share the error's code and remedy occurred, for a code whose row
    /// in the details table lists causes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub cause: Option<ErrorCause>,
    /// The deleted namespace that caused the operation to fail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub namespace_id: Option<NamespaceId>,
    /// The idempotency key of the commit that the error is about.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub commit_id: Option<CommitId>,
    /// The commit that already used `commit_id`, which every `commit_id_reuse_conflict` error
    /// includes.
    #[serde(flatten, default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub committed: Option<CommittedReceipt>,
    /// The index of the failed operation in the request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub operation_index: Option<u32>,
    /// The zero-based position of the failed request precondition.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub precondition_index: Option<u32>,
    /// The epoch of the failed writer session at the time another writer displaced it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub fenced_writer_epoch: Option<WriterEpoch>,
    /// The namespace's current writer epoch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub active_writer_epoch: Option<WriterEpoch>,
    /// The writer of the current epoch, which every `writer_fenced` error includes.
    #[serde(flatten, default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub active_writer: Option<ActiveWriter>,
    /// The inode that the failed precondition or operation targeted.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::inode_id::public::option"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub inode_id: Option<InodeId>,
    /// The inode that the request expected the path to contain.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::inode_id::public::option"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_inode_id: Option<InodeId>,
    /// The inode that the path actually contained.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "crate::inode_id::public::option"
    )]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_inode_id: Option<InodeId>,
    /// The opaque binding token that the request supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_binding_version: Option<BindingVersion>,
    /// The current binding token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_binding_version: Option<BindingVersion>,
    /// The revision that the request expected to be current.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_revision_no: Option<RevisionNo>,
    /// The revision that is actually current. It's absent when the inode has no current revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_revision_no: Option<RevisionNo>,
    /// The attribute revision that the request expected to be current.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_attributes_revision_no: Option<AttributesRevisionNo>,
    /// The attribute revision that is actually current for the inode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_attributes_revision_no: Option<AttributesRevisionNo>,
    /// The access revision that the request expected to be current.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_access_revision_no: Option<AccessRevisionNo>,
    /// The access revision that is actually current for the inode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_access_revision_no: Option<AccessRevisionNo>,
    /// The `after_seq` value from the change feed request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub after_seq: Option<CommitSeq>,
    /// The `from_seq` value from the diff request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub from_seq: Option<CommitSeq>,
    /// The fork point of the fork whose commits a merge applies, which is the sequence of this
    /// namespace that the fork was made at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub fork_point_seq: Option<CommitSeq>,
    /// The namespace's retention floor. A change feed request can set `after_seq` to this sequence
    /// or any later one, and the feed returns the changes committed after it. A diff request can
    /// set `from_seq` to this sequence or any later one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retention_floor_seq: Option<CommitSeq>,
    /// The deletion sequence that the restore expected to be active.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_deletion_seq: Option<CommitSeq>,
    /// The deletion sequence that is actually active for the inode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_deletion_seq: Option<CommitSeq>,
    /// The fork of a refused merge: the fork whose range conflicts, or whose range starts below
    /// its own retention floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source_namespace_id: Option<NamespaceId>,
    /// The fork sequence that the merge had to start after: the end of the previous merge's range,
    /// or the fork point for the fork's first merge.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_after_seq: Option<CommitSeq>,
    /// The fork sequence that the merge started after.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_after_seq: Option<CommitSeq>,
    /// The fork sequence that a merge's range starts after, when that start is below the fork's
    /// own retention floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source_after_seq: Option<CommitSeq>,
    /// The fork's own retention floor, when a merge's range starts below it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub source_retention_floor_seq: Option<CommitSeq>,
    /// The number of inodes whose change a refused merge can't apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub conflict_count: Option<u64>,
    /// The first inode whose change a refused merge can't apply.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub conflict: Option<MergeConflict>,
    /// The bound that a merge's size exceeded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub merge_bound: Option<MergeBound>,
    /// The split hint of a merge that exceeded a bound: a fork sequence such that a merge of the
    /// fork's commits through it fits. It's absent when no shorter range fits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub split_at_seq: Option<CommitSeq>,
    /// The head sequence that the request required.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub expected_head_seq: Option<CommitSeq>,
    /// The namespace's actual head sequence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub actual_head_seq: Option<CommitSeq>,
    /// For `range_not_satisfiable`, the size in bytes of the file that the range was requested
    /// from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub size_bytes: Option<u64>,
}

/// The cause of an error, for a code that two causes share because the client's remedy is the same
/// for both. A client branches on the code, and it can report or count the cause.
///
/// A newer server can return a cause that isn't listed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum ErrorCause {
    /// For `snapshot_not_found`: the snapshot record exists, but the manifest that it keeps is gone.
    ManifestMissing,
    /// For `store_contention`: a metadata publication stopped at its time budget before it
    /// published.
    PublicationBudget,
    /// For `store_contention`: another publication changed the namespace first on every attempt
    /// that LoonFS made. For example, a newer manifest replaced the one that the request
    /// read, and garbage collection deleted the older manifest's segments. It also covers a
    /// read in the writer's runtime that settled on no head in any of its rounds, which needs
    /// no publication: for example, the session's check never confirmed its position.
    LostRace,
    /// For `outcome_unknown`: the server cancelled the request at its `request_deadline_ms`.
    Deadline,
    /// For `outcome_unknown`: the server didn't observe whether its write to object storage took
    /// effect.
    Unconfirmed,
    /// A cause from a newer server. It serializes as `unknown`.
    #[serde(other)]
    Unknown,
}

impl ErrorCause {
    /// Returns the cause's wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ManifestMissing => "manifest_missing",
            Self::PublicationBudget => "publication_budget",
            Self::LostRace => "lost_race",
            Self::Deadline => "deadline",
            Self::Unconfirmed => "unconfirmed",
            Self::Unknown => "unknown",
        }
    }
}

/// The sequence and fingerprint of the commit that already used a commit ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CommittedReceipt {
    /// The sequence that `commit_id` was already committed at. It's present in every
    /// `commit_id_reuse_conflict` error.
    #[cfg_attr(feature = "openapi", schema(required = false))]
    pub committed_seq: CommitSeq,
    /// The fingerprint of the mutation that was committed under `commit_id`. It's present in every
    /// `commit_id_reuse_conflict` error.
    #[cfg_attr(feature = "openapi", schema(value_type = String, required = false))]
    pub committed_fingerprint: CommitFingerprint,
}

/// The writer of the namespace's current epoch, as the current manifest records it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct ActiveWriter {
    /// The writer of the current epoch. It's present in every `writer_fenced` error.
    #[cfg_attr(feature = "openapi", schema(required = false))]
    pub active_writer_id: WriterId,
    /// The time the current writer acquired its epoch, in Unix milliseconds. It's present in every
    /// `writer_fenced` error.
    #[cfg_attr(feature = "openapi", schema(required = false))]
    pub active_acquired_at_ms: u64,
}

impl From<&WriterBlock> for ActiveWriter {
    fn from(writer: &WriterBlock) -> Self {
        Self {
            active_writer_id: writer.writer_id.clone(),
            active_acquired_at_ms: writer.acquired_at_ms,
        }
    }
}
