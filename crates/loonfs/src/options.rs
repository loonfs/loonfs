//! Runtime options and request-to-options conversions.
//!
//! Options shared with the HTTP client are re-exported from
//! [`loonfs_types::options`]. Runtime-only options remain in this module.
//!
//! Results are the `loonfs-types` wire shapes themselves, the same way handles
//! already return `Commit` and `FoldWalResponse`.

use crate::{Error, Result, RetentionTarget};
use loonfs_core::limits::{FOLD_AT_WAL_OBJECTS, MAX_UNFOLDED_WAL_OBJECTS};
use loonfs_core::StreamRange;
use loonfs_types::{AdvanceRetentionRequest, MetadataMaintenanceRequest};
use std::num::NonZeroU64;

pub use loonfs_types::options::{
    AccessState, AppendFileByInodeOptions, AppendFileOptions, AttributeChanges, CommitOptions,
    Consistency, CopyOptions, CreateDirectoryOptions, CreateSnapshotOptions, DeleteByInodeOptions,
    DeleteOptions, DiffOptions, DirectMultipartUploadOptions, DownloadOptions,
    ForkNamespaceOptions, ListChangesOptions, ListOptions, MergeForkOptions, MoveOptions,
    PutFileOptions, ReadRange, RestoreDeletedDestination, RestoreDeletedOptions, StatOptions,
    UpdateAccessByInodeOptions, UpdateAccessOptions, UpdateAttributesByInodeOptions,
    UpdateAttributesOptions,
};

/// Overrides for the metadata-upkeep action.
///
/// The fold trigger in unfolded WAL bytes is
/// [`FOLD_AT_WAL_BYTES`](loonfs_core::limits::FOLD_AT_WAL_BYTES), the fold
/// trigger in inline content bytes is a quarter of the inline tail limit
/// (see [`fold_at_inline_bytes`](loonfs_core::limits::fold_at_inline_bytes)),
/// and the fold age is a setting of the runtime (see
/// [`RuntimeConfig::fold_age_ms`](crate::RuntimeConfig::fold_age_ms)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaintainMetadataOptions {
    /// Fold the visible WAL tail once it reaches this many WAL objects.
    pub max_wal_tail_objects: NonZeroU64,
}

impl Default for MaintainMetadataOptions {
    fn default() -> Self {
        Self {
            max_wal_tail_objects: FOLD_AT_WAL_OBJECTS,
        }
    }
}

impl MaintainMetadataOptions {
    /// Resolves a wire-level metadata maintenance request.
    pub fn from_request(request: MetadataMaintenanceRequest) -> Result<Self> {
        let Some(max_wal_tail_objects) = request.max_wal_tail_objects else {
            return Ok(Self::default());
        };
        let reject_writes_at_wal_objects = MAX_UNFOLDED_WAL_OBJECTS;
        if max_wal_tail_objects.get() > reject_writes_at_wal_objects {
            return Err(Error::InvalidRequest {
                message: format!(
                    "`max_wal_tail_objects` may not exceed the write-rejection threshold \
                 ({reject_writes_at_wal_objects})"
                ),
                param: "max_wal_tail_objects",
            });
        }
        Ok(Self {
            max_wal_tail_objects,
        })
    }
}

/// Options for advancing a namespace's retention floor.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AdvanceRetentionFloorOptions {
    /// Where the floor moves. The default is the folded manifest head.
    pub target: RetentionTarget,
}

impl AdvanceRetentionFloorOptions {
    /// Resolves a wire-level retention request, which sets at most one
    /// target, and targets the folded manifest head when it sets none.
    pub fn from_request(request: AdvanceRetentionRequest) -> Result<Self> {
        let target = match (request.to_seq, request.cutoff_at_ms, request.window) {
            (None, None, false) => RetentionTarget::Head,
            (Some(seq), None, false) => RetentionTarget::Seq(seq),
            (None, Some(cutoff_at_ms), false) => RetentionTarget::Cutoff { cutoff_at_ms },
            (None, None, true) => RetentionTarget::Window,
            (Some(_), Some(_), _) => {
                return Err(Error::InvalidRequest {
                    message: "`to_seq` cannot be combined with `cutoff_at_ms`".to_owned(),
                    param: "cutoff_at_ms",
                })
            }
            (Some(_), None, true) | (None, Some(_), true) => {
                return Err(Error::InvalidRequest {
                    message: "`window` cannot be combined with `to_seq` or `cutoff_at_ms`"
                        .to_owned(),
                    param: "window",
                })
            }
        };
        Ok(Self { target })
    }
}

/// Options for a streaming file read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadFileStreamOptions {
    /// Bytes one ranged read fetches, which is the most of the file the read
    /// keeps at once. Defaults to
    /// [`CONTENT_READ_CHUNK_BYTES`](loonfs_core::CONTENT_READ_CHUNK_BYTES);
    /// a caller with a tighter memory budget than that says so here, the way
    /// a caller of [`Namespace::read_content`](crate::Namespace::read_content)
    /// declares its own. Non-zero by type, so there is no chunk size that
    /// makes no progress.
    pub chunk_bytes: NonZeroU64,
    /// The bytes the read returns, by default the whole file from its first
    /// byte. See [`StreamRange`](loonfs_core::StreamRange) for how a resumed
    /// read and a ranged read are verified.
    pub range: StreamRange,
}

impl Default for ReadFileStreamOptions {
    fn default() -> Self {
        Self {
            chunk_bytes: loonfs_core::CONTENT_READ_CHUNK_BYTES,
            range: StreamRange::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use loonfs_types::CommitSeq;

    #[test]
    fn a_useless_fold_threshold_is_rejected() {
        let error = MaintainMetadataOptions::from_request(MetadataMaintenanceRequest {
            max_wal_tail_objects: NonZeroU64::new(MAX_UNFOLDED_WAL_OBJECTS + 1),
        })
        .expect_err("the threshold is out of range");
        assert_eq!(error.code(), crate::ErrorCode::InvalidRequest);
    }

    /// Checks that a retention request maps each of its three targets, and
    /// no target, to the runtime's target, and that a request with two
    /// targets returns `invalid_request` with the later field as its
    /// parameter.
    #[test]
    fn a_retention_request_sets_at_most_one_target() {
        let seq = Some(CommitSeq(4));
        let cutoff_at_ms = Some(1_752_624_000_000);
        for (to_seq, cutoff_at_ms, window, expected) in [
            (None, None, false, Ok(RetentionTarget::Head)),
            (seq, None, false, Ok(RetentionTarget::Seq(CommitSeq(4)))),
            (
                None,
                cutoff_at_ms,
                false,
                Ok(RetentionTarget::Cutoff {
                    cutoff_at_ms: 1_752_624_000_000,
                }),
            ),
            (None, None, true, Ok(RetentionTarget::Window)),
            (seq, cutoff_at_ms, false, Err("cutoff_at_ms")),
            (seq, cutoff_at_ms, true, Err("cutoff_at_ms")),
            (seq, None, true, Err("window")),
            (None, cutoff_at_ms, true, Err("window")),
        ] {
            let resolved = AdvanceRetentionFloorOptions::from_request(AdvanceRetentionRequest {
                to_seq,
                cutoff_at_ms,
                window,
            });
            match (resolved, expected) {
                (Ok(options), Ok(target)) => assert_eq!(options.target, target),
                (Err(Error::InvalidRequest { param, .. }), Err(expected)) => {
                    assert_eq!(param, expected);
                }
                (resolved, expected) => panic!("{resolved:?} for {expected:?}"),
            }
        }
    }
}
