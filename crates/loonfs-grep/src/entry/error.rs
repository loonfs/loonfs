//! Why grep's entry in a namespace manifest is invalid.

use loonfs_types::{ExtensionSegmentId, RunNo};
use thiserror::Error;

/// A rule that grep's entry breaks. Core has already validated the segments
/// that the entry lists, so these are the rules of grep's own members.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum GrepEntryError {
    #[error(
        "grep entry format version `{format_version}` is not supported; this build reads format \
         version `{}`",
        super::GREP_ENTRY_FORMAT_VERSION
    )]
    UnsupportedFormatVersion { format_version: u32 },
    #[error("grep entry members don't decode: {message}")]
    UndecodableState { message: String },
    #[error("disabled grep entry lists segments")]
    DisabledHasRuns,
    #[error("disabled grep entry has an in-progress reorganization")]
    DisabledHasReorganize,
    #[error("grep entry lists run number `{run_no}` twice")]
    DuplicateRunNo { run_no: RunNo },
    #[error("grep run `{run_no}` has level `{level}`, and the highest level is 1")]
    UnknownRunLevel { run_no: RunNo, level: u32 },
    #[error("grep reorganization has output level `{output_level}`, and a reorganization writes level 0 or 1")]
    UnknownReorganizeOutputLevel { output_level: u32 },
    #[error("grep reorganization into level `{output_level}` records pruning, which only a reorganization into level 1 does")]
    PruningBelowBaseLevel { output_level: u32 },
    #[error("grep reorganization into level 1 has a cursor and no pruning, which its first step records")]
    MissingPruning,
    #[error("grep reorganization records pruning with an empty cursor, and the first step that records pruning moves the cursor")]
    PruningBeforeFirstStep,
    #[error("grep reorganization repeats segment id `{segment_id}`")]
    DuplicateReorganizeSegmentId { segment_id: ExtensionSegmentId },
    #[error("grep reorganization input references missing segment `{segment_id}`")]
    MissingReorganizeInputSegment { segment_id: ExtensionSegmentId },
    #[error("grep reorganization output references missing segment `{segment_id}`")]
    MissingReorganizeOutputSegment { segment_id: ExtensionSegmentId },
    #[error(
        "grep segment `{segment_id}` uses unsupported format version `{format_version}`; this \
         build reads format version `{}`",
        loonfs_types::format::manifest::EXTENSION_SEGMENT_FORMAT_VERSION
    )]
    UnsupportedSegmentFormatVersion {
        segment_id: ExtensionSegmentId,
        format_version: u32,
    },
    #[error(
        "grep reorganization output `{segment_id}` isn't in a run with the reorganization's level \
         and run number"
    )]
    ReorganizeOutputDescriptorMismatch { segment_id: ExtensionSegmentId },
    #[error(
        "grep entry can't follow the entry that its change started from, because it moves the \
         index's build or its indexing position back"
    )]
    NotAFollowingEntry,
}
