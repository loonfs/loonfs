//! Maintenance job requests and responses for the v0 HTTP API.

use super::{GcRequest, GcResponse, PoolGcResponse};
use crate::control::ManifestRef;
use crate::manifest::{ExtensionSegmentRef, MetadataSegmentRef, RunTier};
use crate::metadata_rows::MetadataFamilyGroup;
use crate::{
    CommitSeq, ErrorCode, ExtensionChangeNo, ExtensionName, IndexSegmentId, ManifestNo,
    NamespaceId, RetentionWindow, RunNo,
};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

/// A request to advance the retention floor to the folded manifest head, or to the target that
/// the request sets: a sequence, a time, or the namespace's retention window.
///
/// Whatever the target, the floor doesn't pass a commit that's less than 24 hours old (the
/// garbage collection grace window).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct AdvanceRetentionRequest {
    /// Where the floor advances to. Without it, the floor advances to the folded manifest head.
    #[serde(default, skip_serializing_if = "RetentionTarget::is_head")]
    pub target: RetentionTarget,
}

/// Where a retention advance moves the floor.
///
/// The floor never moves down and never passes the folded manifest head. Whatever the target, the
/// advance also treats the time 24 hours (the garbage collection grace window) before its clock as
/// a cutoff, so the floor stops at or below the last commit made at or before that time, found by
/// the same walk as a `cutoff` target. A target at or below the current floor leaves the floor
/// where it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetentionTarget {
    // Empty braces make serde reject another target's field. A unit variant
    // would silently ignore the field.
    /// The folded manifest head.
    Head {},
    /// A sequence.
    Seq {
        /// The sequence to advance the floor to. If the folded manifest head is lower, the floor
        /// advances to the head instead.
        to_seq: CommitSeq,
    },
    /// The last commit made at or before a time.
    ///
    /// Commit times come from writers' clocks and need not increase with sequence, so the advance
    /// reads commits upward from the floor and stops at the first one made after the cutoff.
    Cutoff {
        /// A Unix time in milliseconds.
        cutoff_at_ms: u64,
    },
    /// The last commit made at or before the server's current time minus the namespace's
    /// retention window. When the namespace has no window, the floor stays where it is.
    ///
    /// The advance reads the namespace's window from the manifest that it plans from, so a host
    /// that advances floors on a schedule needs no extra request to read each namespace's window.
    Window {},
}

impl Default for RetentionTarget {
    fn default() -> Self {
        Self::Head {}
    }
}

impl RetentionTarget {
    /// Returns whether the target is the folded manifest head.
    pub fn is_head(&self) -> bool {
        matches!(self, Self::Head {})
    }
}

/// The result of advancing the retention floor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct AdvanceRetentionResponse {
    /// The namespace whose retention floor was advanced.
    pub namespace_id: NamespaceId,
    /// The retention floor that the advance reached, which is the minimum sequence for incremental
    /// replay. It's below the target when LoonFS reads a commit that's less than 24 hours old
    /// before it reaches the target.
    pub retention_floor_seq: CommitSeq,
    /// The earliest time, in Unix milliseconds on the server's clock, at which an advance under
    /// the namespace's retention window would move the floor above `retention_floor_seq`, by what
    /// the job read, whatever this job's own target was. It's the time at which the first commit above the floor becomes older than
    /// both the window and the 24-hour grace window, and a time at or before the response means
    /// that such an advance can move the floor now. It's absent when the namespace has no window,
    /// and when no such advance can move the floor before a commit that the job didn't read is
    /// folded, such as a later commit. The job to send at that time, or at once for a time that
    /// isn't in the future, is a `retention` job with a `window` target. A job with no target or with a
    /// fixed `to_seq` is wrong at that time, because a job with no target advances as far as the
    /// grace window allows, past commits that the window keeps, and a fixed `to_seq` can report a
    /// time that isn't in the future on every call. When a job with a `window` target moves nothing and the time still isn't
    /// in the future, the commit above the floor is in the WAL tail, and a `metadata` job folds it
    /// first.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub next_due_at_ms: Option<u64>,
}

/// A request to set the namespace's retention window, or to clear it when the request doesn't
/// include `retention_window_ms`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct SetRetentionWindowRequest {
    /// The namespace's new retention window, in milliseconds, which must be at least the grace
    /// window (86400000, which is 24 hours). Without it, the job clears the namespace's window,
    /// and no advance under the namespace's window, such as the reference server's maintenance
    /// round sends, moves the namespace's floor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = Option<u64>, nullable = false, minimum = 86400000)
    )]
    pub retention_window_ms: Option<RetentionWindow>,
}

// The schema declares the smallest retention window as a literal, because the
// `ToSchema` derive takes only a literal bound.
const _: () = assert!(crate::limits::GC_GRACE_WINDOW_MS == 86_400_000);

/// The namespace's retention window after a `retention_window` job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct SetRetentionWindowResponse {
    /// The namespace whose retention window the job set or cleared.
    pub namespace_id: NamespaceId,
    /// The namespace's retention window, in milliseconds. It's absent when the namespace has no
    /// window.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub retention_window_ms: Option<u64>,
}

/// One maintenance job for one namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunMaintenanceJobRequest {
    /// A job that folds the WAL tail and compacts metadata until nothing is due, or until the job
    /// reaches its work limit.
    Metadata(MetadataMaintenanceRequest),
    /// A garbage collection job for aged, unreferenced objects, which also collects the grep
    /// index's objects when the deployment maintains a grep index.
    Gc(GcRequest),
    /// A job that advances the retention floor toward the folded manifest head, or toward the
    /// target that the request sets.
    ///
    /// The floor doesn't pass a commit that's less than 24 hours old.
    Retention(AdvanceRetentionRequest),
    /// A job that sets or clears the namespace's retention window.
    RetentionWindow(SetRetentionWindowRequest),
    /// A job that installs a build result that another process built.
    Install(InstallRequest),
}

/// A request to install one build result, the work of a compaction unit or of an extension's
/// steps that a builder did outside the namespace's writer (see [Building outside the
/// writer](https://github.com/loonfs/loonfs/blob/main/docs/design/one-writer-per-namespace.md#building-outside-the-writer)).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct InstallRequest {
    /// The build result to install.
    pub build: InstallBuild,
}

/// A build result, as `Namespace::build_compaction_unit` and `GrepWorker::build` in the embedded
/// runtime return it.
///
/// The result records the manifest that the build planned from, its inputs and its outputs. A
/// compaction unit's result also records the tier that the build planned its output for. A
/// result records no time, floor or run number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum InstallBuild {
    /// A metadata compaction unit's result.
    MetadataCompaction {
        /// The reference of the manifest that the build planned from, whose `head_seq` a base
        /// output is placed at.
        planned_from: ManifestRef,
        /// The family group that the unit compacted.
        group: MetadataFamilyGroup,
        /// The tier that the build planned its output for. It's `base` when the build's window
        /// included the group's oldest run in the manifest that the build planned from, so the
        /// build dropped the rows that a base may drop, and `delta` otherwise.
        planned_tier: RunTier,
        /// The input runs, in compaction order.
        input_runs: Vec<RunNo>,
        /// The descriptors of the group's segments in the input runs, as the manifest that the
        /// build planned from lists them, which the manifest that the install publishes over
        /// must still list.
        input_segments: Vec<MetadataSegmentRef>,
        /// The descriptors of the output segments, which the build wrote with fresh IDs. Each
        /// records the namespace as its owner.
        output_segments: Vec<MetadataSegmentRef>,
    },
    /// An extension's result, such as grep's, which lists its changes to the extension's entry
    /// against the change number of the entry that the build started from.
    Extension {
        /// The reference of the manifest that the build planned from.
        planned_from: ManifestRef,
        /// The extension's name, such as `grep`.
        name: ExtensionName,
        /// The change number of the extension's entry in the manifest that the build planned
        /// from, which the entry of the manifest that the install publishes over must still
        /// have. It's absent when that manifest has no entry for the extension, and then that
        /// manifest must have none either.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        #[cfg_attr(feature = "openapi", schema(nullable = false))]
        started_from_change_no: Option<ExtensionChangeNo>,
        /// The version of the extension's format of the entry after the change.
        version: u32,
        /// The entry's members after the change other than `version`, `change_no` and `runs`,
        /// which only the extension interprets.
        #[cfg_attr(feature = "openapi", schema(value_type = Object))]
        state: serde_json::Map<String, serde_json::Value>,
        /// The entry's runs after the change, in the extension's list order. A run of the
        /// starting entry that this list doesn't include is removed.
        runs: Vec<ExtensionRunChange>,
    },
}

/// One run of an extension's entry after a change, which the change either keeps as the
/// starting entry lists it or lists segment by segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionRunChange {
    /// A run that the change leaves exactly as the starting entry lists it, by its number.
    Kept {
        /// The run's number in the starting entry.
        run_no: RunNo,
    },
    /// A run that the change adds, or whose level or segments it changes.
    Listed {
        /// The run's number, which identifies the run among the entry's runs.
        run_no: RunNo,
        /// The run's level, which only the extension interprets.
        level: u32,
        /// The run's segments after the change, in the extension's list order. A kept segment
        /// takes about 60 bytes, so a change to one run of about 34,000 segments is over the job
        /// route's 2 MiB body limit even when it adds one segment.
        segments: Vec<ExtensionSegmentChange>,
    },
}

impl ExtensionRunChange {
    /// Returns the number of the run.
    pub fn run_no(&self) -> RunNo {
        match self {
            Self::Kept { run_no } | Self::Listed { run_no, .. } => *run_no,
        }
    }
}

/// One segment of a run that an extension's change lists, which the change either keeps from
/// the starting entry's run of the same number or adds.
///
/// The added segments are the result's outputs, so an install checks each of them with a HEAD
/// and no other segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionSegmentChange {
    /// A segment that the starting entry's run of the same number lists, by its ID.
    Kept {
        /// The segment's ID in the starting entry's run.
        segment_id: IndexSegmentId,
    },
    /// A segment that the change adds to the run, which the build wrote with a fresh ID and
    /// whose descriptor records the namespace as its owner.
    Added(ExtensionSegmentRef),
}

/// The result of one `install` maintenance job.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct InstallResponse {
    /// The namespace that the job installed the result in.
    pub namespace_id: NamespaceId,
    /// Whether the job published the result's manifest or refused the result.
    pub outcome: InstallJobOutcome,
}

/// Whether an `install` job published the build result's manifest or refused the result.
///
/// A newer server can return an outcome that isn't listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstallJobOutcome {
    /// The job published the manifest that lists the result's outputs in place of its inputs.
    Installed {
        /// The number of the manifest that the job published.
        manifest_no: ManifestNo,
        /// Whether a metadata compaction unit is due on that manifest, as the due report's
        /// `compaction_due` reports it. A builder of compaction units builds again while it's
        /// `true`.
        compaction_due: bool,
    },
    /// The job published nothing. Nothing references the result's outputs, so a collection
    /// deletes them by age, and the reason shows whether the builder plans again or builds
    /// again.
    Refused {
        /// Why the job refused the result.
        reason: InstallRefusal,
    },
    /// An outcome from a newer server.
    #[serde(other)]
    Unknown,
}

/// Why an install of a build result published nothing.
///
/// A refusal isn't a failure of the writer, and a newer server can return a reason that isn't
/// listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum InstallRefusal {
    /// The manifest that the install publishes over doesn't have the result's inputs, whatever
    /// replaced them, such as an earlier install of the same result. The inputs are a compaction
    /// unit's input runs with the segments that the build read, or an extension's entry at the
    /// change number that the build started from, with the runs that the result keeps.
    InputsGone,
    /// The build planned from a manifest whose head is above the head of the manifest that the
    /// install publishes over. The writer's newest manifest is behind such a manifest only after
    /// another writer's claim, so a writer that was fenced returns `writer_fenced` instead.
    PlannedAheadOfBasis {
        /// The head of the manifest that the build planned from.
        planned_head_seq: CommitSeq,
        /// The head of the manifest that the install publishes over.
        basis_head_seq: CommitSeq,
    },
    /// The build planned its output as the group's base, and the manifest that the install
    /// publishes over has an older run of the group below the result's inputs. A base's build
    /// drops rows that an older run's rows would need, so the install doesn't place such an
    /// output as a delta.
    OlderRunBelowBase,
    /// An output's descriptor records another namespace as the segment's owner.
    OutputOfAnotherNamespace {
        /// The output's object key.
        object_key: String,
    },
    /// An output's HEAD found no segment.
    OutputMissing {
        /// The output's object key.
        object_key: String,
    },
    /// An output's stored checksum differs from the checksum that its descriptor records.
    OutputChecksumMismatch {
        /// The output's object key.
        object_key: String,
    },
    /// An output's HEAD returned no modification time, so nothing shows that a collection can't
    /// have deleted the output.
    OutputWithoutTimestamp {
        /// The output's object key.
        object_key: String,
    },
    /// The oldest output is more than 11 hours and 55 minutes old by the writer's clock
    /// immediately before the put.
    OutputTooOld {
        /// The oldest output's provider timestamp, in Unix milliseconds.
        oldest_written_at_ms: u64,
        /// The writer's clock immediately before the put, in Unix milliseconds.
        now_ms: u64,
    },
    /// The replacement manifest fails the validation that a reader applies when it decodes a
    /// manifest.
    InvalidCandidate {
        /// The reader's error.
        message: String,
    },
    /// A reason from a newer server.
    #[serde(other)]
    Unknown,
}

impl InstallRefusal {
    /// Returns `Ok` when the install found the build's inputs gone, and
    /// otherwise the refusal as an [`InstallRefusedError`].
    ///
    /// A build planned again from the current manifest starts from what
    /// replaced the gone inputs, so its install can succeed, and the caller
    /// goes on: an index step plans its next step, and a route returns
    /// `store_contention` for the client to send again. Any other refusal,
    /// such as an output that the store returns without a modification time,
    /// would refuse a build planned again in the same way, and each attempt
    /// writes segments that no manifest lists, so the caller returns the
    /// error with the refusal.
    pub fn ensure_retryable(self) -> Result<(), InstallRefusedError> {
        match self {
            Self::InputsGone => Ok(()),
            refusal => Err(InstallRefusedError { refusal }),
        }
    }
}

/// The error of an install that a refusal other than
/// [`InstallRefusal::InputsGone`] refused, which a build planned again would
/// meet too (see [`InstallRefusal::ensure_retryable`]).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("install refused: {refusal:?}")]
pub struct InstallRefusedError {
    /// Why the install published nothing.
    pub refusal: InstallRefusal,
}

impl InstallRefusedError {
    /// Returns `server_error`, because a client can't change the outcome by
    /// sending the request again.
    pub fn code(&self) -> ErrorCode {
        ErrorCode::ServerError
    }
}

/// One maintenance job for one pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum RunPoolMaintenanceJobRequest {
    /// A garbage collection job for the pool's aged, unreferenced content objects and upload
    /// records.
    Gc(GcRequest),
}

/// The result of one maintenance job on a pool.
///
/// The `kind` matches the request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunPoolMaintenanceJobResponse {
    /// The counts and deadlines from one garbage collection call on the pool.
    Gc(PoolGcResponse),
    /// A job kind from a newer server. This variant doesn't include the job's own fields.
    #[serde(other)]
    Unknown,
}

/// The result of closing the server's writer session of a namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct CloseWriterSessionResponse {
    /// The namespace whose writer session the request closed.
    pub namespace_id: NamespaceId,
    /// Whether the server had an open writer session for the namespace and closed it.
    #[serde(flatten)]
    pub outcome: CloseWriterSessionOutcome,
}

/// Whether the server had an open writer session for the namespace and closed it.
///
/// A newer server can return an outcome that isn't listed here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum CloseWriterSessionOutcome {
    /// The server had an open writer session for the namespace and closed it.
    Closed {
        /// The number of commits that the session had admitted and that the close waited for.
        drained_commits: u64,
        /// Whether the close left the namespace's WAL tail folded, so the next writer replays
        /// no commit of this server. `false` when the close's fold failed, and when the
        /// session had no position or lost its writer epoch, so the close didn't fold. A
        /// session has no position when it hasn't published since it opened, or when it dropped
        /// its position after a put whose outcome is unknown or a failed load. The move is safe
        /// either way, because the next writer's claim fences this server, and that writer
        /// replays the tail that the close left.
        tail_folded: bool,
    },
    /// The server had no open writer session for the namespace, or another writer fenced the
    /// session before the close or during it. A close that finds no session changes
    /// nothing, and a close that finds a fenced session drops it, so the server's next write
    /// opens a new session, which claims the namespace.
    NotOpen,
    /// An outcome from a newer server.
    #[serde(other)]
    Unknown,
}

/// Overrides for the `metadata` maintenance job.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(deny_unknown_fields)]
pub struct MetadataMaintenanceRequest {
    /// The WAL tail length, in WAL objects, that triggers a fold. Omit it to use the server
    /// default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(
        feature = "openapi",
        schema(value_type = Option<u64>, nullable = false, minimum = 1)
    )]
    pub max_wal_tail_objects: Option<NonZeroU64>,
}

/// The result of one maintenance job.
///
/// The `kind` matches the request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunMaintenanceJobResponse {
    /// Whether metadata maintenance is caught up, and the compaction units that the job published.
    Metadata(MetadataMaintenanceResponse),
    /// The counts and deadlines from one garbage collection call.
    Gc(GcResponse),
    /// The result of advancing the retention floor.
    Retention(AdvanceRetentionResponse),
    /// The namespace's retention window after the job.
    RetentionWindow(SetRetentionWindowResponse),
    /// Whether the job installed the build result or refused it.
    Install(InstallResponse),
    /// A job kind from a newer server. This variant doesn't include the job's own fields.
    #[serde(other)]
    Unknown,
}

/// The result of one `metadata` maintenance job.
///
/// The job folds the WAL tail and compacts metadata until nothing is due, or until it reaches a
/// work limit such as 16 compaction units. On a server whose `writer_builds` setting is off, the
/// job folds the tail when a fold is due and runs no compaction unit, so its outcome reports only
/// the fold. `Namespace::maintain_metadata_while_due` in the embedded runtime returns this result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct MetadataMaintenanceResponse {
    /// The namespace that this job maintained.
    pub namespace_id: NamespaceId,
    /// Whether work is still due when the job returns.
    pub outcome: MetadataMaintenanceOutcome,
    /// The compaction units that this job published. A unit compacts one family group's window.
    pub compaction_units: u64,
    /// The work that this job skipped at a limit, by reason. Empty when the job skipped nothing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub skipped: Vec<MetadataSkippedWork>,
    /// The time at which the WAL tail's oldest commit reaches the fold age, in Unix milliseconds
    /// on the server's clock (the commit's `committed_at_ms` plus the fold age), when the outcome
    /// is `due` only because the tail waits for that age. It's absent when the outcome is
    /// `caught_up`, because nothing becomes due without a new commit, and when other work is due
    /// now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub next_due_at_ms: Option<u64>,
}

/// A part of a metadata maintenance job that the job skipped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MetadataSkippedWork {
    /// A compaction unit skipped the removal of the rows that an expired deletion hides, because
    /// the walk that finds the kept inodes reached its limit of 4,096 open directories.
    ExpiredRowRemovalWalkLimit,
    /// A reason from a newer server.
    #[serde(other)]
    Unknown,
}

/// What maintenance the writer of one namespace has due, read from the namespace's current
/// manifest and WAL tail, with the time at which each item that isn't due yet becomes due.
///
/// `Maintenance::due_maintenance` in the embedded runtime returns this value, and the due report
/// of the maintenance API includes its fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DueMaintenance {
    /// When a fold of the WAL tail is due.
    pub fold: FoldDue,
    /// Whether a metadata compaction unit is due on the current manifest. A unit becomes due only
    /// when a publication changes the manifest's runs, such as a fold's, so this item has no time.
    pub compaction_due: bool,
    /// When an advance of the retention floor under the namespace's retention window moves the
    /// floor.
    pub retention_advance: RetentionAdvanceDue,
}

impl DueMaintenance {
    /// Returns whether any maintenance is due now.
    pub fn any(&self) -> bool {
        self.fold == FoldDue::Now
            || self.compaction_due
            || self.retention_advance == RetentionAdvanceDue::Now
    }
}

/// When a fold of a namespace's WAL tail is due.
///
/// A newer server can return a state that isn't listed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "due", rename_all = "snake_case")]
pub enum FoldDue {
    /// The tail has reached a fold threshold, or its oldest commit has reached the fold age.
    Now,
    /// The tail's oldest commit reaches the fold age at `due_at_ms`.
    At {
        /// A Unix time in milliseconds on the server's clock, which is the oldest commit's
        /// `committed_at_ms` plus the fold age.
        due_at_ms: u64,
    },
    /// The tail has no commit (it's empty, or it has fences alone), so no fold becomes due by age.
    /// A fold becomes due once the tail grows to a fold threshold, through a commit or a claim's
    /// fence.
    OnWalGrowth,
    /// A state from a newer server.
    #[serde(other)]
    Unknown,
}

/// When an advance of a namespace's retention floor under its retention window moves the floor.
///
/// A newer server can return a state that isn't listed here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(tag = "due", rename_all = "snake_case")]
pub enum RetentionAdvanceDue {
    /// An advance under the window moves the floor now.
    Now,
    /// An advance under the window doesn't move the floor before `due_at_ms`, the time at which
    /// the first commit above the floor that the read found becomes older than both the window and
    /// the 24-hour grace window, as a `retention` job's `next_due_at_ms` reports it. When that
    /// commit is in the WAL tail, the time comes from the tail's earliest-dated commit.
    At {
        /// A Unix time in milliseconds on the server's clock. A time that isn't in the future
        /// means that a commit in the WAL tail is old enough, so an advance can move the floor
        /// once a fold publishes the tail.
        due_at_ms: u64,
    },
    /// The namespace has no commit above its floor, so no advance becomes due before the
    /// namespace's next commit.
    OnCommit,
    /// The namespace has no retention window, so no advance under a window moves its floor until
    /// a `retention_window` job sets one.
    NoWindow,
    /// A state from a newer server.
    #[serde(other)]
    Unknown,
}

/// The maintenance that the writer of a namespace has due, from the due report of the maintenance
/// API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
pub struct DueMaintenanceResponse {
    /// The namespace that the report describes.
    pub namespace_id: NamespaceId,
    /// The fold, compaction and retention work that the namespace has due.
    #[serde(flatten)]
    pub maintenance: DueMaintenance,
    /// Whether the namespace's grep index has work to build: a backfill, a reorganization, or a
    /// build of commits that the index doesn't cover yet. It's present on a server whose
    /// configuration includes the grep index, whether or not its writer builds, and absent on
    /// any other server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[cfg_attr(feature = "openapi", schema(nullable = false))]
    pub grep_index_due: Option<bool>,
}

/// Whether metadata maintenance left work due for a namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "openapi", derive(utoipa::ToSchema))]
#[serde(rename_all = "snake_case")]
pub enum MetadataMaintenanceOutcome {
    /// Nothing is due now, and nothing can become due without a new commit. On a server whose
    /// `writer_builds` setting is off, a compaction unit can still be due.
    CaughtUp,
    /// Work is still due, or the job couldn't tell. Another job continues the work.
    Due,
    /// An outcome from a newer server.
    #[serde(other)]
    Unknown,
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Checks that a `metadata` job reports its outcome, compaction units, skipped work, and next
    /// due time as flat fields next to the job kind, and leaves out `skipped` and
    /// `next_due_at_ms` when the job has neither.
    #[test]
    fn a_metadata_job_reports_its_outcome_and_compaction_units() {
        let response = MetadataMaintenanceResponse {
            namespace_id: NamespaceId::parse("demo").expect("namespace id"),
            outcome: MetadataMaintenanceOutcome::Due,
            compaction_units: 16,
            skipped: Vec::new(),
            next_due_at_ms: None,
        };
        assert_eq!(
            serde_json::to_value(RunMaintenanceJobResponse::Metadata(response.clone()))
                .expect("serialize metadata maintenance response"),
            serde_json::json!({
                "kind": "metadata",
                "namespace_id": "demo",
                "outcome": "due",
                "compaction_units": 16
            })
        );
        let skipped = MetadataMaintenanceResponse {
            skipped: vec![MetadataSkippedWork::ExpiredRowRemovalWalkLimit],
            next_due_at_ms: Some(1_752_624_900_000),
            ..response
        };
        let json = serde_json::to_value(RunMaintenanceJobResponse::Metadata(skipped.clone()))
            .expect("serialize a job that skipped work");
        assert_eq!(
            json["skipped"],
            serde_json::json!(["expired_row_removal_walk_limit"])
        );
        assert_eq!(
            json["next_due_at_ms"],
            serde_json::json!(1_752_624_900_000u64)
        );
        assert_eq!(
            serde_json::from_value::<RunMaintenanceJobResponse>(json)
                .expect("decode a job that skipped work"),
            RunMaintenanceJobResponse::Metadata(skipped)
        );
        assert_eq!(
            serde_json::to_value(MetadataMaintenanceOutcome::CaughtUp)
                .expect("serialize metadata maintenance outcome"),
            serde_json::json!("caught_up")
        );
    }

    /// Checks that a `retention` job reports the time of the next advance under the window next to
    /// the floor, and leaves it out when it has none.
    #[test]
    fn a_retention_job_reports_its_next_due_time_only_when_it_has_one() {
        for (next_due_at_ms, json) in [
            (
                None,
                serde_json::json!({
                    "kind": "retention",
                    "namespace_id": "demo",
                    "retention_floor_seq": 7
                }),
            ),
            (
                Some(1_752_624_000_000),
                serde_json::json!({
                    "kind": "retention",
                    "namespace_id": "demo",
                    "retention_floor_seq": 7,
                    "next_due_at_ms": 1_752_624_000_000u64
                }),
            ),
        ] {
            let response = RunMaintenanceJobResponse::Retention(AdvanceRetentionResponse {
                namespace_id: NamespaceId::parse("demo").expect("namespace id"),
                retention_floor_seq: CommitSeq(7),
                next_due_at_ms,
            });
            assert_eq!(
                serde_json::to_value(&response).expect("serialize a retention response"),
                json
            );
            assert_eq!(
                serde_json::from_value::<RunMaintenanceJobResponse>(json)
                    .expect("decode a retention response"),
                response
            );
        }
    }

    /// Checks that the due report lists each item flat beside the namespace, tags each timed item
    /// with `due`, leaves out `grep_index_due` on a server that doesn't build the grep index, and
    /// decodes a state from a newer server as `Unknown`.
    #[test]
    fn a_due_report_tags_each_item_and_leaves_out_index_work_it_has_none_of() {
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        for (maintenance, grep_index_due, json) in [
            (
                DueMaintenance {
                    fold: FoldDue::At {
                        due_at_ms: 1_752_624_900_000,
                    },
                    compaction_due: false,
                    retention_advance: RetentionAdvanceDue::NoWindow,
                },
                None,
                serde_json::json!({
                    "namespace_id": "demo",
                    "fold": {"due": "at", "due_at_ms": 1_752_624_900_000u64},
                    "compaction_due": false,
                    "retention_advance": {"due": "no_window"}
                }),
            ),
            (
                DueMaintenance {
                    fold: FoldDue::OnWalGrowth,
                    compaction_due: true,
                    retention_advance: RetentionAdvanceDue::Now,
                },
                Some(true),
                serde_json::json!({
                    "namespace_id": "demo",
                    "fold": {"due": "on_wal_growth"},
                    "compaction_due": true,
                    "retention_advance": {"due": "now"},
                    "grep_index_due": true
                }),
            ),
        ] {
            let response = DueMaintenanceResponse {
                namespace_id: namespace_id.clone(),
                maintenance,
                grep_index_due,
            };
            assert_eq!(
                serde_json::to_value(&response).expect("serialize a due report"),
                json
            );
            assert_eq!(
                serde_json::from_value::<DueMaintenanceResponse>(json)
                    .expect("decode a due report"),
                response
            );
        }
        let newer: DueMaintenanceResponse = serde_json::from_value(serde_json::json!({
            "namespace_id": "demo",
            "fold": {"due": "after_install"},
            "compaction_due": false,
            "retention_advance": {"due": "paused", "until_ms": 1},
            "install": true
        }))
        .expect("a newer server's due report decodes");
        assert_eq!(newer.maintenance.fold, FoldDue::Unknown);
        assert_eq!(
            newer.maintenance.retention_advance,
            RetentionAdvanceDue::Unknown
        );
    }

    /// Checks that a client decodes a metadata maintenance outcome and a skipped reason from a
    /// newer server as `Unknown`.
    #[test]
    fn a_metadata_outcome_from_a_newer_server_decodes_as_unknown() {
        let response: RunMaintenanceJobResponse = serde_json::from_value(serde_json::json!({
            "kind": "metadata",
            "namespace_id": "demo",
            "outcome": "throttled",
            "compaction_units": 2,
            "skipped": ["expired_row_removal_walk_limit", "a_newer_limit"]
        }))
        .expect("a newer outcome decodes");
        let RunMaintenanceJobResponse::Metadata(metadata) = response else {
            panic!("a metadata response decodes as metadata");
        };
        assert_eq!(metadata.outcome, MetadataMaintenanceOutcome::Unknown);
        assert_eq!(metadata.compaction_units, 2);
        assert_eq!(
            metadata.skipped,
            [
                MetadataSkippedWork::ExpiredRowRemovalWalkLimit,
                MetadataSkippedWork::Unknown
            ]
        );
    }

    #[test]
    fn run_maintenance_job_requests_are_strict_and_round_trip() {
        let cases = [
            (
                serde_json::json!({"kind": "metadata"}),
                Some(RunMaintenanceJobRequest::Metadata(
                    MetadataMaintenanceRequest::default(),
                )),
            ),
            (
                serde_json::json!({"kind": "metadata", "max_wal_tail_objects": 4}),
                Some(RunMaintenanceJobRequest::Metadata(
                    MetadataMaintenanceRequest {
                        max_wal_tail_objects: NonZeroU64::new(4),
                    },
                )),
            ),
            (serde_json::json!({"kind": "metadata_compaction"}), None),
            (
                serde_json::json!({"kind": "gc"}),
                Some(RunMaintenanceJobRequest::Gc(GcRequest::default())),
            ),
            (
                serde_json::json!({"kind": "retention"}),
                Some(RunMaintenanceJobRequest::Retention(
                    AdvanceRetentionRequest::default(),
                )),
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "seq", "to_seq": 12}}),
                Some(RunMaintenanceJobRequest::Retention(
                    AdvanceRetentionRequest {
                        target: RetentionTarget::Seq {
                            to_seq: CommitSeq(12),
                        },
                    },
                )),
            ),
            (
                serde_json::json!({
                    "kind": "retention",
                    "target": {"kind": "cutoff", "cutoff_at_ms": 1_752_624_000_000u64}
                }),
                Some(RunMaintenanceJobRequest::Retention(
                    AdvanceRetentionRequest {
                        target: RetentionTarget::Cutoff {
                            cutoff_at_ms: 1_752_624_000_000,
                        },
                    },
                )),
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "window"}}),
                Some(RunMaintenanceJobRequest::Retention(
                    AdvanceRetentionRequest {
                        target: RetentionTarget::Window {},
                    },
                )),
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "head", "to_seq": 12}}),
                None,
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "window", "to_seq": 12}}),
                None,
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "seq"}}),
                None,
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "seq", "to_seq": 1, "cutoff_at_ms": 0}}),
                None,
            ),
            (
                serde_json::json!({"kind": "retention", "target": {"kind": "everything"}}),
                None,
            ),
            (serde_json::json!({"kind": "retention", "to_seq": 12}), None),
            (
                serde_json::json!({"kind": "retention_window"}),
                Some(RunMaintenanceJobRequest::RetentionWindow(
                    SetRetentionWindowRequest::default(),
                )),
            ),
            (
                serde_json::json!({"kind": "retention_window", "retention_window_ms": 86_400_000}),
                Some(RunMaintenanceJobRequest::RetentionWindow(
                    SetRetentionWindowRequest {
                        retention_window_ms: RetentionWindow::new(86_400_000).ok(),
                    },
                )),
            ),
            (
                serde_json::json!({"kind": "retention_window", "retention_window_ms": 86_399_999}),
                None,
            ),
            (
                serde_json::json!({"kind": "retention_window", "bogus": 1}),
                None,
            ),
            (serde_json::json!({"kind": "grep_gc"}), None),
            (serde_json::json!({}), None),
            (serde_json::json!({"kind": "nope"}), None),
            (serde_json::json!({"kind": "gc", "bogus": 1}), None),
            (serde_json::json!({"kind": "gc", "max_objects": 1}), None),
            (serde_json::json!({"kind": "gc", "max_steps": 1}), None),
            (serde_json::json!({"kind": "retention", "bogus": 1}), None),
            (serde_json::json!({"kind": "metadata", "bogus": 1}), None),
        ];

        for (body, expected) in cases {
            let decoded = serde_json::from_value::<RunMaintenanceJobRequest>(body.clone());
            match expected {
                Some(expected) => {
                    let decoded = decoded.expect("valid maintenance request should decode");
                    assert_eq!(decoded, expected);
                    assert_eq!(
                        serde_json::to_value(decoded)
                            .expect("maintenance request should serialize"),
                        body
                    );
                }
                None => {
                    decoded.expect_err(&format!("invalid maintenance request decoded: {body}"));
                }
            }
        }
    }

    /// A metadata segment descriptor as a manifest lists it.
    fn descriptor(segment_id: &str) -> serde_json::Value {
        serde_json::json!({
            "owner_namespace_id": "demo",
            "segment_id": segment_id,
            "checksum": {"algorithm": "crc64nvme", "value": "11c3e7e0ee02a4d1"},
            "family": "revisions",
            "encoding": 1,
            "row_count": 16,
            "min_row_key": "a",
            "max_row_key": "b",
            "index_block": {"offset": 1166, "stored_bytes": 155, "decoded_bytes": 189, "crc32c": 1},
            "filter_block": {"offset": 1132, "stored_bytes": 34, "decoded_bytes": 34, "crc32c": 2}
        })
    }

    /// Checks that an `install` job's build result of each kind round trips,
    /// and that the request rejects an unknown field at any depth, an unknown
    /// build or run `kind`, and a build without its inputs or its state.
    #[test]
    fn install_requests_round_trip_and_decode_strictly() {
        let planned_from = serde_json::json!({
            "owner_namespace_id": "demo",
            "manifest_no": 43,
            "head_seq": 5119,
            "payload_checksum": format!("sha256:{}", "a".repeat(64))
        });
        let compaction = serde_json::json!({"kind": "install", "build": {
            "kind": "metadata_compaction",
            "planned_from": planned_from,
            "group": "revisions",
            "planned_tier": "delta",
            "input_runs": [7, 8],
            "input_segments": [descriptor("seg_0abyddpw169d8tkf93hd8tcxzr")],
            "output_segments": [descriptor("seg_3s0drmj8em84yb4mnetqkz2j0x")]
        }});
        let extension = serde_json::json!({"kind": "install", "build": {
            "kind": "extension",
            "planned_from": planned_from,
            "name": "grep",
            "started_from_change_no": 4,
            "version": 1,
            "state": {"status": "backfilling"},
            "runs": [
                {"kind": "kept", "run_no": 2},
                {"kind": "listed", "run_no": 3, "level": 0, "segments": [
                    {"kind": "kept", "segment_id": "idx_0abyddpw169d8tkf93hd8tcxzr"},
                    {
                        "kind": "added",
                        "owner_namespace_id": "demo",
                        "segment_id": "idx_3s0drmj8em84yb4mnetqkz2j0x",
                        "checksum": {"algorithm": "crc64nvme", "value": "11c3e7e0ee02a4d1"},
                        "encoding": 1,
                        "row_count": 16,
                        "min_row_key": "a",
                        "max_row_key": "b",
                        "index_block": {
                            "offset": 1166, "stored_bytes": 155, "decoded_bytes": 189, "crc32c": 1
                        },
                        "filter_block": {
                            "offset": 1132, "stored_bytes": 34, "decoded_bytes": 34, "crc32c": 2
                        }
                    }
                ]}
            ]
        }});
        let first_extension = serde_json::json!({"kind": "install", "build": {
            "kind": "extension",
            "planned_from": planned_from,
            "name": "grep",
            "version": 1,
            "state": {},
            "runs": []
        }});
        for body in [&compaction, &extension, &first_extension] {
            let decoded = serde_json::from_value::<RunMaintenanceJobRequest>(body.clone())
                .expect("an install request decodes");
            assert_eq!(
                &serde_json::to_value(decoded).expect("encode an install request"),
                body
            );
        }
        let mut unknown_descriptor_field = compaction.clone();
        unknown_descriptor_field["build"]["output_segments"][0]["bogus"] = serde_json::json!(1);
        let mut unknown_build_field = compaction.clone();
        unknown_build_field["build"]["bogus"] = serde_json::json!(1);
        let mut without_inputs = compaction.clone();
        without_inputs["build"]
            .as_object_mut()
            .expect("a build object")
            .remove("input_segments");
        let mut unknown_kept_run_field = extension.clone();
        unknown_kept_run_field["build"]["runs"][0]["level"] = serde_json::json!(0);
        let mut unknown_added_field = extension.clone();
        unknown_added_field["build"]["runs"][1]["segments"][1]["bogus"] = serde_json::json!(1);
        let mut unknown_run_kind = extension.clone();
        unknown_run_kind["build"]["runs"][0]["kind"] = serde_json::json!("moved");
        let mut without_state = extension.clone();
        without_state["build"]
            .as_object_mut()
            .expect("a build object")
            .remove("state");
        for body in [
            unknown_descriptor_field,
            unknown_build_field,
            without_inputs,
            unknown_kept_run_field,
            unknown_added_field,
            unknown_run_kind,
            without_state,
            serde_json::json!({"kind": "install", "build": {"kind": "vector_index"}}),
            serde_json::json!({"kind": "install"}),
        ] {
            serde_json::from_value::<RunMaintenanceJobRequest>(body.clone())
                .expect_err(&format!("an invalid install request decoded: {body}"));
        }
    }

    /// Checks that an `install` job reports `installed` with the manifest
    /// number and `compaction_due`, or `refused` with its reason alone, and that a client decodes an outcome and a reason from
    /// a newer server as `Unknown`.
    #[test]
    fn an_install_job_reports_its_outcome_and_tolerates_newer_values() {
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        for (outcome, json) in [
            (
                InstallJobOutcome::Installed {
                    manifest_no: ManifestNo(45),
                    compaction_due: false,
                },
                serde_json::json!({
                    "kind": "install",
                    "namespace_id": "demo",
                    "outcome": {
                        "kind": "installed",
                        "manifest_no": 45,
                        "compaction_due": false
                    }
                }),
            ),
            (
                InstallJobOutcome::Refused {
                    reason: InstallRefusal::OutputMissing {
                        object_key: "segment".to_owned(),
                    },
                },
                serde_json::json!({
                    "kind": "install",
                    "namespace_id": "demo",
                    "outcome": {
                        "kind": "refused",
                        "reason": {"kind": "output_missing", "object_key": "segment"}
                    }
                }),
            ),
        ] {
            let response = RunMaintenanceJobResponse::Install(InstallResponse {
                namespace_id: namespace_id.clone(),
                outcome,
            });
            assert_eq!(
                serde_json::to_value(&response).expect("encode an install response"),
                json
            );
            assert_eq!(
                serde_json::from_value::<RunMaintenanceJobResponse>(json)
                    .expect("decode an install response"),
                response
            );
        }
        for (json, expected) in [
            (
                serde_json::json!({
                    "kind": "install",
                    "namespace_id": "demo",
                    "outcome": {"kind": "deferred", "until_ms": 1}
                }),
                InstallJobOutcome::Unknown,
            ),
            (
                serde_json::json!({
                    "kind": "install",
                    "namespace_id": "demo",
                    "outcome": {
                        "kind": "refused",
                        "reason": {"kind": "output_too_large", "bytes": 1}
                    }
                }),
                InstallJobOutcome::Refused {
                    reason: InstallRefusal::Unknown,
                },
            ),
        ] {
            let RunMaintenanceJobResponse::Install(response) =
                serde_json::from_value::<RunMaintenanceJobResponse>(json)
                    .expect("a newer server's install response decodes")
            else {
                panic!("an install response decodes as an install");
            };
            assert_eq!(response.outcome, expected);
        }
    }

    #[test]
    fn run_pool_maintenance_job_requests_accept_only_gc() {
        let decoded: RunPoolMaintenanceJobRequest =
            serde_json::from_value(serde_json::json!({"kind": "gc"}))
                .expect("a pool gc request decodes");
        assert_eq!(
            decoded,
            RunPoolMaintenanceJobRequest::Gc(GcRequest::default())
        );
        for body in [
            serde_json::json!({"kind": "metadata"}),
            serde_json::json!({"kind": "gc", "bogus": 1}),
        ] {
            serde_json::from_value::<RunPoolMaintenanceJobRequest>(body.clone())
                .expect_err(&format!("invalid pool maintenance request decoded: {body}"));
        }
        let newer: RunPoolMaintenanceJobResponse =
            serde_json::from_value(serde_json::json!({"kind": "compaction", "units": 2}))
                .expect("a newer job kind decodes");
        assert_eq!(newer, RunPoolMaintenanceJobResponse::Unknown);
    }
}
