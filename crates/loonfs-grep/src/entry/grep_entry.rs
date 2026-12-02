//! Grep's entry in a namespace manifest: decoding it from the core entry,
//! its validation, and the rule between two of grep's entries in one
//! namespace's manifests.

use super::error::GrepEntryError;
use super::status::{GrepIndexStatus, GrepReorganizeState};
use loonfs_types::format::manifest::{
    ExtensionEntry, ExtensionRunRef, ExtensionSegmentRef, EXTENSION_SEGMENT_FORMAT_VERSION,
};
use loonfs_types::{ExtensionName, ExtensionSegmentId, NamespaceId, RunNo};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// The version of grep's format that this build reads and writes, which
/// governs grep's entry and the rows of its segments.
pub const GREP_ENTRY_FORMAT_VERSION: u32 = 1;

/// The level of a run that a backfill or build step writes.
pub(crate) const INDEX_GRAMS_DELTA_LEVEL: u32 = 0;
/// The level of a run that a reorganization of delta runs writes.
pub(crate) const INDEX_GRAMS_MID_LEVEL: u32 = 1;
/// The level of the base run, which is the highest level.
pub(crate) const INDEX_GRAMS_BASE_LEVEL: u32 = 2;

/// Returns the name of grep's entry in a namespace manifest, which is also
/// part of the key of each grep segment.
pub fn grep_extension_name() -> ExtensionName {
    ExtensionName::parse("grep").expect("`grep` should be a valid extension name")
}

/// The members of grep's entry that grep defines.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct GrepEntryState {
    status: GrepIndexStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reorganization: Option<GrepReorganizeState>,
}

/// Grep's entry in a namespace manifest: the index's lifecycle, its
/// in-progress reorganization, and its runs
/// ([Grep extension format](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#appendix-d-grep-extension-format)).
///
/// The fields stay private, so every entry that grep builds or decodes
/// passes the checks of [`Self::new`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrepEntry {
    status: GrepIndexStatus,
    reorganization: Option<GrepReorganizeState>,
    runs: Vec<ExtensionRunRef>,
}

impl GrepEntry {
    /// Builds an entry after checking that a disabled index lists no runs
    /// and no reorganization, that no two runs have the same number, and
    /// that a reorganization's inputs and outputs are distinct segments that
    /// `runs` lists, with each output in the reorganization's run.
    pub fn new(
        status: GrepIndexStatus,
        reorganization: Option<GrepReorganizeState>,
        runs: Vec<ExtensionRunRef>,
    ) -> Result<Self, GrepEntryError> {
        let entry = Self {
            status,
            reorganization,
            runs,
        };
        entry.validate()?;
        Ok(entry)
    }

    /// Returns the entry of a disabled index, which lists no segments.
    pub(crate) fn disabled() -> Self {
        Self {
            status: GrepIndexStatus::Disabled {},
            reorganization: None,
            runs: Vec::new(),
        }
    }

    /// Returns the index's lifecycle state.
    pub fn status(&self) -> &GrepIndexStatus {
        &self.status
    }

    /// Returns the in-progress reorganization, if any.
    pub fn reorganization(&self) -> Option<&GrepReorganizeState> {
        self.reorganization.as_ref()
    }

    /// Returns the index's runs, in list order.
    pub fn runs(&self) -> &[ExtensionRunRef] {
        &self.runs
    }

    /// Returns the segments of the index's runs, in list order.
    pub fn segments(&self) -> impl Iterator<Item = &ExtensionSegmentRef> {
        self.runs.iter().flat_map(|run| &run.segments)
    }

    /// Decodes grep's entry from its core entry, and rejects any other
    /// version, members that grep doesn't define, and an entry that breaks
    /// the rules of [`Self::new`].
    pub fn decode(entry: &ExtensionEntry) -> Result<Self, GrepEntryError> {
        if entry.format_version != GREP_ENTRY_FORMAT_VERSION {
            return Err(GrepEntryError::UnsupportedFormatVersion {
                format_version: entry.format_version,
            });
        }
        let state: GrepEntryState = serde_json::from_value(serde_json::Value::Object(
            entry.state().clone(),
        ))
        .map_err(|error| GrepEntryError::UndecodableState {
            message: error.to_string(),
        })?;
        Self::new(state.status, state.reorganization, entry.runs.clone())
    }

    /// Checks a change to grep's entry that another process built: `entry`,
    /// the entry after the change, and `started_from`, the entry that the
    /// change applies to (`None` when the namespace has none), decode as
    /// grep's entry at the version that this build reads, and `entry` can
    /// follow `started_from` by the rule between two of grep's entries (see
    /// [`Self::is_followed_by`]).
    ///
    /// A host calls this before it installs a change that arrives from
    /// another process, because the install checks only the segments that
    /// a change adds. A change that grep's own steps made passes it.
    pub fn validate_change(
        started_from: Option<&ExtensionEntry>,
        entry: &ExtensionEntry,
    ) -> Result<(), GrepEntryError> {
        let later = Self::decode(entry)?;
        let earlier = match started_from {
            Some(started_from) => Self::decode(started_from)?,
            None => Self::disabled(),
        };
        if !earlier.is_followed_by(&later) {
            return Err(GrepEntryError::NotAFollowingEntry);
        }
        Ok(())
    }

    /// Encodes grep's own members of the entry, which a manifest lists
    /// beside the entry's `format_version`, `change_no` and `runs`.
    pub fn encode_state(&self) -> serde_json::Map<String, serde_json::Value> {
        let state = GrepEntryState {
            status: self.status.clone(),
            reorganization: self.reorganization.clone(),
        };
        match serde_json::to_value(state) {
            Ok(serde_json::Value::Object(state)) => Some(state),
            _ => None,
        }
        .expect("grep's entry members should encode as a JSON object")
    }

    /// Returns this entry without its reorganization when another namespace
    /// owns an output of the reorganization.
    ///
    /// Such a reorganization is the fork source's, and the fork inherited it
    /// with the source's entry. The entry keeps every segment, including
    /// those outputs, and `namespace_id`'s own reorganizations start from
    /// them. A reorganization takes the union of its inputs, so reorganizing
    /// the inputs of the source's outputs again is harmless.
    pub(crate) fn without_inherited_reorganize(self, namespace_id: &NamespaceId) -> Self {
        let inherited = self.reorganization.as_ref().is_some_and(|reorganization| {
            self.segments().any(|segment| {
                reorganization
                    .output_segment_ids
                    .contains(&segment.segment_id)
                    && segment.owner_namespace_id != *namespace_id
            })
        });
        if !inherited {
            return self;
        }
        Self {
            reorganization: None,
            ..self
        }
    }

    /// Returns the number of the next run that a step writes: one more than
    /// the largest number among the runs and the in-progress reorganization,
    /// whose output run can have no segment yet, or 0 when there are none.
    pub(crate) fn next_run_no(&self) -> crate::Result<RunNo> {
        let largest = self
            .runs
            .iter()
            .map(|run| run.run_no)
            .chain(
                self.reorganization
                    .as_ref()
                    .map(|reorganization| reorganization.output_run_no),
            )
            .max();
        let Some(largest) = largest else {
            return Ok(RunNo(0));
        };
        largest
            .successor()
            .map_err(|_| crate::GrepError::IndexCorrupt {
                message: format!(
                    "grep run {largest} has the largest run number, so no run can follow it"
                ),
            })
    }

    /// Returns whether `later`, the entry that a step makes from this one,
    /// keeps this entry's build and doesn't move its indexing position back,
    /// or starts a later build.
    ///
    /// A backfill moves its cursor back only when it restarts at a later
    /// sequence, and an active index keeps the `captured_seq` of the backfill
    /// that built it. Disabling and enabling the index starts over.
    pub(crate) fn is_followed_by(&self, later: &Self) -> bool {
        match (&self.status, &later.status) {
            (
                GrepIndexStatus::Active {
                    captured_seq: before_build,
                    built_through_seq: before,
                    next_event_index: before_event,
                },
                GrepIndexStatus::Active {
                    captured_seq: after_build,
                    built_through_seq: after,
                    next_event_index: after_event,
                },
            ) => {
                after_build == before_build
                    && after >= before
                    && !(after == before && *before_event == 0 && *after_event != 0)
                    && !(after == before && *after_event != 0 && after_event < before_event)
            }
            (
                GrepIndexStatus::Backfilling {
                    captured_seq,
                    cursor_inode_id,
                },
                GrepIndexStatus::Backfilling {
                    captured_seq: next_target,
                    cursor_inode_id: next_cursor,
                },
            ) => {
                next_target > captured_seq
                    || (next_target == captured_seq && next_cursor >= cursor_inode_id)
            }
            (
                GrepIndexStatus::Backfilling { captured_seq, .. },
                GrepIndexStatus::Active {
                    captured_seq: build,
                    built_through_seq,
                    ..
                },
            ) => build == captured_seq && built_through_seq >= captured_seq,
            (
                GrepIndexStatus::Active {
                    built_through_seq, ..
                },
                GrepIndexStatus::Backfilling { captured_seq, .. },
            ) => captured_seq >= built_through_seq,
            _ => true,
        }
    }

    fn validate(&self) -> Result<(), GrepEntryError> {
        if matches!(self.status, GrepIndexStatus::Disabled {}) {
            if !self.runs.is_empty() {
                return Err(GrepEntryError::DisabledHasRuns);
            }
            if self.reorganization.is_some() {
                return Err(GrepEntryError::DisabledHasReorganize);
            }
        }
        let mut run_nos = BTreeSet::new();
        if let Some(run) = self.runs.iter().find(|run| !run_nos.insert(run.run_no)) {
            return Err(GrepEntryError::DuplicateRunNo { run_no: run.run_no });
        }
        if let Some(run) = self
            .runs
            .iter()
            .find(|run| run.level > INDEX_GRAMS_BASE_LEVEL)
        {
            return Err(GrepEntryError::UnknownRunLevel {
                run_no: run.run_no,
                level: run.level,
            });
        }
        if let Some(segment) = self
            .segments()
            .find(|segment| segment.format_version != EXTENSION_SEGMENT_FORMAT_VERSION)
        {
            return Err(GrepEntryError::UnsupportedSegmentFormatVersion {
                segment_id: segment.segment_id.clone(),
                format_version: segment.format_version,
            });
        }
        if let Some(reorganization) = &self.reorganization {
            let runs_by_segment: BTreeMap<&ExtensionSegmentId, &ExtensionRunRef> = self
                .runs
                .iter()
                .flat_map(|run| {
                    run.segments
                        .iter()
                        .map(move |segment| (&segment.segment_id, run))
                })
                .collect();
            validate_reorganize(reorganization, &runs_by_segment)?;
        }
        Ok(())
    }
}

/// Checks a reorganization's segments against `segments`, the run of each
/// segment that the entry lists.
fn validate_reorganize(
    reorganization: &GrepReorganizeState,
    segments: &BTreeMap<&ExtensionSegmentId, &ExtensionRunRef>,
) -> Result<(), GrepEntryError> {
    let output_level = reorganization.output_level;
    if output_level != INDEX_GRAMS_MID_LEVEL && output_level != INDEX_GRAMS_BASE_LEVEL {
        return Err(GrepEntryError::UnknownReorganizeOutputLevel { output_level });
    }
    let base = output_level == INDEX_GRAMS_BASE_LEVEL;
    let first_step_ran = !reorganization.cursor_row_key.is_empty();
    if reorganization.pruning.is_some() && !base {
        return Err(GrepEntryError::PruningBelowBaseLevel { output_level });
    }
    // The last step's re-reference check reads `pruning`, so a
    // reorganization into the base level without it would publish unchecked.
    if base && first_step_ran && reorganization.pruning.is_none() {
        return Err(GrepEntryError::MissingPruning);
    }
    if reorganization.pruning.is_some() && !first_step_ran {
        return Err(GrepEntryError::PruningBeforeFirstStep);
    }
    let mut input_ids = BTreeSet::new();
    for segment_id in &reorganization.input_segment_ids {
        if !input_ids.insert(segment_id) {
            return Err(GrepEntryError::DuplicateReorganizeSegmentId {
                segment_id: segment_id.clone(),
            });
        }
        if !segments.contains_key(segment_id) {
            return Err(GrepEntryError::MissingReorganizeInputSegment {
                segment_id: segment_id.clone(),
            });
        }
    }
    let mut output_ids = BTreeSet::new();
    for segment_id in &reorganization.output_segment_ids {
        if input_ids.contains(segment_id) || !output_ids.insert(segment_id) {
            return Err(GrepEntryError::DuplicateReorganizeSegmentId {
                segment_id: segment_id.clone(),
            });
        }
        let Some(run) = segments.get(segment_id) else {
            return Err(GrepEntryError::MissingReorganizeOutputSegment {
                segment_id: segment_id.clone(),
            });
        };
        if run.level != reorganization.output_level || run.run_no != reorganization.output_run_no {
            return Err(GrepEntryError::ReorganizeOutputDescriptorMismatch {
                segment_id: segment_id.clone(),
            });
        }
    }
    Ok(())
}
