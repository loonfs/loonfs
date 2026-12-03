//! Builds one metadata compaction unit.
//!
//! A unit's build selects one family group and a window of at most
//! `max_input_runs_per_step` complete runs from a manifest's descriptors
//! (see [`super::plan`]), and rewrites the whole window into one run with
//! [`super::group_compaction`] whatever the number of rows its runs list. The
//! unit's install publishes the replacement manifest in a turn of the writer
//! session's publication lane (see [`super::publication`]). A base compaction may apply retention,
//! and a delta compaction drops only superseded layouts. The namespace's
//! [`MetadataRunPolicy`](crate::segment::MetadataRunPolicy) sets which runs a
//! group compacts, and when: a tier of similar-size runs once it has
//! `min_compaction_runs` runs, and a group's newest runs once it has
//! `max_delta_runs` delta runs.

use super::group_compaction::{run_metadata_compaction, GroupCompactionReport};
use super::plan::{plan_compaction, MetadataCompactionSpec};
use super::publication::{input_segments, validate_segments_listed_once, InstallRefusal};
use crate::engine::NamespaceEngine;
use crate::error::{CoreError, Result};
use crate::install::InstallTurnOutcome;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::segment::runs::MetadataFamilyGroup;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::{MetadataSegmentRef, RunTier};
use loonfs_types::{MetadataSkippedWork, NamespaceId, RunNo};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::sync::Notify;

/// How one compaction unit ended.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(
    clippy::large_enum_variant,
    reason = "one value per compaction unit, moved once: indirection would buy an allocation and save nothing"
)]
pub enum CompactionUnitOutcome {
    /// No family group has eligible input.
    NotNeeded,
    /// The unit compacted one family group's window and published the next
    /// manifest. The new run is the group's base when the window included
    /// the group's oldest run, and a bigger delta run otherwise.
    Published {
        /// The group this unit compacted. Its families are
        /// [`MetadataFamilyGroup::families`].
        group: MetadataFamilyGroup,
        /// The published manifest.
        manifest: Held<LoadedManifest>,
        input_runs: usize,
        rows_read: u64,
        rows_written: u64,
        input_bytes: u64,
        output_bytes: u64,
        output_segments: usize,
        /// The work that the unit skipped at a limit, each reason once.
        skipped: Vec<MetadataSkippedWork>,
    },
    /// The caller cancelled the unit before it published.
    Cancelled,
    /// The install of the unit's build result published nothing, for the
    /// reason that the refusal records. Nothing references the build's
    /// outputs, so a collection deletes them by age, and the caller plans
    /// again from its current manifest.
    Refused(InstallRefusal),
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Checks `manifest`'s descriptors for a compaction unit that is due
    /// under the namespace's run policy, without reading the store.
    pub fn compaction_due(&self, manifest: &LoadedManifest) -> bool {
        self.namespace.compaction_due(manifest.envelope.payload())
    }
}

impl CompactionUnitOutcome {
    /// Returns how a compaction unit that built the result that `build`
    /// summarizes and wrote `report` ended after `turn`, the turn of its
    /// install.
    pub fn installed(
        build: CompactionBuildSummary,
        report: CompactionBuildReport,
        turn: &InstallTurnOutcome,
    ) -> Self {
        match turn {
            InstallTurnOutcome::Published { manifest, .. } => Self::Published {
                group: build.group,
                manifest: manifest.clone(),
                input_runs: build.input_runs,
                rows_read: report.rows_read,
                rows_written: report.rows_written,
                input_bytes: report.input_bytes,
                output_bytes: report.output_bytes,
                output_segments: build.output_segments,
                skipped: report.skipped,
            },
            InstallTurnOutcome::Refused(refusal) => Self::Refused(refusal.clone()),
        }
    }

    /// Logs this outcome of a unit of `group` of namespace `namespace_id`.
    pub fn log(&self, namespace_id: &NamespaceId, group: MetadataFamilyGroup) {
        log_unit_outcome(namespace_id, group, self);
    }
}

/// How the build of a compaction unit ended (see
/// [`NamespaceEngine::build_metadata_compaction_unit`]).
#[derive(Debug)]
pub enum CompactionBuildOutcome {
    /// The build ended without a result to install, because nothing was due
    /// or the build was cancelled while it wrote.
    Ended(CompactionUnitOutcome),
    /// The build wrote its output segments.
    Built {
        /// The build result, which an install publishes.
        build: CompactionBuild,
        /// What the build read and wrote.
        report: CompactionBuildReport,
    },
}

/// What a compaction unit's outcome records of the unit's build result (see
/// [`CompactionBuild::summary`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactionBuildSummary {
    group: MetadataFamilyGroup,
    input_runs: usize,
    output_segments: usize,
}

impl CompactionBuildSummary {
    /// Returns the family group that the build compacted.
    pub fn group(&self) -> MetadataFamilyGroup {
        self.group
    }
}

/// The result of a compaction unit's build, which an install of the unit
/// publishes (see [`Build`](crate::Build)).
///
/// It records the manifest that the build planned from, the family group,
/// the tier that the build planned its output for, the input runs with the
/// segments that the build read from them, and the output segments, which
/// the build wrote with fresh IDs. It records no clock, retention floor or
/// run number, because the install dates the outputs by their provider
/// timestamps and places the output run in the manifest that it publishes
/// over. The install refuses a result that planned a base when it would
/// place the output as a delta. It is plain data, so a process other than
/// the writer can build it and send it to the writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactionBuild {
    /// The manifest that the build planned from, whose head a base output
    /// is placed at.
    pub(crate) planned_from: ManifestRef,
    pub(crate) group: MetadataFamilyGroup,
    /// The tier that the build planned its output for. A build that planned
    /// a base dropped the rows that a base may drop.
    pub(crate) planned_tier: RunTier,
    /// The input runs, in compaction order.
    pub(crate) input_runs: Vec<RunNo>,
    /// The descriptors of the group's segments in the input runs, in the
    /// order of the input runs and then of each run's descriptors, which the
    /// manifest that the install publishes over must still list, equal.
    pub(crate) input_segments: Vec<MetadataSegmentRef>,
    /// The output run's segment descriptors.
    pub(crate) output_segments: Vec<MetadataSegmentRef>,
}

impl CompactionBuild {
    /// Returns the result of a build of `group` that planned from the
    /// manifest that `planned_from` refers to, planned its output for
    /// `planned_tier`, read `input_runs` with the
    /// segments that `input_segments` lists (the group's descriptors in each
    /// input run, in the order of `input_runs`, as that manifest lists
    /// them), and wrote
    /// `output_segments`, as a process that receives a result from another
    /// process decodes it.
    ///
    /// A result that lists no input run or no input segment returns
    /// `invalid_request`, because it replaces nothing and an install would
    /// have no run to place its output beside, and so does a result that
    /// lists an input run twice, or a segment twice among its inputs or
    /// among its outputs, before an install sends a HEAD for it. Every other check of a result
    /// is its install's, which refuses a result whose inputs or outputs fail
    /// it.
    pub fn from_parts(
        planned_from: ManifestRef,
        group: MetadataFamilyGroup,
        planned_tier: RunTier,
        input_runs: Vec<RunNo>,
        input_segments: Vec<MetadataSegmentRef>,
        output_segments: Vec<MetadataSegmentRef>,
    ) -> Result<Self> {
        if input_runs.is_empty() || input_segments.is_empty() {
            return Err(CoreError::InvalidBuild(format!(
                "a compaction unit's result for namespace `{}` lists no input run or no input segment",
                planned_from.owner_namespace_id
            )));
        }
        let mut listed_runs = BTreeSet::new();
        if let Some(run_no) = input_runs
            .iter()
            .find(|run_no| !listed_runs.insert(**run_no))
        {
            return Err(CoreError::InvalidBuild(format!(
                "it lists run `{run_no}` twice"
            )));
        }
        for segments in [&input_segments, &output_segments] {
            validate_segments_listed_once(segments.iter().map(metadata_segment_object_key))?;
        }
        Ok(Self {
            planned_from,
            group,
            planned_tier,
            input_runs,
            input_segments,
            output_segments,
        })
    }

    /// Returns the result of a build that ran `spec`, planned from the
    /// manifest that `planned_from` refers to, read the segments that
    /// `input_segments` lists, and wrote `output_segments`.
    pub(crate) fn new(
        planned_from: ManifestRef,
        spec: &MetadataCompactionSpec,
        input_segments: Vec<MetadataSegmentRef>,
        output_segments: Vec<MetadataSegmentRef>,
    ) -> Self {
        Self {
            planned_from,
            group: spec.group(),
            planned_tier: spec.placement().output_tier(),
            input_runs: spec.inputs().to_vec(),
            input_segments,
            output_segments,
        }
    }

    /// Returns the reference of the manifest that the build planned from.
    pub fn planned_from(&self) -> &ManifestRef {
        &self.planned_from
    }

    /// Returns the family group that the build compacted.
    pub fn group(&self) -> MetadataFamilyGroup {
        self.group
    }

    /// Returns what a unit's outcome records of this result, so an install
    /// that consumes the result keeps no copy of it for the record.
    pub fn summary(&self) -> CompactionBuildSummary {
        CompactionBuildSummary {
            group: self.group,
            input_runs: self.input_runs.len(),
            output_segments: self.output_segments.len(),
        }
    }

    /// Returns the tier that the build planned its output for.
    pub fn planned_tier(&self) -> RunTier {
        self.planned_tier
    }

    /// Returns the input runs, in compaction order.
    pub fn input_runs(&self) -> &[RunNo] {
        &self.input_runs
    }

    /// Returns the descriptors of the group's segments in the input runs,
    /// in the order of the input runs.
    pub fn input_segments(&self) -> &[MetadataSegmentRef] {
        &self.input_segments
    }

    /// Returns the descriptors of the output run's segments.
    pub fn output_segments(&self) -> &[MetadataSegmentRef] {
        &self.output_segments
    }
}

/// What a compaction unit's build read and wrote, which the process that
/// ran the build logs and records in its metrics.
///
/// It isn't part of the build result, because a writer that installs a
/// result that another process built doesn't take that process's account
/// of its own work.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompactionBuildReport {
    pub rows_read: u64,
    pub rows_written: u64,
    pub input_bytes: u64,
    pub output_bytes: u64,
    /// The work that the build skipped at a limit, each reason once.
    pub skipped: Vec<MetadataSkippedWork>,
}

/// Splits `report`, what one group compaction built, into the output
/// segments that its build result lists and the rest of its account.
pub(crate) fn split_group_report(
    report: GroupCompactionReport,
) -> (Vec<MetadataSegmentRef>, CompactionBuildReport) {
    let GroupCompactionReport {
        output_segments,
        rows_read,
        rows_written,
        input_bytes,
        output_bytes,
        skipped,
        ..
    } = report;
    (
        output_segments,
        CompactionBuildReport {
            rows_read,
            rows_written,
            input_bytes,
            output_bytes,
            skipped,
        },
    )
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Builds one metadata compaction unit of the namespace from `basis`, a
    /// manifest of the namespace, by planning the unit from `basis`'s
    /// descriptors and writing its output segments, and publishes nothing.
    ///
    /// The build reads its input runs without the cache. The walk that
    /// builds a base compaction's kept inode filter reads through the cache.
    /// The build compacts the whole window that the namespace's run policy
    /// selects, whatever the number of rows its runs list, and the
    /// compaction checks `cancellation` between blocks. A missing input
    /// segment of a manifest that a newer manifest replaced returns
    /// `manifest_replaced` (see
    /// [`SegmentKeeper::load_error`](crate::segment::SegmentKeeper::load_error)).
    pub async fn build_metadata_compaction_unit(
        &self,
        basis: &LoadedManifest,
        cancellation: &MaintenanceCancellation,
    ) -> Result<CompactionBuildOutcome> {
        let payload = basis.payload();
        // The unit reads its input runs without the cache, and the compaction inserts
        // its output into the cache. The walk that builds the kept inode filter
        // scans one directory at a time. A scan keeps the data blocks it fetches
        // in the cache, not in its own memo, so the walk reads through the
        // cache, and a block that contains the rows of many directories is
        // fetched once.
        let segments = self.namespace.current_segments(basis).segments;
        let Some(spec) = plan_compaction(payload, &segments.scan_runs, self.namespace.run_policy)
        else {
            return Ok(CompactionBuildOutcome::Ended(
                CompactionUnitOutcome::NotNeeded,
            ));
        };
        // What the unit is about to read, recorded before it reads anything.
        // The install compares the manifest against this, so the run it
        // publishes stands in for exactly the segments it compacted.
        let input_segments = input_segments(&segments.scan_runs, spec.group(), spec.inputs())
            .expect("a plan should list runs of the manifest it was made from");
        tracing::debug!(
            namespace_id = self.namespace.namespace_id.as_str(),
            job_id = spec.job_id().as_str(),
            families = ?spec.families(),
            input_runs = spec.input_runs(),
            input_rows = spec.input_rows(),
            frozen_floor_seq = spec.frozen_floor_seq().0,
            "metadata compaction unit started"
        );
        let ran = run_metadata_compaction(
            &segments,
            &self.namespace.segment_cache,
            &self.namespace.namespace_id,
            &spec,
            self.namespace.run_policy,
            cancellation,
        )
        .await?;
        match ran {
            Ok(report) => {
                let (output_segments, report) = split_group_report(report);
                tracing::debug!(
                    namespace_id = self.namespace.namespace_id.as_str(),
                    job_id = spec.job_id().as_str(),
                    rows_read = report.rows_read,
                    rows_written = report.rows_written,
                    output_segments = output_segments.len(),
                    "metadata compaction unit built"
                );
                Ok(CompactionBuildOutcome::Built {
                    build: CompactionBuild::new(
                        basis.manifest(),
                        &spec,
                        input_segments,
                        output_segments,
                    ),
                    report,
                })
            }
            Err(stopped) => {
                log_unit_outcome(&self.namespace.namespace_id, spec.group(), &stopped);
                Ok(CompactionBuildOutcome::Ended(stopped))
            }
        }
    }
}

pub(super) fn log_unit_outcome(
    namespace_id: &NamespaceId,
    group: MetadataFamilyGroup,
    outcome: &CompactionUnitOutcome,
) {
    let families = group.families();
    match outcome {
        CompactionUnitOutcome::Published {
            manifest,
            input_runs,
            rows_read,
            rows_written,
            input_bytes,
            output_bytes,
            output_segments,
            skipped,
            ..
        } => tracing::info!(
            namespace_id = namespace_id.as_str(),
            ?families,
            input_runs,
            rows_read,
            rows_written,
            input_bytes,
            output_bytes,
            output_segments,
            ?skipped,
            manifest_no = manifest.manifest_no().0,
            "metadata compaction unit published"
        ),
        CompactionUnitOutcome::Cancelled => tracing::info!(
            namespace_id = namespace_id.as_str(),
            ?families,
            "metadata compaction unit cancelled"
        ),
        CompactionUnitOutcome::Refused(refusal) => tracing::info!(
            namespace_id = namespace_id.as_str(),
            ?families,
            ?refusal,
            "metadata compaction unit refused"
        ),
        CompactionUnitOutcome::NotNeeded => {}
    }
}

/// A token that stops the maintenance that takes it.
///
/// It stops a compaction unit's build at its next block, it ends the HEADs
/// of the unit's install and its wait for its turn in the publication lane,
/// and it ends the waits of a unit, a fold or a snapshot for a lock or a
/// permit. A host's call has one,
/// and so does a writer session, whose stop the session's close, its fence
/// and the runtime's shutdown set. Clones share one state.
#[derive(Debug, Clone, Default)]
pub struct MaintenanceCancellation {
    /// The state that [`Self::cancel`] sets.
    own: Arc<Cancellation>,
    /// The states of the tokens that this token joins (see [`Self::joined`]),
    /// any of which cancels this token too.
    joined: Vec<Arc<Cancellation>>,
}

#[derive(Debug, Default)]
struct Cancellation {
    cancelled: AtomicBool,
    /// Wakes whoever is waiting rather than reading rows. A unit queued behind
    /// its runtime's admission has no block fetch to check the flag between,
    /// so a shutdown would otherwise have to wait for a permit it is trying
    /// to stop needing.
    woken: Notify,
}

impl MaintenanceCancellation {
    /// Creates an uncancelled token.
    pub fn new() -> Self {
        Self::default()
    }

    /// Cancels the token.
    pub fn cancel(&self) {
        self.own.cancelled.store(true, Ordering::SeqCst);
        self.own.woken.notify_waiters();
    }

    /// Returns a token that is cancelled once this token or `other` is, such
    /// as the token of a unit that a host runs through a writer session,
    /// which stops for the host's cancellation and for the session's stop.
    /// Cancelling the returned token cancels neither of the two.
    pub fn joined(&self, other: &Self) -> Self {
        Self {
            own: Arc::default(),
            joined: [self, other]
                .into_iter()
                .flat_map(|token| std::iter::once(&token.own).chain(&token.joined))
                .cloned()
                .collect(),
        }
    }

    /// Whether the token has been set. What a unit reads between block
    /// fetches, and what a caller about to start work reads first.
    pub fn is_cancelled(&self) -> bool {
        self.states()
            .any(|state| state.cancelled.load(Ordering::SeqCst))
    }

    /// Resolves once the token is set, and stays pending while it is not.
    ///
    /// For a caller waiting on something else (such as a permit or a queue)
    /// that has to stop waiting when the unit is cancelled.
    pub async fn cancelled(&self) {
        let mut woken: Vec<_> = self
            .states()
            .map(|state| Box::pin(state.woken.notified()))
            .collect();
        // Registered before the flags are read, which is what closes the race
        // with a `cancel` arriving between the read and the await: the notify
        // then wakes this waiter rather than passing it by.
        for woken in &mut woken {
            woken.as_mut().enable();
        }
        if self.is_cancelled() {
            return;
        }
        futures::future::select_all(woken).await;
    }

    /// Returns this token's own state and the states that it joins.
    fn states(&self) -> impl Iterator<Item = &Cancellation> {
        std::iter::once(&*self.own).chain(self.joined.iter().map(|state| &**state))
    }
}
