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
use super::plan::{plan_compaction, select_family_group, MetadataCompactionSpec};
use super::publication::{input_segment_keys, InstallRefusal};
use crate::engine::NamespaceEngine;
use crate::error::Result;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::segment::runs::{runs_newest_first, MetadataFamilyGroup};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::ManifestRef;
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
    pub fn metadata_compaction_due(&self, manifest: &LoadedManifest) -> bool {
        let payload = manifest.envelope.payload();
        select_family_group(
            &runs_newest_first(payload),
            payload,
            self.namespace.run_policy,
        )
        .is_some()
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
    Built(CompactionBuild),
}

/// The result of a compaction unit's build, which an install of the unit
/// publishes (see
/// [`NamespaceStore::verify_compaction_outputs`](crate::NamespaceStore::verify_compaction_outputs)).
///
/// It records the manifest that the build planned from, the family group,
/// the input runs with the segments that the build read from them, and the
/// output segments. It records no clock, retention floor, placement or run
/// number, because the install dates the outputs by their provider
/// timestamps and places the output run in the manifest that it publishes
/// over.
#[derive(Debug)]
pub struct CompactionBuild {
    /// The manifest that the build planned from, whose head a base output
    /// is placed at.
    pub(crate) planned_from: ManifestRef,
    pub(crate) group: MetadataFamilyGroup,
    /// The input runs, in compaction order.
    pub(crate) input_runs: Vec<RunNo>,
    /// The object keys of the group's segments in the input runs, which the
    /// manifest that the install publishes over must still list.
    pub(crate) input_segment_keys: BTreeSet<String>,
    /// What the build read and wrote, with the output segments
    /// (`output_segments`), which the build wrote with fresh IDs.
    pub(crate) report: GroupCompactionReport,
}

impl CompactionBuild {
    /// Returns the result of a build that ran `spec`, planned from the
    /// manifest that `planned_from` refers to, read the segments that
    /// `input_segment_keys` lists, and wrote `report`.
    pub(crate) fn new(
        planned_from: ManifestRef,
        spec: &MetadataCompactionSpec,
        input_segment_keys: BTreeSet<String>,
        report: GroupCompactionReport,
    ) -> Self {
        Self {
            planned_from,
            group: spec.group(),
            input_runs: spec.inputs().to_vec(),
            input_segment_keys,
            report,
        }
    }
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
        let input_segment_keys =
            input_segment_keys(&segments.scan_runs, spec.group(), spec.inputs())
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
            Ok(report) => Ok(CompactionBuildOutcome::Built(CompactionBuild::new(
                basis.manifest(),
                &spec,
                input_segment_keys,
                report,
            ))),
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
