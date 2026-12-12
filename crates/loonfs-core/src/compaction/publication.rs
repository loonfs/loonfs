//! Installs the result of a metadata compaction unit's build. The install
//! checks the build's outputs with one HEAD each before the unit's turn in
//! the writer session's publication lane, and in that turn publishes the run
//! that the outputs make up in place of the runs that the build compacted.
//! The checks of a build's outputs and the refusals of an install are every
//! install's, an extension's included (see [`crate::manifest::extension`]).

use super::plan::{compaction_placement, group_run_descriptors, CompactionPlacement};
use super::step::CompactionBuild;
use crate::commit::publication_lane::LaneTurn;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::error::{CoreError, Result};
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::manifest::fold::{next_run_no_after, no_manifest_after};
use crate::manifest::publish::AddedSegments;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::segment::runs::{runs_newest_first, MetadataFamilyGroup, MetadataRunManifest};
use futures::{stream, StreamExt};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::RunTier;
use loonfs_types::format::manifest::{
    MetadataRunRef, MetadataSegmentRef, NamespaceManifestPayload,
};
use loonfs_types::{Checksum, NamespaceId, RunNo};
use std::collections::BTreeSet;

pub use loonfs_types::{InstallRefusal, InstallRefusedError};

/// Returns the refusal for `error`, an error of the publication of an
/// install's manifest, when the publication sent no put because the build's
/// oldest output is too old or a reader would refuse the candidate, and
/// returns any other error unchanged.
pub(crate) fn refusal_from_publication_error(error: CoreError) -> Result<InstallRefusal> {
    match error {
        CoreError::BuildOutputTooOld {
            oldest_written_at_ms,
            now_ms,
            ..
        } => Ok(InstallRefusal::OutputTooOld {
            oldest_written_at_ms,
            now_ms,
        }),
        CoreError::InvalidManifestCandidate { message, .. } => {
            Ok(InstallRefusal::InvalidManifest { message })
        }
        error => Err(error),
    }
}

/// Returns `invalid_request` when `object_keys`, the keys of the segments
/// that one list of a build result lists, has a key twice, which a result
/// that a build made never has.
pub(crate) fn validate_segments_listed_once(
    object_keys: impl IntoIterator<Item = String>,
) -> Result<()> {
    let mut listed = BTreeSet::new();
    for object_key in object_keys {
        if !listed.insert(object_key.clone()) {
            return Err(CoreError::InvalidBuild(format!(
                "it lists segment `{object_key}` twice"
            )));
        }
    }
    Ok(())
}

/// One output segment of a build result, as an install checks it with a
/// HEAD (see [`NamespaceStore::verify_build_outputs`]).
#[derive(Debug, Clone)]
pub(crate) struct BuildOutput {
    /// The namespace that the output's descriptor records as its owner.
    pub(crate) owner_namespace_id: NamespaceId,
    /// The key of the output's object, derived from its descriptor.
    pub(crate) object_key: String,
    /// The stored checksum that the output's descriptor records.
    pub(crate) checksum: Checksum,
}

/// A compaction unit's build result whose outputs one HEAD each found with
/// the checksums that their descriptors record, from
/// [`NamespaceStore::verify_build`].
///
/// An install takes only this value, so no install skips the HEADs.
#[derive(Debug, Clone)]
pub struct VerifiedCompactionBuild {
    build: CompactionBuild,
    /// The outputs' oldest provider timestamp, which the publication checks
    /// immediately before its put. An empty output adds no segment.
    added: AddedSegments,
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Checks the outputs of `build`, a build result of a compaction unit of
    /// this namespace, with one HEAD request each, before the unit's turn in
    /// the writer session's publication lane, and returns the result with
    /// the oldest provider timestamp among its outputs (see
    /// [`Self::verify_build_outputs`]). The call returns the refusal for the
    /// first output that fails a check.
    ///
    /// # Panics
    ///
    /// Panics if `build` planned from a manifest of another namespace, which
    /// a caller checks first with [`Build::ensure_for`](crate::Build::ensure_for).
    pub(crate) async fn verify_compaction_outputs(
        &self,
        build: CompactionBuild,
    ) -> Result<std::result::Result<VerifiedCompactionBuild, InstallRefusal>> {
        assert_eq!(
            build.planned_from.owner_namespace_id, self.namespace_id,
            "an install checks the outputs of a build of its own namespace"
        );
        let outputs = build
            .output_segments
            .iter()
            .map(|output| BuildOutput {
                owner_namespace_id: output.owner_namespace_id.clone(),
                object_key: metadata_segment_object_key(output),
                checksum: output.checksum.clone(),
            })
            .collect();
        match self.verify_build_outputs(outputs).await? {
            Ok(added) => Ok(Ok(VerifiedCompactionBuild { build, added })),
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// Checks `outputs`, the output segments of a build result of this
    /// namespace, with one HEAD request each, and returns how the
    /// publication that lists them dates them, by the oldest provider
    /// timestamp among them, or by the publication's clock when there are
    /// none.
    ///
    /// The call returns a refusal for an output whose descriptor records
    /// another namespace as its owner, before any request, and otherwise for
    /// the first response that shows an output missing, with a stored
    /// checksum that differs from its descriptor's, or without a
    /// modification time, and it stops there. The HEADs run
    /// [`STORE_READS_IN_FLIGHT`] at a time, and an empty list sends none.
    ///
    /// A collection may run between these HEADs and the put. That is safe
    /// because the publication refuses the put when the oldest output is
    /// more than
    /// [`MAX_BUILD_OUTPUT_AGE_MS`](crate::limits::MAX_BUILD_OUTPUT_AGE_MS)
    /// old by the writer's clock immediately before the put, and a
    /// collection deletes an unlisted segment only once its provider age
    /// reaches the grace window. When the provider applies the put, within
    /// its request bound, a collector whose clock differs from the writer's
    /// by at most the clock allowance finds an output that passed the check
    /// younger than the grace window, so no collection can have deleted the
    /// output before the manifest lists it.
    pub(crate) async fn verify_build_outputs(
        &self,
        outputs: Vec<BuildOutput>,
    ) -> Result<std::result::Result<AddedSegments, InstallRefusal>> {
        if let Some(output) = outputs
            .iter()
            .find(|output| output.owner_namespace_id != self.namespace_id)
        {
            return Ok(Err(InstallRefusal::OutputOfAnotherNamespace {
                object_key: output.object_key.clone(),
            }));
        }
        let empty = outputs.is_empty();
        let mut heads = stream::iter(
            outputs
                .into_iter()
                .map(|output| self.output_written_at_ms(output)),
        )
        .buffer_unordered(STORE_READS_IN_FLIGHT);
        let mut oldest_written_at_ms = u64::MAX;
        while let Some(head) = heads.next().await {
            match head? {
                Ok(written_at_ms) => oldest_written_at_ms = oldest_written_at_ms.min(written_at_ms),
                Err(refusal) => return Ok(Err(refusal)),
            }
        }
        drop(heads);
        // An empty list adds no segment, so the publication has nothing to date.
        Ok(Ok(if empty {
            AddedSegments::WrittenUnderClock
        } else {
            AddedSegments::Built {
                oldest_written_at_ms,
            }
        }))
    }

    /// Returns the provider timestamp of `output`, from one HEAD request, or
    /// the refusal for an output that the HEAD doesn't show as written with
    /// its descriptor's checksum and a modification time.
    async fn output_written_at_ms(
        &self,
        output: BuildOutput,
    ) -> Result<std::result::Result<u64, InstallRefusal>> {
        let BuildOutput {
            object_key,
            checksum,
            ..
        } = output;
        let head = self
            .store
            .head(&object_key)
            .await
            .map_err(|error| CoreError::store(&object_key, &error))?;
        let Some(head) = head else {
            return Ok(Err(InstallRefusal::OutputMissing { object_key }));
        };
        if head.checksum.as_ref() != Some(&checksum) {
            return Ok(Err(InstallRefusal::OutputChecksumMismatch { object_key }));
        }
        Ok(head
            .last_modified_at_ms
            .ok_or(InstallRefusal::OutputNoProviderTimestamp { object_key }))
    }

    /// Publishes the run that `verified`'s outputs make up in place of the
    /// build's input runs, as one item of a writer session's publication
    /// lane, whose turn is `turn` (see [`Self::publish_manifest_in_turn`]).
    ///
    /// The turn's basis, the session's newest published manifest, must still
    /// list the input runs with the segments that the build read, and its
    /// head must be at or above the head of the manifest that the build
    /// planned from: a result planned from a manifest with a higher head
    /// shows that another process published since, so the install puts
    /// nothing. A build that planned a base dropped rows that an older run's
    /// rows need, so the basis must not list a run of the group older than
    /// every input run; a correct builder's result meets one only at a
    /// session whose manifest is behind the manifest that the build planned
    /// from. The output is placed at the tier that the build planned: the
    /// group's base at the head of the manifest that the build planned from,
    /// or a delta at its newest input's sequence, and its run number is the
    /// basis's `next_run_no`. An empty output drops the inputs and adds no
    /// run, and the replacement keeps every other run of the basis. A basis
    /// that fails a check, an output that is too old immediately before the
    /// put, and a replacement that a reader would refuse publish nothing and
    /// return the refusal (see [`InstallRefusal`]). A refusal puts nothing,
    /// so its report's basis is `UnitBasis::Session`.
    pub(crate) async fn install_compaction_in_turn(
        &self,
        turn: LaneTurn<'_>,
        verified: &VerifiedCompactionBuild,
    ) -> Result<UnitReport<std::result::Result<Held<LoadedManifest>, InstallRefusal>>> {
        let publication = self.start_clock();
        let VerifiedCompactionBuild { build, added } = verified;
        let refused = |refusal| UnitReport {
            value: Err(refusal),
            basis: UnitBasis::Session,
        };
        let basis = turn.basis().manifest().payload();
        let runs = runs_newest_first(basis);
        if input_segments(&runs, build.group, &build.input_runs).as_ref()
            != Some(&build.input_segments)
        {
            return Ok(refused(InstallRefusal::InputsGone));
        }
        if build.planned_from.head_seq > basis.head_seq {
            return Ok(refused(InstallRefusal::PlannedAheadOfBasis {
                planned_head_seq: build.planned_from.head_seq,
                basis_head_seq: basis.head_seq,
            }));
        }
        // A base's build dropped rows that an older run's rows need, so its
        // output must not stand above an older run of the group. A correct
        // builder's result meets one only at a session whose manifest is
        // behind the manifest that the build planned from. `runs` is newest
        // first, so its last run with rows of the group is the oldest.
        if build.planned_tier == RunTier::Base
            && runs
                .iter()
                .rev()
                .find(|run| group_run_descriptors(run, build.group).next().is_some())
                .is_some_and(|oldest| !build.input_runs.contains(&oldest.run_no))
        {
            return Ok(refused(InstallRefusal::OlderRunBelowBase));
        }
        // The basis lists every input run, and a run keeps its sequence, so
        // a delta's sequence is the one that the build planned.
        let placement = compaction_placement(
            build.planned_tier,
            runs.iter()
                .filter(|run| build.input_runs.contains(&run.run_no))
                .map(|run| run.run_seq),
            build.planned_from.head_seq,
        );
        let manifest = self.replacement_manifest(basis, build, placement)?;
        match self
            .publish_manifest_in_turn(turn, manifest, *added, &publication)
            .await
        {
            Ok(manifest) => Ok(UnitReport::from_store(Ok(manifest))),
            Err(error) => Ok(refused(refusal_from_publication_error(error)?)),
        }
    }

    /// Returns the manifest that replaces `build`'s input runs in
    /// `previous` with the run that the build's outputs make up, at
    /// `placement` (see [`Self::install_compaction_in_turn`]).
    fn replacement_manifest(
        &self,
        previous: &NamespaceManifestPayload,
        build: &CompactionBuild,
        placement: CompactionPlacement,
    ) -> Result<NamespaceManifestPayload> {
        let input_segment_keys: BTreeSet<String> = build
            .input_segments
            .iter()
            .map(metadata_segment_object_key)
            .collect();
        let surviving = previous
            .runs
            .iter()
            .filter_map(|run| {
                let mut run = run.clone();
                run.segments.retain(|descriptor| {
                    !input_segment_keys.contains(&metadata_segment_object_key(descriptor))
                });
                (!run.segments.is_empty()).then_some(run)
            })
            .collect();
        build_replacement_manifest(
            &self.namespace_id,
            previous,
            surviving,
            ReplacementOutput {
                segments: build.output_segments.clone(),
                placement,
            },
        )
    }
}

/// The descriptors of `group`'s segments in `inputs`, runs that `runs`
/// lists, in the order of `inputs` and then of each run's descriptors, or
/// `None` when `runs` no longer lists one of those runs at all.
///
/// Segments are immutable and their IDs are generated, so two manifests
/// agreeing on these descriptors agree on every row the unit read. Runs the
/// manifest gained meanwhile are not in it (the unit never read them), and
/// they survive the publication untouched.
pub(crate) fn input_segments(
    runs: &[MetadataRunManifest],
    group: MetadataFamilyGroup,
    inputs: &[RunNo],
) -> Option<Vec<MetadataSegmentRef>> {
    let mut segments = Vec::new();
    for run_no in inputs {
        let run = runs.iter().find(|run| run.run_no == *run_no)?;
        segments.extend(group_run_descriptors(run, group).cloned());
    }
    Some(segments)
}

/// The object keys of the segments that [`input_segments`] returns, for a
/// test that compares them with a listing.
#[cfg(test)]
pub(crate) fn input_segment_keys(
    runs: &[MetadataRunManifest],
    group: MetadataFamilyGroup,
    inputs: &[RunNo],
) -> Option<BTreeSet<String>> {
    input_segments(runs, group, inputs)
        .map(|segments| segments.iter().map(metadata_segment_object_key).collect())
}

pub(super) struct ReplacementOutput {
    pub(super) segments: Vec<MetadataSegmentRef>,
    pub(super) placement: CompactionPlacement,
}

/// The surviving and new runs determine the base sequence and next run number.
///
/// The manifest copies its predecessor's retention floor, because only a fold
/// or a fork's active manifest changes the floor (format spec, "Advancing the
/// retention floor").
pub(super) fn build_replacement_manifest(
    namespace_id: &NamespaceId,
    previous: &NamespaceManifestPayload,
    surviving: Vec<MetadataRunRef>,
    output: ReplacementOutput,
) -> Result<NamespaceManifestPayload> {
    let next_run_no = if output.segments.is_empty() {
        previous.next_run_no
    } else {
        next_run_no_after(previous.next_run_no)?
    };
    let mut runs = surviving;
    if !output.segments.is_empty() {
        runs.push(MetadataRunRef {
            run_no: previous.next_run_no,
            run_seq: output.placement.output_seq(),
            tier: output.placement.output_tier(),
            segments: output.segments,
        });
    }
    Ok(NamespaceManifestPayload {
        namespace_id: namespace_id.clone(),
        next_run_no,
        ..previous
            .successor(runs)
            .map_err(|_| no_manifest_after(previous.manifest_no))?
    })
}
