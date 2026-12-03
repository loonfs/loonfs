//! An extension's publications: the manifest that an extension's change
//! builds on, the build result that lists the change against the change
//! number of the entry that it started from, and its install, which
//! publishes the next manifest with the change.

use crate::commit::publication_lane::LaneTurn;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::compaction::publication::{refusal_from_publication_error, BuildOutput, InstallRefusal};
use crate::engine::{NamespaceEngine, RuntimeReadContext};
use crate::error::{CoreError, Result};
use crate::manifest::publish::AddedSegments;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::publish::WriterPosition;
use crate::time::Observation;
use loonfs_objectstore::keys::extension_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::build_result::{ExtensionRunChange, ExtensionSegmentChange};
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::{
    ExtensionEntry, ExtensionRunRef, ExtensionSegmentRef, NamespaceManifestPayload,
    EXTENSION_ENTRY_MEMBERS,
};
use loonfs_types::{ExtensionChangeNo, ExtensionName, ExtensionSegmentId, RunNo};
use std::collections::{BTreeMap, BTreeSet};

/// The manifest that an extension's change builds on, and when it was
/// loaded.
#[derive(Debug, Clone)]
pub struct ExtensionBasis {
    basis: Held<LoadedManifest>,
    loaded: Observation,
}

impl ExtensionBasis {
    /// Returns the manifest that the change builds on.
    pub fn manifest(&self) -> &NamespaceManifestPayload {
        self.basis.manifest().payload()
    }

    /// Returns the entry of extension `name` in the manifest, or `None` when
    /// the manifest has none.
    pub fn find_entry(&self, name: &ExtensionName) -> Option<&ExtensionEntry> {
        self.manifest().extensions.get(name)
    }

    /// Returns how long ago this basis was loaded, by the monotonic timer.
    pub fn elapsed_ms(&self) -> u64 {
        self.loaded.age_ms()
    }
}

/// The change number of an extension's first entry, which an install of a
/// change that started from no entry publishes.
const FIRST_CHANGE_NO: ExtensionChangeNo = ExtensionChangeNo(1);

/// The result of an extension's build, the change of the extension's entry
/// that an install publishes (see [`Build`](crate::Build)).
///
/// It records the manifest that the build planned from, the extension's
/// name, the change number of the entry that the build started from, and
/// the entry after the change without its change number: its version, its
/// state (the members that only the extension interprets), and its runs in
/// the extension's list order. A run that the starting entry lists unchanged
/// is kept by its number, and any other run is listed segment by segment,
/// each segment kept by its ID from the starting entry's run of the same
/// number or added with its whole descriptor. A run of the starting entry
/// that the result doesn't mention is removed. So the result grows with the
/// segments that the change adds and the runs that it touches, not with the
/// entry, and the starting entry and the result determine the entry after
/// the change. A run that the change touches still lists the ID of every
/// segment that it keeps, about 60 bytes each as JSON, so a change to one run
/// of about 34,000 segments is over the `install` job's 2 MiB body limit even
/// when it adds one segment.
///
/// Its outputs are its added segments, so the HEADs that check them need no
/// manifest. It records no clock, because the install dates the outputs by
/// their provider timestamps. It is plain data, so a process other than the
/// writer can build it and send it to the writer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtensionBuild {
    planned_from: ManifestRef,
    name: ExtensionName,
    /// The change number of the entry of `name` in the manifest that the
    /// build planned from, or `None` when that manifest has none.
    started_from_change_no: Option<ExtensionChangeNo>,
    format_version: u32,
    state: serde_json::Map<String, serde_json::Value>,
    runs: Vec<ExtensionRunChange>,
}

impl ExtensionBuild {
    /// Returns the result of a build that planned from `basis` and changes
    /// the entry of extension `name` to the entry with `version`, `runs` and
    /// `state`, which keeps each run that the basis's entry lists unchanged
    /// by its number, and in every other run, keeps each segment that the
    /// basis's run of the same number lists with an equal descriptor by its
    /// ID and adds the others.
    ///
    /// # Panics
    ///
    /// Panics if `runs` has two runs with one number or a segment twice, or
    /// if `state` has a member listed in [`EXTENSION_ENTRY_MEMBERS`], because
    /// an extension's change never makes such an entry.
    pub fn new(
        basis: &ExtensionBasis,
        name: ExtensionName,
        format_version: u32,
        runs: Vec<ExtensionRunRef>,
        state: serde_json::Map<String, serde_json::Value>,
    ) -> Self {
        let starting = basis.find_entry(&name);
        let starting_runs = runs_by_number(starting);
        let runs = runs
            .into_iter()
            .map(|run| {
                let started = starting_runs.get(&run.run_no).copied();
                if started == Some(&run) {
                    return ExtensionRunChange::Kept { run_no: run.run_no };
                }
                let started_segments = segments_by_id(started);
                let segments = run
                    .segments
                    .into_iter()
                    .map(|segment| {
                        if started_segments
                            .get(&segment.segment_id)
                            .is_some_and(|started| **started == segment)
                        {
                            ExtensionSegmentChange::Kept {
                                segment_id: segment.segment_id,
                            }
                        } else {
                            ExtensionSegmentChange::Added(segment)
                        }
                    })
                    .collect();
                ExtensionRunChange::Listed {
                    run_no: run.run_no,
                    level: run.level,
                    segments,
                }
            })
            .collect();
        let build = Self {
            planned_from: basis.basis.manifest().manifest(),
            started_from_change_no: starting.map(|entry| entry.change_no),
            name,
            format_version,
            state,
            runs,
        };
        build.validate().expect(
            "an extension's change should list each run and segment once, with only its own state members",
        );
        build
    }

    /// Returns the result of a build that planned from the manifest that
    /// `planned_from` refers to and changes the entry of extension `name`
    /// whose change number is `started_from_change_no` (`None` when that manifest has
    /// no entry) to the entry with `version`, `state` and `runs`, as a
    /// process that receives a result from another process decodes it.
    ///
    /// A result whose runs repeat a run number or a segment ID, and
    /// one whose state has a member listed in [`EXTENSION_ENTRY_MEMBERS`],
    /// return `invalid_request`, before an install sends a HEAD. Every other
    /// check of the result is its install's, which refuses a result whose
    /// starting entry, kept runs or kept segments are gone, or whose outputs
    /// or entry fail a check.
    pub fn from_parts(
        planned_from: ManifestRef,
        name: ExtensionName,
        started_from_change_no: Option<ExtensionChangeNo>,
        format_version: u32,
        state: serde_json::Map<String, serde_json::Value>,
        runs: Vec<ExtensionRunChange>,
    ) -> Result<Self> {
        let build = Self {
            planned_from,
            name,
            started_from_change_no,
            format_version,
            state,
            runs,
        };
        build.validate()?;
        Ok(build)
    }

    /// Checks that the entry after the change has no two runs with one
    /// number, that its listed runs list each segment ID once, kept or
    /// added, and that the state has none of the entry's own members.
    fn validate(&self) -> Result<()> {
        if let Some(member) = EXTENSION_ENTRY_MEMBERS
            .iter()
            .find(|member| self.state.contains_key(**member))
        {
            return Err(CoreError::InvalidBuild(format!(
                "an extension's state has the entry's own member `{member}`"
            )));
        }
        let mut run_nos = BTreeSet::new();
        if let Some(run) = self.runs.iter().find(|run| !run_nos.insert(run.run_no())) {
            return Err(CoreError::InvalidBuild(format!(
                "it lists run `{}` twice",
                run.run_no()
            )));
        }
        let mut segment_ids = BTreeSet::new();
        if let Some(segment_id) = self
            .listed_segment_ids()
            .find(|segment_id| !segment_ids.insert(*segment_id))
        {
            return Err(CoreError::InvalidBuild(format!(
                "an extension's result lists segment `{segment_id}` twice"
            )));
        }
        Ok(())
    }

    /// Returns the IDs of the segments of the listed runs, kept and added.
    fn listed_segment_ids(&self) -> impl Iterator<Item = &ExtensionSegmentId> {
        self.runs
            .iter()
            .flat_map(|run| match run {
                ExtensionRunChange::Kept { .. } => &[][..],
                ExtensionRunChange::Listed { segments, .. } => segments.as_slice(),
            })
            .map(|segment| match segment {
                ExtensionSegmentChange::Kept { segment_id } => segment_id,
                ExtensionSegmentChange::Added(segment) => &segment.segment_id,
            })
    }

    /// Returns the reference of the manifest that the build planned from.
    pub fn planned_from(&self) -> &ManifestRef {
        &self.planned_from
    }

    /// Returns the extension's name.
    pub fn name(&self) -> &ExtensionName {
        &self.name
    }

    /// Returns the change number of the entry that the build started from,
    /// or `None` when the manifest that it planned from has no entry.
    pub fn started_from_change_no(&self) -> Option<ExtensionChangeNo> {
        self.started_from_change_no
    }

    /// Returns the version of the entry after the change.
    pub fn format_version(&self) -> u32 {
        self.format_version
    }

    /// Returns the members of the entry after the change that only the
    /// extension interprets.
    pub fn state(&self) -> &serde_json::Map<String, serde_json::Value> {
        &self.state
    }

    /// Returns the runs of the entry after the change, in list order, each
    /// kept or listed segment by segment.
    pub fn runs(&self) -> &[ExtensionRunChange] {
        &self.runs
    }

    /// Returns the segments that the change adds, the build's outputs.
    fn added_segments(&self) -> impl Iterator<Item = &ExtensionSegmentRef> {
        self.runs
            .iter()
            .flat_map(|run| match run {
                ExtensionRunChange::Kept { .. } => &[][..],
                ExtensionRunChange::Listed { segments, .. } => segments.as_slice(),
            })
            .filter_map(|segment| match segment {
                ExtensionSegmentChange::Kept { .. } => None,
                ExtensionSegmentChange::Added(segment) => Some(segment),
            })
    }

    /// Returns the build's outputs, its added segments, as the install
    /// checks them.
    ///
    /// A kept segment needs no HEAD, because the install's input check finds
    /// it in the manifest that the install publishes over, so no collection
    /// can delete it before the install's manifest lists it.
    fn outputs(&self) -> Vec<BuildOutput> {
        self.added_segments()
            .map(|segment| BuildOutput {
                owner_namespace_id: segment.owner_namespace_id.clone(),
                object_key: extension_segment_object_key(&self.name, segment),
                checksum: segment.checksum.clone(),
            })
            .collect()
    }

    /// Returns the entry after this change of `current`, the extension's
    /// entry in a manifest of the namespace (`None` when it has none), with
    /// the next change number, or `None` when the change doesn't apply to
    /// `current`: `current` doesn't have the change number that the build
    /// started from (or has an entry when the build started from none), or
    /// doesn't list a run or a segment that the change keeps.
    ///
    /// The install publishes this entry, and a host that checks an
    /// extension's rules on a result from another process checks this
    /// entry too. A build from `current` never keeps a run or a segment
    /// that `current` doesn't list, so only another entry or a malformed
    /// result makes the change not apply, and its install is refused as
    /// one whose inputs are gone.
    pub fn entry_after(&self, current: Option<&ExtensionEntry>) -> Result<Option<ExtensionEntry>> {
        if current.map(|entry| entry.change_no) != self.started_from_change_no {
            return Ok(None);
        }
        let starting = current;
        let change_no = match starting {
            None => FIRST_CHANGE_NO,
            Some(starting) => starting.change_no.successor().map_err(|_| {
                CoreError::NamespaceCorrupt(format!(
                    "extension `{}` has change number {}, the largest change number, so no \
                     change can follow it",
                    self.name, starting.change_no
                ))
            })?,
        };
        let starting_runs = runs_by_number(starting);
        let mut runs = Vec::with_capacity(self.runs.len());
        for run in &self.runs {
            match run {
                ExtensionRunChange::Kept { run_no } => match starting_runs.get(run_no) {
                    Some(kept) => runs.push((*kept).clone()),
                    None => return Ok(None),
                },
                ExtensionRunChange::Listed {
                    run_no,
                    level,
                    segments,
                } => {
                    let started_segments = segments_by_id(starting_runs.get(run_no).copied());
                    let mut listed = Vec::with_capacity(segments.len());
                    for segment in segments {
                        let segment = match segment {
                            ExtensionSegmentChange::Kept { segment_id } => {
                                started_segments.get(segment_id).copied()
                            }
                            ExtensionSegmentChange::Added(segment) => Some(segment),
                        };
                        let Some(segment) = segment else {
                            return Ok(None);
                        };
                        listed.push(segment.clone());
                    }
                    runs.push(ExtensionRunRef {
                        run_no: *run_no,
                        level: *level,
                        segments: listed,
                    });
                }
            }
        }
        Ok(Some(ExtensionEntry::new(
            self.format_version,
            change_no,
            runs,
            self.state.clone(),
        )))
    }
}

/// Returns the runs of `entry` by their numbers, or no runs when there is no
/// entry.
fn runs_by_number(entry: Option<&ExtensionEntry>) -> BTreeMap<RunNo, &ExtensionRunRef> {
    entry
        .into_iter()
        .flat_map(|entry| &entry.runs)
        .map(|run| (run.run_no, run))
        .collect()
}

/// Returns the segments of `run` by their IDs, or no segments when there is
/// no run.
///
/// A change of a run looks up each segment that it keeps here, so the work
/// of a changed run grows with the run's length and not with its square. An
/// install does that work in its turn of the publication lane, where the
/// session's other publications wait for it.
fn segments_by_id(
    run: Option<&ExtensionRunRef>,
) -> BTreeMap<&ExtensionSegmentId, &ExtensionSegmentRef> {
    run.into_iter()
        .flat_map(|run| &run.segments)
        .map(|segment| (&segment.segment_id, segment))
        .collect()
}

/// An extension's build result whose outputs one HEAD each found with the
/// checksums that their descriptors record, from
/// [`NamespaceStore::verify_build`].
///
/// An install takes only this value, so no install skips the HEADs.
#[derive(Debug, Clone)]
pub struct VerifiedExtensionBuild {
    build: ExtensionBuild,
    /// The outputs' oldest provider timestamp, which the publication checks
    /// immediately before its put. A change without a new segment adds none.
    added: AddedSegments,
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Loads the namespace's current manifest as the basis of an extension's
    /// change.
    pub async fn load_extension_basis(&self) -> Result<ExtensionBasis> {
        let loaded = self.namespace.start_clock().observe();
        let basis = self.namespace.load_live_basis(loaded.clone()).await?;
        Ok(ExtensionBasis { basis, loaded })
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Loads the manifest of `position`, a writer session's position, as the
    /// basis of an extension's change that the session installs. Returns
    /// `head_moved` when the manifest is missing from the store and at or
    /// below the manifest boundary (see [`Self::load_publication_basis`]).
    pub async fn load_position_extension_basis(
        &self,
        position: &WriterPosition,
    ) -> Result<ExtensionBasis> {
        let loaded = self.start_clock().observe();
        let basis = self.load_publication_basis(position).await?;
        Ok(ExtensionBasis { basis, loaded })
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Checks the outputs of `build`, an extension's build result of this
    /// namespace, with one HEAD request each, before the install's turn in
    /// the writer session's publication lane, and returns the result with
    /// the oldest provider timestamp among its outputs (see
    /// [`Self::verify_build_outputs`]).
    ///
    /// The outputs are the segments that the change adds (see
    /// [`ExtensionBuild`]), so a change that adds no segment, such as an
    /// enable or a disable, sends no request, in any session. The call
    /// returns the refusal for the first output that fails a check.
    ///
    /// # Panics
    ///
    /// Panics if `build` planned from a manifest of another namespace, which
    /// a caller checks first with [`Build::ensure_for`](crate::Build::ensure_for).
    pub(crate) async fn verify_extension_outputs(
        &self,
        build: ExtensionBuild,
    ) -> Result<std::result::Result<VerifiedExtensionBuild, InstallRefusal>> {
        assert_eq!(
            build.planned_from.owner_namespace_id, self.namespace_id,
            "an extension installs the change that it built for its own namespace"
        );
        match self.verify_build_outputs(build.outputs()).await? {
            Ok(added) => Ok(Ok(VerifiedExtensionBuild { build, added })),
            Err(refusal) => Ok(Err(refusal)),
        }
    }

    /// Publishes `verified`'s change of the entry of its extension as one
    /// item of a writer session's publication lane, whose turn is `turn`, in
    /// the manifest after the turn's basis, the session's newest published
    /// manifest (see [`Self::publish_manifest_in_turn`]).
    ///
    /// The basis's entry must have the change number that the build started
    /// from (or neither has an entry), and it must list every run and every
    /// segment that the change keeps. Otherwise a newer change replaced the entry, such as
    /// when the index was disabled through the same writer session, or the
    /// result is malformed, and the install is refused with `InputsGone`
    /// (format spec, "Extensions"). The manifest lists the entry after the
    /// change, with the next change number, and every other field from the
    /// basis. An output that is too old immediately before the put, and a
    /// manifest that a reader would refuse, are refused too (see
    /// [`InstallRefusal`]). A refused install puts nothing, so its report's
    /// basis is `UnitBasis::Session`. The put doesn't wait for the session's
    /// commits, and it records the published manifest as the session's
    /// newest published manifest, as a fold does.
    pub(crate) async fn install_extension_in_turn(
        &self,
        turn: LaneTurn<'_>,
        verified: &VerifiedExtensionBuild,
    ) -> Result<UnitReport<std::result::Result<Held<LoadedManifest>, InstallRefusal>>> {
        let publication = self.start_clock();
        let VerifiedExtensionBuild { build, added } = verified;
        let refused = |refusal| UnitReport {
            value: Err(refusal),
            basis: UnitBasis::Session,
        };
        let mut payload = turn.basis().manifest().payload().clone();
        let Some(entry) = build.entry_after(payload.extensions.get(&build.name))? else {
            return Ok(refused(InstallRefusal::InputsGone));
        };
        payload.extensions.insert(build.name.clone(), entry);
        match self
            .publish_manifest_in_turn(turn, payload, *added, &publication)
            .await
        {
            Ok(published) => Ok(UnitReport::from_store(Ok(published))),
            Err(error) => Ok(refused(refusal_from_publication_error(error)?)),
        }
    }
}

impl<S: ObjectStore, M> NamespaceEngine<S, M> {
    /// Returns the entry of extension `name` in the manifest that
    /// `context`'s reads start from, or `None` when that manifest has none.
    pub async fn find_extension_entry(
        &self,
        context: &RuntimeReadContext,
        name: &ExtensionName,
    ) -> Result<Option<ExtensionEntry>> {
        let decoded = self.namespace.load_context_manifest(context).await?;
        Ok(decoded.manifest.payload().extensions.get(name).cloned())
    }
}
