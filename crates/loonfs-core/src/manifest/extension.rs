//! An extension's publications: the manifest that an extension's change
//! builds on, the build result that the change makes, and its install, which
//! publishes the next manifest with the change.

use crate::commit::publication_lane::LaneTurn;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::compaction::publication::{BuildOutput, InstallRefusal};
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
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::{
    ExtensionEntry, ExtensionSegmentRef, NamespaceManifestPayload,
};
use loonfs_types::{ExtensionName, NamespaceId};
use std::collections::BTreeMap;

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

/// The result of an extension's build, the change from the entry that the
/// build started from to a new entry, which an install publishes (see
/// [`NamespaceStore::verify_extension_outputs`]).
///
/// It records the manifest that the build planned from, the extension's
/// name, the entry that the build started from, and the new entry. Its
/// outputs are the segments that the new entry lists with a descriptor that
/// the starting entry doesn't list. It records no clock, because the install dates the outputs by their
/// provider timestamps.
#[derive(Debug, Clone)]
pub struct ExtensionBuild {
    planned_from: ManifestRef,
    name: ExtensionName,
    /// The entry of `name` in the manifest that the build planned from, or
    /// `None` when that manifest has none.
    started_from: Option<ExtensionEntry>,
    entry: ExtensionEntry,
}

impl ExtensionBuild {
    /// Returns the result of a build that planned from `basis` and changes
    /// the entry of extension `name` to `entry`.
    pub fn new(basis: &ExtensionBasis, name: ExtensionName, entry: ExtensionEntry) -> Self {
        Self {
            planned_from: basis.basis.manifest().manifest(),
            started_from: basis.find_entry(&name).cloned(),
            name,
            entry,
        }
    }

    /// Checks that this build planned from a manifest of `namespace_id`, the
    /// namespace that installs it, or returns `invalid_extension_basis`,
    /// which a caller returns before it claims anything.
    pub fn ensure_for(&self, namespace_id: &NamespaceId) -> Result<()> {
        let basis_namespace_id = &self.planned_from.owner_namespace_id;
        if basis_namespace_id == namespace_id {
            return Ok(());
        }
        Err(CoreError::InvalidExtensionBasis {
            namespace_id: namespace_id.clone(),
            basis_namespace_id: basis_namespace_id.clone(),
        })
    }

    /// Returns the build's outputs, the segments of the new entry whose
    /// descriptors the entry that the build started from doesn't list.
    ///
    /// A segment that the starting entry lists with an equal descriptor is
    /// listed by the manifest that the install publishes over, because the
    /// install's input check finds the starting entry there, so no
    /// collection can delete it before the install's manifest lists it. A
    /// segment that the starting entry lists with another descriptor, such
    /// as another checksum, is an output, so its HEAD checks the descriptor.
    fn outputs(&self) -> Vec<BuildOutput> {
        let started_from: BTreeMap<String, &ExtensionSegmentRef> = self
            .started_from
            .iter()
            .flat_map(ExtensionEntry::segments)
            .map(|segment| (extension_segment_object_key(&self.name, segment), segment))
            .collect();
        self.entry
            .segments()
            .filter(|segment| {
                started_from
                    .get(&extension_segment_object_key(&self.name, segment))
                    .copied()
                    != Some(segment)
            })
            .map(|segment| self.output(segment))
            .collect()
    }

    /// Returns `segment`, a segment of the new entry, as an output that the
    /// install checks.
    fn output(&self, segment: &ExtensionSegmentRef) -> BuildOutput {
        BuildOutput {
            owner_namespace_id: segment.owner_namespace_id.clone(),
            object_key: extension_segment_object_key(&self.name, segment),
            checksum: segment.checksum.clone(),
        }
    }
}

/// An extension's build result whose outputs one HEAD each found with the
/// checksums that their descriptors record, from
/// [`NamespaceStore::verify_extension_outputs`].
///
/// An install takes only this value, so no install skips the HEADs.
#[derive(Debug, Clone)]
pub struct VerifiedExtensionBuild {
    build: ExtensionBuild,
    /// The outputs' oldest provider timestamp, which the publication checks
    /// immediately before its put. A change without a new segment adds none.
    added: AddedSegments,
}

/// How an extension's install ended.
#[derive(Debug, Clone)]
pub enum ExtensionPublication {
    /// The change is in the manifest after the session's newest published
    /// manifest.
    Published {
        /// The basis that the next change builds on: the published manifest,
        /// loaded now.
        basis: ExtensionBasis,
    },
    /// The install published nothing, for the reason that the refusal
    /// records, such as a newer change that replaced the entry that the
    /// build started from. Nothing references the build's new segments, so
    /// a collection deletes them by age, and the next change loads the
    /// current manifest.
    Refused(InstallRefusal),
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
    /// The outputs are the segments that the new entry lists with a
    /// descriptor that the entry that the build started from doesn't list
    /// (see [`ExtensionBuild`]), so a change that adds no segment,
    /// such as an enable or a disable, sends no request. The call returns
    /// `Refused` for the first output that fails a check.
    ///
    /// # Panics
    ///
    /// Panics if `build` planned from a manifest of another namespace, which
    /// a caller checks first with [`ExtensionBuild::ensure_for`].
    pub async fn verify_extension_outputs(
        &self,
        build: ExtensionBuild,
    ) -> Result<std::result::Result<VerifiedExtensionBuild, ExtensionPublication>> {
        assert_eq!(
            build.planned_from.owner_namespace_id, self.namespace_id,
            "an extension installs the change that it built for its own namespace"
        );
        match self.verify_build_outputs(build.outputs()).await? {
            Ok(added) => Ok(Ok(VerifiedExtensionBuild { build, added })),
            Err(refusal) => Ok(Err(self.extension_refused(&build.name, refusal))),
        }
    }

    /// Publishes `verified`'s change to the entry of its extension as one
    /// item of a writer session's publication lane, whose turn is `turn`, in
    /// the manifest after the turn's basis, the session's newest published
    /// manifest (see [`Self::publish_manifest_in_turn`]).
    ///
    /// The manifest lists the build's new entry as the extension's entry,
    /// with every other field from the turn's basis. When the basis's entry
    /// isn't the entry that the build started from (both can be absent), a
    /// newer change replaced it, such as when the index was disabled through
    /// the same writer session, and the install is refused with
    /// `InputsGone` (format spec, "Extensions"). An output that is too old
    /// immediately before the put, and a manifest that a reader would
    /// refuse, such as one whose entry lists a segment twice, are refused
    /// too (see [`InstallRefusal`]). A refused install puts nothing, so its
    /// report's basis is `UnitBasis::Session` with the turn's writer epoch.
    /// The put doesn't wait for the session's commits, and it records the
    /// published manifest as the session's newest published manifest, as a
    /// fold does.
    pub async fn install_extension_in_turn(
        &self,
        turn: LaneTurn<'_>,
        verified: &VerifiedExtensionBuild,
    ) -> Result<UnitReport<ExtensionPublication>> {
        let publication = self.start_clock();
        let VerifiedExtensionBuild { build, added } = verified;
        let writer_epoch = turn.writer_epoch();
        let refused = |refusal| UnitReport {
            value: self.extension_refused(&build.name, refusal),
            basis: UnitBasis::Session { writer_epoch },
        };
        let mut payload = turn.basis().manifest().payload().clone();
        if payload.extensions.get(&build.name) != build.started_from.as_ref() {
            return Ok(refused(InstallRefusal::InputsGone));
        }
        payload
            .extensions
            .insert(build.name.clone(), build.entry.clone());
        match self
            .publish_manifest_in_turn(turn, payload, *added, &publication)
            .await
        {
            Ok(published) => Ok(UnitReport::from_store(ExtensionPublication::Published {
                basis: ExtensionBasis {
                    basis: published,
                    loaded: publication.observe(),
                },
            })),
            Err(error) => Ok(refused(InstallRefusal::from_publication_error(error)?)),
        }
    }

    /// Returns the outcome of an install of extension `name`'s change that
    /// `refusal` refused, after logging it.
    fn extension_refused(
        &self,
        name: &ExtensionName,
        refusal: InstallRefusal,
    ) -> ExtensionPublication {
        tracing::info!(
            namespace_id = self.namespace_id.as_str(),
            extension = name.as_str(),
            ?refusal,
            "extension install refused"
        );
        ExtensionPublication::Refused(refusal)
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
