//! A build result of either kind, a compaction unit's or an extension's, and
//! its install, which sends a HEAD of each output before the writer
//! session's publication lane and publishes in one turn of the lane (format
//! spec, "Streaming compaction").

use crate::commit::publication_lane::LaneTurn;
use crate::commit::unit_report::UnitReport;
use crate::compaction::plan::select_family_group;
use crate::compaction::publication::{InstallRefusal, VerifiedCompactionBuild};
use crate::compaction::CompactionBuild;
use crate::error::{CoreError, Result};
use crate::manifest::extension::{ExtensionBuild, VerifiedExtensionBuild};
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::segment::runs::runs_newest_first;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::NamespaceManifestPayload;
use loonfs_types::{InstallBuild, InstallJobOutcome, NamespaceId};

/// The result of a build, the work of a compaction unit or of an
/// extension's steps, which an install publishes.
///
/// A build reads the namespace as any reader does and publishes nothing, so
/// any process can build, and the namespace's writer installs the result.
/// The result is plain data and refers to no writer, so it can be sent to
/// another process, and a writer that claimed the namespace after the build
/// installs it under the same checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Build {
    /// A compaction unit's result (`metadata_compaction`).
    MetadataCompaction(CompactionBuild),
    /// An extension's result (`extension`), such as grep's.
    Extension(ExtensionBuild),
}

impl Build {
    /// Returns the reference of the manifest that the build planned from.
    pub fn planned_from(&self) -> &ManifestRef {
        match self {
            Self::MetadataCompaction(build) => build.planned_from(),
            Self::Extension(build) => build.planned_from(),
        }
    }

    /// Checks that this build planned from a manifest of `namespace_id`, the
    /// namespace that installs it, or returns `build_of_another_namespace`,
    /// which a caller returns before it claims anything.
    pub fn ensure_for(&self, namespace_id: &NamespaceId) -> Result<()> {
        let planned_namespace_id = &self.planned_from().owner_namespace_id;
        if planned_namespace_id == namespace_id {
            return Ok(());
        }
        Err(CoreError::BuildOfAnotherNamespace {
            namespace_id: namespace_id.clone(),
            planned_namespace_id: planned_namespace_id.clone(),
        })
    }
}

impl Build {
    /// Returns the build result that `request`, an `install` job's build
    /// result, records, or `invalid_request` for a compaction unit's result
    /// without an input run or an input segment, for a result that lists a
    /// run twice or a segment twice among its inputs or the segments that it
    /// adds, and for an extension's result whose state has
    /// a member of the entry's own (see [`CompactionBuild::from_parts`] and
    /// [`ExtensionBuild::from_parts`]).
    pub fn from_request(request: InstallBuild) -> Result<Self> {
        Ok(match request {
            InstallBuild::MetadataCompaction {
                planned_from,
                group,
                planned_tier,
                input_runs,
                input_segments,
                output_segments,
            } => Self::MetadataCompaction(CompactionBuild::from_parts(
                planned_from,
                group,
                planned_tier,
                input_runs,
                input_segments,
                output_segments,
            )?),
            InstallBuild::Extension {
                planned_from,
                name,
                started_from_change_no,
                version,
                state,
                runs,
            } => Self::Extension(ExtensionBuild::from_parts(
                planned_from,
                name,
                started_from_change_no,
                version,
                state,
                runs,
            )?),
        })
    }
}

impl From<&Build> for InstallBuild {
    /// Returns `build` as an `install` job's build result, with no loss.
    fn from(build: &Build) -> Self {
        match build {
            Build::MetadataCompaction(build) => Self::MetadataCompaction {
                planned_from: build.planned_from().clone(),
                group: build.group(),
                planned_tier: build.planned_tier(),
                input_runs: build.input_runs().to_vec(),
                input_segments: build.input_segments().to_vec(),
                output_segments: build.output_segments().to_vec(),
            },
            Build::Extension(build) => Self::Extension {
                planned_from: build.planned_from().clone(),
                name: build.name().clone(),
                started_from_change_no: build.started_from(),
                version: build.version(),
                state: build.state().clone(),
                runs: build.runs().to_vec(),
            },
        }
    }
}

impl From<InstallOutcome> for InstallJobOutcome {
    /// Returns `outcome` as an `install` job reports it.
    fn from(outcome: InstallOutcome) -> Self {
        match outcome {
            InstallOutcome::Installed {
                manifest,
                compaction_due,
            } => Self::Installed {
                manifest_no: manifest.manifest_no,
                compaction_due,
            },
            InstallOutcome::Refused(reason) => Self::Refused { reason },
        }
    }
}

/// A build result whose outputs one HEAD each found with the checksums that
/// their descriptors record, from [`NamespaceStore::verify_build`].
///
/// An install takes only this value, so no install skips the HEADs.
#[derive(Debug, Clone)]
pub enum VerifiedBuild {
    MetadataCompaction(VerifiedCompactionBuild),
    Extension(VerifiedExtensionBuild),
}

/// How the install of a build result ended, as plain data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InstallOutcome {
    /// The install published `manifest`, the manifest after the writer
    /// session's newest published manifest.
    Installed {
        /// The reference of the published manifest.
        manifest: ManifestRef,
        /// Whether a compaction unit is due on the published manifest under
        /// the namespace's run policy, from its descriptors without a
        /// request, as the due report's `compaction_due` records it. A caller
        /// that builds compaction units builds again while it is `true`.
        compaction_due: bool,
    },
    /// The install published nothing, for the reason that the refusal
    /// records. Nothing references the build's outputs, so a collection
    /// deletes them by age, and the build's caller plans again from its
    /// current manifest.
    Refused(InstallRefusal),
}

/// How the turn of an install in a writer session's publication lane ended,
/// with the published manifest, which the session that published it keeps.
#[derive(Debug, Clone)]
pub enum InstallTurnOutcome {
    /// The install published `manifest`.
    Published {
        manifest: Held<LoadedManifest>,
        /// Whether a compaction unit is due on `manifest` (see
        /// [`InstallOutcome::Installed`]).
        compaction_due: bool,
    },
    /// The install published nothing, for the reason that the refusal
    /// records.
    Refused(InstallRefusal),
}

impl InstallTurnOutcome {
    /// Returns this outcome as plain data.
    pub fn outcome(&self) -> InstallOutcome {
        match self {
            Self::Published {
                manifest,
                compaction_due,
            } => InstallOutcome::Installed {
                manifest: manifest.manifest().manifest(),
                compaction_due: *compaction_due,
            },
            Self::Refused(refusal) => InstallOutcome::Refused(refusal.clone()),
        }
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Checks that `build` is a build result of this namespace and checks its
    /// outputs with one HEAD request each, before the install's turn in the
    /// writer session's publication lane, and returns the result with the
    /// oldest provider timestamp among its outputs, or the refusal for the
    /// first output that fails a check (see [`InstallRefusal`]). A
    /// compaction unit's outputs are its output segments, and an extension's
    /// are the segments that its change adds (see [`ExtensionBuild`]).
    ///
    /// A build planned from another namespace's manifest returns
    /// `invalid_request` before any request (see [`Build::ensure_for`]), so
    /// a caller that verifies first claims nothing for it.
    pub async fn verify_build(
        &self,
        build: Build,
    ) -> Result<std::result::Result<VerifiedBuild, InstallRefusal>> {
        build.ensure_for(&self.namespace_id)?;
        Ok(match build {
            Build::MetadataCompaction(build) => self
                .verify_compaction_outputs(build)
                .await?
                .map(VerifiedBuild::MetadataCompaction),
            Build::Extension(build) => self
                .verify_extension_outputs(build)
                .await?
                .map(VerifiedBuild::Extension),
        })
    }

    /// Installs `verified` as one item of a writer session's publication
    /// lane, whose turn is `turn`, over the turn's basis, the session's
    /// newest published manifest.
    ///
    /// The install checks the result's inputs against the basis, publishes
    /// the replacement manifest with one put, and refuses the result when
    /// its inputs are gone, when its outputs are too old immediately before
    /// the put, or when a reader would refuse the replacement (see
    /// [`InstallRefusal`]). A compaction unit's result is refused too when
    /// it planned from a manifest whose head is above the basis's. A refusal
    /// puts nothing, so its report's basis is `UnitBasis::Session`. An
    /// install that publishes reports whether a compaction unit is due on
    /// the published manifest, from its descriptors without a request.
    pub async fn install_in_turn(
        &self,
        turn: LaneTurn<'_>,
        verified: &VerifiedBuild,
    ) -> Result<UnitReport<InstallTurnOutcome>> {
        let installed = match verified {
            VerifiedBuild::MetadataCompaction(verified) => {
                self.install_compaction_in_turn(turn, verified).await?
            }
            VerifiedBuild::Extension(verified) => {
                self.install_extension_in_turn(turn, verified).await?
            }
        };
        let value = match installed.value {
            Ok(manifest) => InstallTurnOutcome::Published {
                compaction_due: self.compaction_due(manifest.manifest().payload()),
                manifest,
            },
            Err(refusal) => InstallTurnOutcome::Refused(refusal),
        };
        Ok(UnitReport {
            value,
            basis: installed.basis,
        })
    }

    /// Returns whether `manifest` has a compaction unit due under the
    /// namespace's run policy.
    fn compaction_due(&self, manifest: &NamespaceManifestPayload) -> bool {
        select_family_group(&runs_newest_first(manifest), manifest, self.run_policy).is_some()
    }
}
