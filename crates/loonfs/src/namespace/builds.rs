//! The build of a compaction unit through a read-only handle, and the
//! install of a build result of either kind through the namespace's writer
//! session, which together let a process other than the writer build.
//!
//! A process that builds (a "builder") reads the namespace as any reader
//! does, writes output segments that no manifest lists, and publishes
//! nothing, so it needs no writer session. The namespace's writer installs
//! the result. A builder in another process writes the result to the
//! namespace's store as a build result object, and the writer's process
//! reads the object by its ID. See [Building outside the
//! writer](https://github.com/loonfs/loonfs/blob/main/docs/design/one-writer-per-namespace.md#building-outside-the-writer).

use crate::trace::{self, operation_span};
use crate::{Error, MaintenanceCancellation, Namespace, ReadOnly, Result, Writable};
use loonfs_core::OwnedBudgetPermit;
use loonfs_core::{
    Build, CompactionBuildOutcome, CompactionUnitOutcome, InstallOutcome, NamespaceReaderEngine,
};
use loonfs_types::BuildId;
use std::fmt;

/// The compaction permit that [`Namespace::get_build`] took before it read a
/// build result. The caller keeps it until the result's install returns, and
/// dropping it returns the permit.
#[must_use = "dropping the permit lets another install read its result"]
pub struct BuildPermit {
    _permit: OwnedBudgetPermit,
}

impl fmt::Debug for BuildPermit {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BuildPermit")
            .finish_non_exhaustive()
    }
}

impl Namespace<ReadOnly> {
    /// Builds one metadata compaction unit of the namespace from its current
    /// manifest, and returns the build result, or `None` when no unit is
    /// due on that manifest.
    ///
    /// The build loads the namespace's current manifest with a read permit,
    /// as a read does, plans the unit with the planner that the writer's own
    /// compaction uses, and writes the unit's output segments with fresh IDs
    /// under a compaction permit, so the runtime's execution budget bounds
    /// a host's concurrent builds as it bounds the writer's units. It claims
    /// nothing, opens no writer session, and sends no WAL put and no
    /// manifest put. It reads every row of the unit's runs, so it runs in the
    /// service context whatever subject the handle has. The namespace's
    /// writer installs the result with [`Namespace::install`].
    ///
    /// A deleted namespace returns `namespace_deleted`, and a missing or
    /// initializing one `namespace_not_found`. When a newer manifest replaces
    /// the one that the build read and a collection deletes an input segment
    /// meanwhile, the build plans again from the newest manifest, up to
    /// `MAX_CONTENTION_ATTEMPTS` plans, after which it returns
    /// `store_contention`. A build that fails or is dropped leaves the
    /// segments that it wrote, which no manifest lists, and a collection
    /// deletes them once they are older than the grace window.
    pub async fn build_compaction_unit(&self) -> Result<Option<Build>> {
        trace::in_operation(
            operation_span!(self.core, "build_compaction_unit", self.namespace_id),
            self.core
                .run_again_after_replaced_manifest(|| self.build_compaction_unit_once()),
        )
        .await
    }

    /// Writes `build`, a build result of either kind, to the namespace's
    /// store as a build result object under a fresh ID, and returns the ID,
    /// which the `install` job of the namespace's server takes.
    ///
    /// The write is one put under a compaction permit. It claims nothing and
    /// opens no writer session. A build planned from another namespace
    /// returns `invalid_request` before any request. No manifest lists the
    /// object, so a collection deletes it once it is older than the grace
    /// window, whether an install read it or not. A call that fails leaves
    /// `build` as it was, so the caller can write it again.
    pub async fn put_build(&self, build: &Build) -> Result<BuildId> {
        trace::in_operation(
            operation_span!(self.core, "put_build", self.namespace_id),
            async {
                let store = self.core.namespace_store(&self.namespace_id);
                let _permit = self.core.compaction_permit().await;
                store.put_build(build).await.map_err(Error::from)
            },
        )
        .await
    }

    /// Reads the build result that a builder wrote to the namespace's store
    /// under `build_id`, with one GET, and returns it with the compaction
    /// permit that the read waited for before the GET.
    ///
    /// A result's document can be
    /// [`MAX_BUILD_RESULT_BYTES`](loonfs_types::format::build_result::MAX_BUILD_RESULT_BYTES)
    /// long, and the
    /// result stays in memory until its install returns, so the caller keeps
    /// the permit until then. The runtime's execution budget then limits the
    /// results that a host keeps in memory at once to its compaction
    /// permits, as it limits the host's units and builds. In one
    /// measurement, a read kept about 5.4 times its document's size at the
    /// peak of its decode, and the decoded result took about 1.2 times.
    ///
    /// A missing object returns `build_not_found`, as a result does after a
    /// collection deleted it by its age. An object that
    /// doesn't decode as the build result of its key, and a result that
    /// planned from another namespace, return `invalid_request`.
    pub async fn get_build(&self, build_id: &BuildId) -> Result<(Build, BuildPermit)> {
        trace::in_operation(
            operation_span!(self.core, "get_build", self.namespace_id),
            async {
                let store = self.core.namespace_store(&self.namespace_id);
                let permit = BuildPermit {
                    _permit: self.core.owned_compaction_permit().await,
                };
                let build = store.get_build(build_id).await?;
                Ok((build, permit))
            },
        )
        .await
    }

    /// Builds one compaction unit from the namespace's current manifest, as
    /// [`Self::build_compaction_unit`] describes, without planning again.
    async fn build_compaction_unit_once(&self) -> Result<Option<Build>> {
        let store = self.core.namespace_store(&self.namespace_id);
        let basis = {
            let _permit = self.core.read_permit().await;
            store.load_live_basis(self.core.observation()).await?
        };
        let engine = NamespaceReaderEngine::reader(store);
        if !engine.compaction_due(basis.manifest()) {
            return Ok(None);
        }
        let _permit = self.core.compaction_permit().await;
        // Dropping the build's future stops it, so the build takes no
        // cancellation of its own.
        let built = engine
            .build_metadata_compaction_unit(basis.manifest(), &MaintenanceCancellation::new())
            .await
            .map_err(Error::from)?;
        Ok(match built {
            CompactionBuildOutcome::Built { build, .. } => Some(Build::Compaction(build)),
            CompactionBuildOutcome::Ended(outcome) => {
                assert_eq!(
                    outcome,
                    CompactionUnitOutcome::NotNeeded,
                    "a build that nothing cancels ends only when no unit is due"
                );
                None
            }
        })
    }
}

impl Namespace<Writable> {
    /// Installs `build`, a build result of either kind, as this session,
    /// which claims the writer epoch first when it has none and the build's
    /// outputs pass their checks.
    ///
    /// This is the one install of the namespace. The session's own
    /// compaction units, the changes of an extension such as grep's, and a
    /// result that another process built, such as one from
    /// [`Namespace::build_compaction_unit`], take the same checks. A build
    /// planned from another namespace returns `invalid_request` before
    /// anything is claimed. The install sends one HEAD for each output (a
    /// compaction unit's output segments, or the segments that an
    /// extension's new entry lists with a descriptor that its starting entry
    /// doesn't list), and refuses the result when an output is missing, has
    /// another checksum or owner than its descriptor records, or has no
    /// modification time. It then publishes in one turn of the session's
    /// publication lane, so it builds on the session's newest published
    /// manifest, such as the session's own fold, with one put, and two
    /// installs of results with the same inputs publish one at a time, the
    /// second refused because its inputs are gone. The install is refused
    /// when that manifest no longer has the result's inputs, whatever
    /// replaced them (including an earlier install of the same result), when
    /// the oldest output is too old by the runtime's clock immediately
    /// before the put, or when readers would refuse the manifest (see
    /// [`InstallRefusal`](crate::engine::InstallRefusal)). A refused install puts
    /// nothing, and nothing references the result's outputs, so a
    /// collection deletes them by age.
    ///
    /// A result built from a manifest that this session has since replaced
    /// installs while its inputs are still listed. Every refusal from the
    /// install's turn (inputs gone, a result planned ahead of the session's
    /// newest published manifest, an output too old at the put, and a
    /// manifest that readers would refuse) rests on the session's newest
    /// published manifest, so it is returned once the session's check, the
    /// check that a strong read makes, confirms the session's position, at
    /// one HEAD and, when it finds no manifest, one read of the manifest
    /// boundary. A refusal
    /// of an output's HEAD needs no check. The session publishes every
    /// manifest of the namespace, so a result planned from a manifest ahead
    /// of its position means that another process claimed the namespace,
    /// and the check returns `writer_fenced`. When a manifest that another
    /// writer published is in the way of the put, the call returns
    /// `writer_fenced` too. Once the namespace is retired, both return
    /// `namespace_deleted` instead. A close, a fence or the runtime's shutdown ends
    /// the output HEADs and the wait for the lane at once, and the call
    /// returns the session's refusal (`writer_session_closed`,
    /// `writer_fenced` or `shutting_down`), as it does when the session is
    /// stopped by the install's turn.
    ///
    /// An install that publishes reports the reference of the manifest that
    /// it published and whether a compaction unit is due on it, so a caller
    /// that builds knows whether to build again. After a publication, this
    /// runtime's next read of the namespace starts from the published
    /// manifest or a newer one.
    /// See [Streaming
    /// compaction](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#104-streaming-compaction).
    pub async fn install(&self, build: Build) -> Result<InstallOutcome> {
        trace::in_operation(
            operation_span!(self.core, "install", self.namespace_id),
            async {
                match self.session().admit() {
                    Ok(admitted) => admitted.install(build).await,
                    Err(error) => Err(error.into()),
                }
            },
        )
        .await
    }
}
