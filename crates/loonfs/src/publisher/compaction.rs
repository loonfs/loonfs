//! The compaction loop of a writer session: compaction units under the
//! namespace's compaction lock, planned from the session's position.

use super::install::{Confirmation, InstallAccount, TurnInstall};
use super::NamespacePublisher;
use crate::trace::phase_span;
use crate::Result;
use crate::{MetadataMaintenanceOutcome, MetadataMaintenanceResponse, SharedObjectStore};
use loonfs_core::control::{Held, LoadedManifest};
use loonfs_core::{
    Build, CompactionBuildOutcome, CompactionUnitOutcome, MaintenanceCancellation, Phase,
};
use tracing::Instrument;

/// Refused compaction units in a row after which
/// [`NamespacePublisher::compact_namespace`] stops, so a loop whose installs
/// keep refusing their builds, such as builds whose outputs grow too old
/// over a slow store, can't run without end. The next unit plans the same
/// window from the same position, so a build that was refused is likely to
/// be refused again.
const MAX_REFUSED_COMPACTION_UNITS: usize = 3;

/// Returns the outcome of a metadata call that stopped because no compaction
/// unit was due: [`MetadataMaintenanceOutcome::DueAt`] at `fold_due_at_ms`
/// when a fold waits for the fold age, and otherwise
/// [`MetadataMaintenanceOutcome::CaughtUp`].
pub(super) fn outcome_without_unit(fold_due_at_ms: Option<u64>) -> MetadataMaintenanceOutcome {
    match fold_due_at_ms {
        Some(due_at_ms) => MetadataMaintenanceOutcome::DueAt { due_at_ms },
        None => MetadataMaintenanceOutcome::CaughtUp,
    }
}

/// Compaction units that one call of [`NamespacePublisher::compact_namespace`]
/// publishes before it returns, so a namespace with a backlog cannot keep
/// its caller waiting for long.
pub(crate) const MAX_COMPACTION_UNITS_PER_CALL: usize = 16;

impl NamespacePublisher {
    /// Returns a mutating engine that commits as this session's writer ID,
    /// with no subject, because maintenance acts in the service context
    /// whatever subject the runtime has.
    fn compaction_engine(&self) -> loonfs_core::NamespaceWriterEngine<SharedObjectStore> {
        let engine = loonfs_core::NamespaceWriterEngine::writer(
            self.context
                .runtime_core
                .namespace_store(&self.namespace_id),
            self.context.writer_id.clone(),
        );
        #[cfg(test)]
        let engine = match self
            .shared
            .upgrade()
            .and_then(|shared| shared.segment_row_budget())
        {
            Some(rows) => engine.narrow_segment_row_budget(rows),
            None => engine,
        };
        engine
    }

    /// Runs size-tiered compaction units on this session's namespace while a
    /// unit is due, and reports how many units the call published.
    ///
    /// This is the namespace's one compaction loop, which the session runs
    /// after its folds and a host's metadata calls run after their folds.
    /// Each unit compacts the whole size-tiered window that the namespace's
    /// run policy selects. The first unit checks whether it's due on
    /// `observed`, the current manifest that the caller loaded from the
    /// store, when it's given. `cancellation` is the session's stop, or a
    /// token that joins it (see [`AdmittedMaintenance`](super::AdmittedMaintenance)).
    /// The call stops when nothing is due, when `cancellation` is set, which
    /// a close, a fence or a delete of the session does, after
    /// [`MAX_REFUSED_COMPACTION_UNITS`] refused units in a row, or after it
    /// publishes [`MAX_COMPACTION_UNITS_PER_CALL`] units. `cancellation`
    /// stops the loop before its next unit, and a unit in progress before its
    /// turn in the publication lane (see [`Self::compact_once`]). The response's
    /// outcome is [`MetadataMaintenanceOutcome::CaughtUp`], or
    /// [`MetadataMaintenanceOutcome::DueAt`] at `fold_due_at_ms` when it's
    /// given, only when the call stopped because no unit was due.
    pub(super) async fn compact_namespace(
        &self,
        mut observed: Option<Held<LoadedManifest>>,
        fold_due_at_ms: Option<u64>,
        cancellation: &MaintenanceCancellation,
    ) -> Result<MetadataMaintenanceResponse> {
        let mut refused_units = 0;
        let mut published_units = 0;
        let mut skipped = Vec::new();
        let outcome = loop {
            if refused_units >= MAX_REFUSED_COMPACTION_UNITS
                || published_units >= MAX_COMPACTION_UNITS_PER_CALL
                || cancellation.is_cancelled()
            {
                break MetadataMaintenanceOutcome::Due;
            }
            let compaction = self.compact_once(observed.take(), cancellation).await?;
            match compaction {
                CompactionUnitOutcome::Published {
                    skipped: unit_skipped,
                    ..
                } => {
                    for reason in unit_skipped {
                        if !skipped.contains(&reason) {
                            skipped.push(reason);
                        }
                    }
                    published_units += 1;
                    refused_units = 0;
                }
                CompactionUnitOutcome::Refused(_) => refused_units += 1,
                CompactionUnitOutcome::NotNeeded if cancellation.is_cancelled() => {
                    break MetadataMaintenanceOutcome::Due
                }
                CompactionUnitOutcome::NotNeeded => break outcome_without_unit(fold_due_at_ms),
                CompactionUnitOutcome::Cancelled => break MetadataMaintenanceOutcome::Due,
            }
        };
        Ok(MetadataMaintenanceResponse {
            namespace_id: self.namespace_id.clone(),
            outcome,
            compaction_units: loonfs_types::u64_from_usize(published_units),
            skipped,
        })
    }

    /// Returns how the unit ends before it runs, or `None` when a unit is
    /// due.
    ///
    /// The unit is due when the run policy selects a unit on `observed`
    /// when it's given, and otherwise on the manifest of the session's
    /// position, or on the current manifest when the session has no
    /// position. Checking that reads the store only without a position, and
    /// acquires nothing, so a namespace with nothing due is left alone. A
    /// position whose manifest is gone is behind, and the session loads it
    /// again (see [`Self::run_from_position`]). The
    /// caller has the namespace's compaction lock, so no other unit of the
    /// session publishes before this one plans, and the session's position
    /// follows every manifest that the session publishes.
    async fn find_outcome_before_unit(
        &self,
        observed: Option<Held<LoadedManifest>>,
    ) -> Result<Option<CompactionUnitOutcome>> {
        let core = &self.context.runtime_core;
        let namespace = core.namespace_store(&self.namespace_id);
        let position = self.current_position();
        let screened = match (observed, &position) {
            (Some(observed), _) => observed,
            (None, Some(_)) => {
                self.run_from_position(|position| {
                    let namespace = &namespace;
                    async move { namespace.load_publication_basis(&position).await }
                })
                .await?
            }
            (None, None) => namespace.load_live_basis(core.observation()).await?,
        };
        if !self
            .compaction_engine()
            .metadata_compaction_due(screened.manifest())
        {
            return Ok(Some(CompactionUnitOutcome::NotNeeded));
        }
        Ok(None)
    }

    /// Runs one compaction unit under the namespace's compaction lock, as a
    /// build of the unit from the session's position and an install of the
    /// build's result, the same install that a result built elsewhere takes.
    ///
    /// The unit waits for the lock before it plans, so two units of the
    /// namespace in this runtime never plan from the same manifest, and no
    /// commit waits for a unit, and a fold waits for one only while the
    /// unit publishes. Under the lock, [`Self::find_outcome_before_unit`]
    /// checks whether a unit is due, on `observed`, a manifest loaded after
    /// anything this call published, when it's given. The unit waits for a
    /// compaction permit from the runtime's execution budget, and
    /// `cancellation` ends either wait or stops the build at its next block.
    /// The build plans from the manifest of the session's position (see
    /// [`Self::writer_position`]), so a session without its writer epoch
    /// acquires it first, and writes its output outside the session's
    /// publication lane. A position whose manifest is missing from the store
    /// and at or below the manifest boundary returns `head_moved`, and the
    /// session loads its position again (see [`Self::run_from_position`]).
    /// The install then sends one HEAD for each output, still outside the
    /// lane, and publishes in one turn of the lane, the session's one install
    /// that a result built elsewhere takes too (see
    /// [`Self::install_verified`]). A unit's refusal isn't confirmed by the
    /// session's check, because the loop that runs the unit returns only how
    /// many units published.
    /// `cancellation` ends those HEADs and the wait for the lane too, so a
    /// unit cancelled before its turn returns `Cancelled` without waiting for
    /// a slow store or for the session's other publications. In its turn,
    /// the install checks `cancellation` once more before it publishes, and
    /// a publication that has started runs to its end.
    pub(super) async fn compact_once(
        &self,
        observed: Option<Held<LoadedManifest>>,
        cancellation: &MaintenanceCancellation,
    ) -> Result<CompactionUnitOutcome> {
        if cancellation.is_cancelled() {
            return Ok(CompactionUnitOutcome::Cancelled);
        }
        let core = &self.context.runtime_core;
        let namespace_id = &self.namespace_id;
        let _turn = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(CompactionUnitOutcome::Cancelled),
            turn = self.turns.compaction.lock().instrument(phase_span!(
                core,
                Phase::WaitForCompactionLock,
                namespace_id
            )) => turn,
        };
        if let Some(outcome) = self.find_outcome_before_unit(observed).await? {
            return Ok(outcome);
        }
        let _permit = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(CompactionUnitOutcome::Cancelled),
            permit = core.compaction_permit().instrument(phase_span!(
                core,
                Phase::WaitForCompactionPermit,
                namespace_id
            )) => permit,
        };
        let started_at_ms = core.timer().monotonic_now_ms();
        let engine = self.compaction_engine();
        let unit_span = phase_span!(core, Phase::MetadataCompactionStep, namespace_id);
        let namespace = core.namespace_store(namespace_id);
        let built = self
            .run_from_position(|position| {
                let (engine, namespace) = (&engine, &namespace);
                async move {
                    let basis = namespace.load_publication_basis(&position).await?;
                    engine
                        .build_metadata_compaction_unit(basis.manifest(), cancellation)
                        .await
                }
            })
            .instrument(unit_span.clone())
            .await;
        // The install records the outcome of a unit that reaches it, and the
        // unit records one that ends before it.
        let (build, report) = match built {
            Ok(CompactionBuildOutcome::Built { build, report }) => (build, report),
            Ok(CompactionBuildOutcome::Ended(outcome)) => {
                return self.record_unit_end(Ok(outcome), started_at_ms)
            }
            Err(error) => return self.record_unit_end(Err(error), started_at_ms),
        };
        let account = InstallAccount {
            started_at_ms,
            report: report.clone(),
        };
        let installed = self
            .install_build(
                Build::Compaction(build.clone()),
                account,
                cancellation,
                Confirmation::Unconfirmed,
            )
            .instrument(unit_span)
            .await?;
        Ok(match installed {
            TurnInstall::Ended(turn) => CompactionUnitOutcome::installed(&build, report, &turn),
            TurnInstall::Cancelled => CompactionUnitOutcome::Cancelled,
        })
    }

    /// Records `outcome`, how a unit that started at `started_at_ms` ended
    /// before its install, in the compaction metric, and returns it.
    fn record_unit_end(
        &self,
        outcome: Result<CompactionUnitOutcome>,
        started_at_ms: u64,
    ) -> Result<CompactionUnitOutcome> {
        let core = &self.context.runtime_core;
        let elapsed_ms = core
            .timer()
            .monotonic_now_ms()
            .saturating_sub(started_at_ms);
        core.instruments()
            .compactions
            .finished(&outcome, elapsed_ms);
        outcome
    }
}
