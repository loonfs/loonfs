//! The one install of a writer session, which checks a build result's
//! outputs before the session's publication lane, publishes in one turn of
//! the lane, and records how the install ended. The session's own compaction
//! units, an extension's changes and a result that another process built all
//! install here.

use super::maintenance::AdmittedMaintenance;
use super::NamespacePublisher;
use crate::{MaintenanceCancellation, Result};
use loonfs_core::publish::UnitReport;
use loonfs_core::{
    Build, CompactionBuildReport, CompactionBuildSummary, CompactionUnitOutcome, InstallOutcome,
    InstallTurnOutcome, VerifiedBuild,
};

/// How an install ended.
pub(super) enum TurnInstall {
    /// The install published its manifest or refused the result.
    Ended(InstallTurnOutcome),
    /// The install's cancellation was set during its checks of the outputs,
    /// its wait for its turn, or by its turn, so it published nothing.
    Cancelled,
}

/// Whether an install confirms a refusal from its turn with the session's
/// check before it returns it.
pub(super) enum Confirmation {
    /// The caller returns the refusal to a client, so the session's check
    /// confirms the position that the refusal rests on (see
    /// [`NamespacePublisher::run_confirmed`]).
    Confirmed,
    /// The caller returns no refusal, such as the session's compaction loop,
    /// which returns only how many units published.
    Unconfirmed,
}

/// What an install records beside its outcome, which is when the work that
/// it finishes started and what a compaction unit's build read and wrote in
/// this process (nothing, for a result that another process built).
pub(super) struct InstallAccount {
    pub(super) started_at_ms: u64,
    pub(super) report: CompactionBuildReport,
}

impl NamespacePublisher {
    /// Installs `build`, a build result of this session's namespace, and
    /// records how the install ended, with the log line and, for a
    /// compaction unit's result, the compaction metric, whoever built the
    /// result.
    ///
    /// The install checks the result's outputs with one HEAD each before the
    /// session's publication lane (see
    /// [`NamespaceStore::verify_build`](loonfs_core::NamespaceStore::verify_build)),
    /// without a read permit, as no maintenance of the session takes one, so
    /// a host's reads never hold up an install. A build of another namespace
    /// returns `invalid_request` there, before anything is acquired. The
    /// install then publishes in one turn of the lane (see
    /// [`Self::lane_turn`]). `cancellation`
    /// ends the HEADs and the wait for the lane at once, so a slow store or
    /// the session's other publications don't hold up a close or the
    /// runtime's shutdown, and the install publishes nothing when
    /// `cancellation` is set by its turn (see
    /// [`NamespaceStore::install_in_turn`](loonfs_core::NamespaceStore::install_in_turn)).
    /// A publication that has started runs to its end.
    /// The lane orders this install after every other publication of the
    /// session, so of two installs of results with the same inputs, the
    /// second finds its inputs gone.
    pub(super) async fn install_build(
        &self,
        build: Build,
        account: InstallAccount,
        cancellation: &MaintenanceCancellation,
        confirmation: Confirmation,
    ) -> Result<TurnInstall> {
        // The record needs the result's summary, so the install keeps no
        // copy of a result, which can be as large as two manifests.
        let compaction = match &build {
            Build::Compaction(build) => Some(build.summary()),
            Build::Extension(_) => None,
        };
        let installed = self
            .verify_and_install(build, cancellation, confirmation)
            .await;
        match compaction {
            Some(build) => self.record_compaction_install(build, account, &installed),
            None => self.record_extension_install(&installed),
        }
        installed
    }

    /// Checks the outputs of `build` and installs it, as
    /// [`Self::install_build`] describes, without recording the outcome.
    async fn verify_and_install(
        &self,
        build: Build,
        cancellation: &MaintenanceCancellation,
        confirmation: Confirmation,
    ) -> Result<TurnInstall> {
        let namespace = self.namespace_store();
        let verified = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(TurnInstall::Cancelled),
            verified = namespace.verify_build(build) => match verified? {
                Ok(verified) => verified,
                Err(refusal) => {
                    return Ok(TurnInstall::Ended(InstallTurnOutcome::Refused(refusal)))
                }
            },
        };
        let verified = &verified;
        match confirmation {
            Confirmation::Confirmed => {
                self.run_confirmed(move || async move {
                    self.install_verified(verified, cancellation).await
                })
                .await
            }
            Confirmation::Unconfirmed => {
                Ok(self.install_verified(verified, cancellation).await?.value)
            }
        }
    }

    /// Installs `verified` in one turn of the session's publication lane. A
    /// refusal rests on the session's own state (see
    /// [`UnitBasis::Session`](loonfs_core::publish::UnitBasis::Session)).
    async fn install_verified(
        &self,
        verified: &VerifiedBuild,
        cancellation: &MaintenanceCancellation,
    ) -> Result<UnitReport<TurnInstall>> {
        let mut lane = tokio::select! {
            biased;
            () = cancellation.cancelled() => return Ok(UnitReport::from_store(TurnInstall::Cancelled)),
            lane = self.lock_lane() => lane,
        };
        // A compaction's install can drop a layout row that a commit unit in
        // flight planned from, and a pool collection could then delete an
        // object that the unit's WAL object lists. So a compaction's install
        // waits for the engine and releases it at once, which lets the unit
        // that keeps the engine write its WAL object first. An extension's
        // entry drops no row, so it doesn't wait for a commit unit.
        //
        // The wait is enough without keeping the engine for the put. An
        // install drops only rows that the session's newest published
        // manifest already supersedes, and every turn of the engine plans
        // from that manifest or a newer one: `release_engine` and
        // `follow_published` keep the engine's position on it, and
        // `lock_engine` drops the position when a read removed the slot's,
        // so the unit loads one from the store. So a unit that takes the
        // engine after the wait plans from rows that the install keeps.
        //
        // The wait comes after the lane, because every task that keeps the
        // lane and the engine takes the lane first. The install doesn't keep
        // the engine for its manifest put, so a commit never waits for a
        // manifest put. The turn comes after the wait: a unit whose put ended
        // the session cancels the session's stop before it releases the
        // engine (see `Self::record_session_end`), so the install returns
        // `Cancelled`, and `lane_turn` refuses a session that has ended.
        if matches!(verified, VerifiedBuild::Compaction(_)) {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => return Ok(UnitReport::from_store(TurnInstall::Cancelled)),
                engine = self.lock_engine() => drop(engine),
            }
        }
        let turn = self.lane_turn(&mut lane)?;
        if cancellation.is_cancelled() {
            return Ok(UnitReport::from_store(TurnInstall::Cancelled));
        }
        let installed = self
            .namespace_store()
            .install_in_turn(turn, verified)
            .await?;
        Ok(UnitReport {
            value: TurnInstall::Ended(installed.value),
            basis: installed.basis,
        })
    }

    /// Records how the install of the compaction unit's result that `build`
    /// summarizes ended, with the log line and the compaction metric of a
    /// unit.
    fn record_compaction_install(
        &self,
        build: CompactionBuildSummary,
        account: InstallAccount,
        installed: &Result<TurnInstall>,
    ) {
        let core = &self.context.runtime_core;
        let outcome = installed
            .as_ref()
            .map_err(Clone::clone)
            .map(|installed| match installed {
                TurnInstall::Ended(turn) => {
                    CompactionUnitOutcome::installed(build, account.report, turn)
                }
                TurnInstall::Cancelled => CompactionUnitOutcome::Cancelled,
            });
        if let Ok(outcome) = &outcome {
            outcome.log(&self.namespace_id, build.group());
        }
        let elapsed_ms = core
            .timer()
            .monotonic_now_ms()
            .saturating_sub(account.started_at_ms);
        core.instruments()
            .compactions
            .finished(&outcome, elapsed_ms);
    }

    /// Records how the install of an extension's result ended, with a log
    /// line.
    fn record_extension_install(&self, installed: &Result<TurnInstall>) {
        match installed {
            Ok(TurnInstall::Ended(InstallTurnOutcome::Published { manifest, .. })) => {
                tracing::info!(
                    namespace_id = self.namespace_id.as_str(),
                    manifest_no = manifest.manifest_no().0,
                    "extension install published"
                );
            }
            Ok(TurnInstall::Ended(InstallTurnOutcome::Refused(refusal))) => tracing::info!(
                namespace_id = self.namespace_id.as_str(),
                ?refusal,
                "extension install refused"
            ),
            Ok(TurnInstall::Cancelled) | Err(_) => {}
        }
    }
}

impl AdmittedMaintenance<'_> {
    /// Installs `build`, a build result of either kind, as the session's
    /// maintenance (see [`crate::Namespace::install`]), and confirms a
    /// refusal from the install's turn with the session's check before it
    /// returns it, so a session that another writer fenced returns
    /// `writer_fenced`. The session's stop stands for the install's
    /// cancellation, so a session whose stop is set before the install's
    /// publication starts returns its refusal, such as
    /// `writer_session_closed`, without waiting for the HEADs or the lane.
    pub(crate) async fn install(&self, build: Build) -> Result<InstallOutcome> {
        let publisher = self.publisher();
        let account = InstallAccount {
            started_at_ms: publisher.context.runtime_core.timer().monotonic_now_ms(),
            report: CompactionBuildReport::default(),
        };
        match publisher
            .install_build(build, account, &publisher.stop, Confirmation::Confirmed)
            .await?
        {
            TurnInstall::Ended(turn) => Ok(turn.outcome()),
            TurnInstall::Cancelled => Err(publisher.stopped_refusal()),
        }
    }
}
