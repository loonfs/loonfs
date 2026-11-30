//! The maintenance that a host drives through a writer session, and its
//! admission, which the session's close and drain wait for.

use super::registry::NamespaceSession;
use super::{FoldWhen, NamespaceFold, NamespacePublisher, PublisherAdmissionStatus, WhenStopped};
use crate::trace::phase_event;
use crate::{
    CoreError, DeleteNamespaceOptions, DeleteNamespaceResponse, Error, MaintenanceCancellation,
    MetadataMaintenanceResponse, Result,
};
use loonfs_core::control::{Held, LoadedManifest};
use loonfs_core::publish::{UnitBasis, WriterPosition};
use loonfs_core::{Administrator, ExtensionBuild, ExtensionPublication, Phase};
use loonfs_types::{CommitSeq, RetentionWindow, SetRetentionWindowResponse};
use std::future::Future;

/// Maintenance that a host drives through a writer session, such as a fold,
/// a compaction unit, a window change, an extension's entry, a snapshot, a
/// retention advance or a namespace deletion, admitted to the session as a
/// commit is (see [`NamespaceSession::admit`]).
///
/// Every maintenance call of a writable handle runs its work through one of
/// these, so none runs for a session that is fenced, closed, or shutting
/// down. The session's close and the runtime's drain wait for it, and the
/// table keeps the session while it runs, so no second session of the
/// namespace starts in this runtime meanwhile.
pub(crate) struct AdmittedMaintenance<'a> {
    session: &'a NamespaceSession,
}

impl Drop for AdmittedMaintenance<'_> {
    fn drop(&mut self) {
        let publisher = &self.session.publisher;
        publisher
            .lock_state()
            .maintenance
            .send_modify(|running| *running -= 1);
        publisher.forget_if_ended();
    }
}

/// The close of a session that admitted work until the close, with the
/// number of commits that the session had admitted and the close's own fold,
/// admitted as the session's maintenance.
pub(super) struct AdmittedClose<'a> {
    pub(super) drained_commits: usize,
    pub(super) fold: AdmittedMaintenance<'a>,
}

impl NamespaceSession {
    /// Admits maintenance to this session with the check that admits a
    /// commit (see `NamespacePublisher::admitted_session`), so a fenced
    /// session returns `writer_fenced`, a closed one `writer_session_closed`,
    /// and one that is shutting down `shutting_down`.
    pub(crate) fn admit(&self) -> std::result::Result<AdmittedMaintenance<'_>, CoreError> {
        let publisher = &self.publisher;
        let state = publisher.lock_state();
        let _session = publisher.admitted_session(&state)?;
        state.maintenance.send_modify(|running| *running += 1);
        Ok(AdmittedMaintenance { session: self })
    }

    /// Closes admission for every handle that shares this session, and
    /// admits the close's fold as the session's maintenance under the same
    /// lock, so the table keeps the session and its position until that fold
    /// ends, and an open, another close and the runtime's drain wait for it
    /// as they wait for any maintenance.
    ///
    /// Once the runtime's shutdown has closed admission, the session keeps
    /// refusing new work with `shutting_down`, and every close is admitted:
    /// shutdown's own close, and a close or a release that runs beside it.
    /// Each such close waits at the fold lock for a fold that is running and
    /// then folds what is left, which is nothing once one of them has folded
    /// the tail. Returns `None` when an earlier [`Self::close`] closed the
    /// session outside shutdown.
    pub(super) fn admit_close(&self) -> Option<AdmittedClose<'_>> {
        let mut state = self.publisher.lock_state();
        match state.admission {
            PublisherAdmissionStatus::Open => {
                state.admission = PublisherAdmissionStatus::SessionClosed;
            }
            PublisherAdmissionStatus::Closed => {}
            PublisherAdmissionStatus::SessionClosed => return None,
        }
        state.maintenance.send_modify(|running| *running += 1);
        Some(AdmittedClose {
            drained_commits: state.in_flight.len(),
            fold: AdmittedMaintenance { session: self },
        })
    }
}

impl AdmittedMaintenance<'_> {
    fn publisher(&self) -> &NamespacePublisher {
        &self.session.publisher
    }

    /// Folds the WAL tail when `when` finds a fold due, as
    /// [`NamespacePublisher::fold`] describes, under
    /// [`WhenStopped::Refuse`].
    pub(crate) async fn fold(&self, when: FoldWhen) -> Result<NamespaceFold> {
        self.publisher().fold(when, WhenStopped::Refuse).await
    }

    /// Folds what is left of a closed session's tail under
    /// [`FoldWhen::PositionHasCommit`] and [`WhenStopped::Continue`], once
    /// the close has drained the admitted commits, and returns whether the
    /// tail was left folded, which is when the fold published the tail or
    /// found it folded, or found that the position's tail had no commit.
    ///
    /// The tail is left unfolded when the fold returns the closed session's
    /// refusal (`writer_session_closed`, or `shutting_down` during shutdown),
    /// because the session had no position or lost its writer epoch
    /// (see [`FoldWhen::PositionHasCommit`]), when the session's status ended
    /// it (a fenced session, including one whose fold lost its put to another
    /// writer's claim, and a deleted namespace), and when the fold fails,
    /// which alone is logged. The close's maintenance ends when the call
    /// returns.
    pub(super) async fn fold_after_close(self) -> bool {
        let publisher = self.publisher();
        match publisher
            .fold(FoldWhen::PositionHasCommit, WhenStopped::Continue)
            .await
        {
            Ok(NamespaceFold::Folded(_) | NamespaceFold::NotDue { .. }) => true,
            Err(Error::Core(CoreError::WriterSessionClosed { .. } | CoreError::ShuttingDown)) => {
                false
            }
            Err(_) if publisher.live_session().is_err() => false,
            Err(error) => {
                phase_event!(
                    publisher.context.runtime_core,
                    Phase::WalFold,
                    publisher.namespace_id,
                    tracing::Level::WARN,
                    error = %error.public_message(),
                    "wal fold failed while the namespace session closed, so the tail stays unfolded"
                );
                false
            }
        }
    }

    /// Takes a snapshot at the manifest that covers the tail, as
    /// [`NamespacePublisher::snapshot_after_fold`] describes.
    pub(crate) async fn snapshot_after_fold<T, SnapshotFuture>(
        &self,
        create: impl FnMut(Held<LoadedManifest>) -> SnapshotFuture,
    ) -> Result<T>
    where
        SnapshotFuture: Future<Output = loonfs_core::Result<T>>,
    {
        self.publisher().snapshot_after_fold(create).await
    }

    /// Runs compaction units while a unit is due, as
    /// [`NamespacePublisher::compact_namespace`] describes, stopped by
    /// `cancellation` or by the session's stop. A loop that ends once the
    /// session's stop is set returns the session's refusal.
    pub(crate) async fn compact_namespace(
        &self,
        observed: Option<Held<LoadedManifest>>,
        cancellation: &MaintenanceCancellation,
    ) -> Result<MetadataMaintenanceResponse> {
        let publisher = self.publisher();
        let response = publisher
            .compact_namespace(observed, &cancellation.joined(&publisher.stop))
            .await?;
        publisher.ensure_not_stopped()?;
        Ok(response)
    }

    /// Deletes the namespace, as [`NamespacePublisher::delete_namespace`]
    /// describes. `administrator` proves the caller administers the
    /// namespace. The session's stop ends the deletion's waits for the fold
    /// lock and a fold permit with the session's refusal, and the session's
    /// close and the runtime's drain wait for a deletion that runs.
    pub(crate) async fn delete_namespace(
        &self,
        administrator: &Administrator,
        options: DeleteNamespaceOptions,
    ) -> Result<DeleteNamespaceResponse> {
        self.publisher()
            .delete_namespace(administrator, options)
            .await
    }

    /// Raises the retention floor to `target`, planned from `planned`, as
    /// [`NamespacePublisher::advance_retention_floor`] describes, and returns
    /// the new floor. The session's stop ends the
    /// advance's waits for the fold lock and a fold permit with the session's
    /// refusal, and the session's close and the runtime's drain wait for an
    /// advance that runs.
    pub(crate) async fn advance_retention_floor(
        &self,
        planned: &LoadedManifest,
        target: CommitSeq,
    ) -> Result<CommitSeq> {
        self.publisher()
            .advance_retention_floor(planned, target)
            .await
    }

    /// Sets the namespace's retention window (see
    /// [`NamespaceStore::set_retention_window_from`](loonfs_core::NamespaceStore::set_retention_window_from))
    /// as a publication of the session's lane. The change puts its manifest
    /// without the engine, so no commit waits for it, and a change that the
    /// session's newest published manifest already has is confirmed first
    /// (see [`NamespacePublisher::run_confirmed`]). A session without a
    /// position first reads the newest manifest, with a read permit, and
    /// returns the unchanged window without a claim when that manifest
    /// already has it.
    pub(crate) async fn set_retention_window(
        &self,
        retention_window_ms: Option<RetentionWindow>,
    ) -> Result<SetRetentionWindowResponse> {
        let publisher = self.publisher();
        let namespace = &publisher.namespace_store();
        if publisher.current_position().is_none() {
            let core = &publisher.context.runtime_core;
            let _permit = core.read_permit().await;
            let newest = namespace.load_live_basis(core.observation()).await?;
            let window_ms = newest.manifest().payload().retention_window_ms;
            if window_ms == retention_window_ms.map(std::num::NonZeroU64::from) {
                return Ok(SetRetentionWindowResponse {
                    namespace_id: publisher.namespace_id.clone(),
                    retention_window_ms: window_ms.map(std::num::NonZeroU64::get),
                });
            }
        }
        publisher
            .run_confirmed(move || async move {
                let mut lane = publisher.lock_lane().await;
                let turn = publisher.lane_turn(&mut lane).await?;
                Ok(namespace
                    .set_retention_window_from(turn, retention_window_ms)
                    .await?)
            })
            .await
    }

    /// Loads what a result without a put starts from, such as an extension's
    /// basis or the view that a retention advance plans from.
    ///
    /// Returns `from_position` of the session's position (see
    /// [`NamespacePublisher::run_from_position`]) once the session's check
    /// confirms the writer epoch that the value was computed under (see
    /// [`NamespacePublisher::confirms`]). Otherwise, and for a session
    /// without a position, it returns `newest`, a fresh read of the newest
    /// manifest, which needs no check. A session that is fenced by then
    /// returns `writer_fenced`. The load claims nothing, and it publishes
    /// nothing, so it takes no turn in the session's publication lane.
    pub(crate) async fn load_confirmed<T, Fut>(
        &self,
        from_position: impl Fn(WriterPosition) -> Fut,
        newest: impl Future<Output = Result<T>>,
    ) -> Result<T>
    where
        Fut: Future<Output = loonfs_core::Result<T>>,
    {
        let publisher = self.publisher();
        if publisher.current_position().is_none() {
            return newest.await;
        }
        let (value, writer_epoch) = publisher
            .run_from_position(|position| {
                let writer_epoch = position.read_basis().head().writer_epoch;
                let value = from_position(position);
                async move { Ok((value.await?, writer_epoch)) }
            })
            .await?;
        if publisher
            .confirms(UnitBasis::Session { writer_epoch })
            .await?
        {
            return Ok(value);
        }
        drop(publisher.live_session()?);
        newest.await
    }

    /// Installs an extension's build result. The install checks its outputs with one
    /// HEAD each before the lane (see
    /// [`NamespaceStore::verify_extension_outputs`](loonfs_core::NamespaceStore::verify_extension_outputs)),
    /// and publishes its change as a publication of the session's lane (see
    /// [`NamespaceStore::install_extension_in_turn`](loonfs_core::NamespaceStore::install_extension_in_turn)),
    /// the way [`Self::set_retention_window`] publishes a window change. An
    /// install that is refused against the session's newest published
    /// manifest is confirmed by the session's check before the call returns
    /// it. A build of another namespace returns `invalid_request` before
    /// anything is claimed (see [`ExtensionBuild::ensure_for`]). The
    /// session's stop ends the HEADs and the wait for the lane with the
    /// session's refusal (see [`NamespacePublisher::unless_stopped`]), as it
    /// ends a host's wait for a lock or a permit.
    pub(crate) async fn install_extension(
        &self,
        build: ExtensionBuild,
    ) -> Result<ExtensionPublication> {
        let publisher = self.publisher();
        build.ensure_for(&publisher.namespace_id)?;
        let namespace = &publisher.namespace_store();
        let verified = match publisher
            .unless_stopped(namespace.verify_extension_outputs(build))
            .await??
        {
            Ok(verified) => verified,
            Err(refused) => return Ok(refused),
        };
        let verified = &verified;
        publisher
            .run_confirmed(move || async move {
                let mut lane = publisher.unless_stopped(publisher.lock_lane()).await?;
                let turn = publisher.lane_turn(&mut lane).await?;
                Ok(namespace.install_extension_in_turn(turn, verified).await?)
            })
            .await
    }
}

impl NamespacePublisher {
    /// Returns this session's namespace in the store.
    fn namespace_store(&self) -> loonfs_core::NamespaceStore<crate::SharedObjectStore> {
        self.context
            .runtime_core
            .namespace_store(&self.namespace_id)
    }

    /// Returns the error with which this session refuses new work once the
    /// session's stop is set (see [`Self::stopped_refusal`]), and `Ok` while
    /// the stop isn't set.
    fn ensure_not_stopped(&self) -> Result<()> {
        if self.stop.is_cancelled() {
            return Err(self.stopped_refusal());
        }
        Ok(())
    }

    /// Returns the error with which this session, whose stop is set, refuses
    /// new work: `writer_fenced`, `writer_session_closed`, `shutting_down` or
    /// `namespace_deleted`.
    pub(super) fn stopped_refusal(&self) -> Error {
        let state = self.lock_state();
        self.admitted_session(&state)
            .map(drop)
            .expect_err("the stop is set only once the session admits no more work")
            .into()
    }

    /// Waits until no maintenance that hosts run on this session is left
    /// (see [`AdmittedMaintenance`]).
    pub(super) async fn wait_for_maintenance(&self) {
        let mut running = self.lock_state().maintenance.subscribe();
        // The publisher keeps the sender, so the wait ends only once the
        // count reaches zero.
        let _ = running.wait_for(|running| *running == 0).await;
    }
}
