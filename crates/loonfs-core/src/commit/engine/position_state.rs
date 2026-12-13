//! [`PositionState`], the position that each publication unit of a writer
//! session moves, and the loads and publications that move the position.

use super::{
    NamespaceCommitEnginePublishOutcome, RecordedCommit, TailSource, UnitStart, WalTailReport,
};
use crate::commit::batch::{PublishBatchReport, PublishViewEffect};
use crate::commit::engine::CommitCandidate;
use crate::commit::publish_view::{ViewStart, WriterPosition};
use crate::commit::session_epoch::SessionEpoch;
use crate::commit::session_status::{KeptPosition, LockedWriterSessionStatus};
use crate::commit::unit_report::{stands_without_confirmation, UnitBasis};
use crate::error::{CoreError, Result};
use crate::namespace::read_anchor::ensure_stored_writer_epoch;
use crate::namespace::store::NamespaceStore;
use crate::namespace::writer_epoch::AcquiredWriter;
use crate::time::{Observation, OperationClock};
use crate::wal::WalPublishError;
use loonfs_objectstore::ObjectStore;
use loonfs_types::NamespaceId;
use std::sync::Arc;

/// The position that each publication unit moves, with the writer session
/// that the units publish under.
#[derive(Debug)]
pub(super) struct PositionState {
    /// The position as the last unit, drop or move left it, which the
    /// engine reads only brought up to the newest manifest that the
    /// session's runtime published. The kept position reaches the session's
    /// status (see [`WriterSessionStatus`](super::WriterSessionStatus)) through the session's publication
    /// lane. The engine creates the status, and no other engine can reach
    /// it.
    pub(super) current: KeptPosition,
}

impl PositionState {
    pub(super) fn lock_session(&self) -> LockedWriterSessionStatus<'_> {
        self.current.session_status().lock()
    }

    pub(super) fn invalidate_projection(&mut self) {
        self.current.drop_position();
    }

    /// Records what `error` says about the session (see
    /// [`SharedWriterSessionStatus::record_session_error`](crate::commit::session_status::SharedWriterSessionStatus::record_session_error)).
    pub(super) fn record_session_error(&self, error: &CoreError) {
        self.current.session_status().record_session_error(error);
    }

    /// Loads the view that one publication unit plans against, from
    /// `start`: the acquisition's discovery, the position once the store shows
    /// that it's still current, or the namespace's current manifest and WAL
    /// tail.
    ///
    /// The view borrows `namespace` rather than this state, so the caller
    /// can read the view and then publish against it.
    pub(super) async fn load_publish_view<'a, S: ObjectStore>(
        &mut self,
        namespace: &'a NamespaceStore<S>,
        clock: &OperationClock,
        start: UnitStart,
    ) -> Result<LoadedPublishView<'a, S>> {
        let attempt = clock.observe();
        let (acquired_writer, start) = match start {
            UnitStart::Kept(acquired_writer) => {
                let start = match self.current.take() {
                    Some(position) => ViewStart::Position(Box::new(position)),
                    None => ViewStart::Load,
                };
                (acquired_writer, start)
            }
            UnitStart::Acquired(acquisition) => {
                (acquisition.writer, ViewStart::Anchor(acquisition.anchor))
            }
        };
        let loaded = namespace
            .load_publish_metadata_view(acquired_writer, start, attempt.clone())
            .await;
        let view = match loaded {
            Ok(view) => view,
            Err(error) => {
                self.invalidate_projection();
                self.record_session_error(&error);
                return Err(error);
            }
        };
        Ok(LoadedPublishView { view, attempt })
    }

    /// Publishes `candidates` against `loaded` as one batch, and keeps the
    /// position that the batch leaves.
    pub(super) async fn publish_against<S: ObjectStore>(
        &mut self,
        namespace: &NamespaceStore<S>,
        loaded: LoadedPublishView<'_, S>,
        candidates: &[CommitCandidate],
        clock: &OperationClock,
    ) -> NamespaceCommitEnginePublishOutcome {
        let LoadedPublishView {
            view: publish_view,
            attempt,
        } = loaded;
        let wal_tail_discovered = publish_view.tail_discovered;
        let writer = publish_view.acquired_writer.clone();
        let epoch = SessionEpoch::new(self.current.session_status(), namespace);
        let published = crate::commit::batch::publish_namespace_commits_batch_against_publish_view(
            candidates,
            &publish_view,
            crate::commit::batch::PublicationClock {
                batch: clock,
                attempt,
            },
            &epoch,
        )
        .await;
        let position = publish_view.into_position();
        // Read before a replaced view invalidates the effect: a put that
        // succeeded beside a `manifest_replaced` still published its commits.
        let published_seq = match &published.effect {
            PublishViewEffect::Advanced { head, .. } => Some(head.seq),
            PublishViewEffect::Unchanged | PublishViewEffect::Invalidated => None,
        };
        let mut published = drop_replaced_basis(published);
        if published.results.iter().any(is_number_taken) {
            let error = self
                .taken_number_error(namespace, &writer, &position, clock)
                .await;
            for result in published
                .results
                .iter_mut()
                .filter(|result| is_number_taken(result))
            {
                *result = Err(error.clone());
            }
        }
        // Results that all stand without confirmation rest on no position,
        // so the session doesn't check one for them.
        let basis = match published.effect {
            PublishViewEffect::Unchanged
                if !wal_tail_discovered
                    && !published.results.iter().all(stands_without_confirmation) =>
            {
                UnitBasis::Session
            }
            _ => UnitBasis::Store,
        };
        let update = self.update_publish_tail_projection(
            &namespace.namespace_id,
            position,
            published.effect,
        );
        NamespaceCommitEnginePublishOutcome {
            results: published.results,
            wal_tail: Some(WalTailReport {
                objects: update.wal_tail_objects,
                wal_bytes: update.wal_tail_bytes,
                inline_bytes: update.wal_tail_inline_bytes,
                oldest_commit_at_ms: update.wal_tail_oldest_commit_at_ms,
                source: if wal_tail_discovered {
                    TailSource::Store
                } else {
                    TailSource::Cached
                },
            }),
            basis,
            published_seq,
        }
    }

    /// Returns the error of the commits of a batch whose WAL put found its
    /// number taken. Only another writer's fence can be at the number after
    /// the position's tip (format spec, "Publication and group commit"), and
    /// that writer published its claim before its fence, so the namespace's
    /// newest manifest has a higher writer epoch than `writer`'s. The session
    /// reads that manifest once and returns `writer_fenced` with the other
    /// writer's block, and records that it's fenced. A newest manifest that
    /// still has the session's epoch returns `namespace_corrupt`.
    async fn taken_number_error<S: ObjectStore>(
        &self,
        namespace: &NamespaceStore<S>,
        writer: &AcquiredWriter,
        position: &WriterPosition,
        clock: &OperationClock,
    ) -> CoreError {
        let fenced = async {
            let newest = namespace.load_current_basis(clock.observe()).await?;
            ensure_stored_writer_epoch(newest.manifest().payload(), writer)
        }
        .await;
        let error = match fenced {
            Err(error) => error,
            Ok(()) => CoreError::NamespaceCorrupt(format!(
                "the WAL number after {} was taken while writer epoch {} is the newest writer \
                 epoch of the namespace",
                position.read_basis().head.wal_no,
                writer.writer_epoch
            )),
        };
        self.record_session_error(&error);
        error
    }

    /// Folds one batch's effect into the unit's position and its tail, keeps
    /// the position, and reports the WAL-tail length the caller schedules
    /// maintenance on.
    fn update_publish_tail_projection(
        &mut self,
        namespace_id: &NamespaceId,
        mut position: WriterPosition,
        effect: PublishViewEffect,
    ) -> TailProjectionUpdate {
        match effect {
            PublishViewEffect::Unchanged => {}
            PublishViewEffect::Invalidated => {
                self.invalidate_projection();
                return TailProjectionUpdate::of(&position);
            }
            PublishViewEffect::Advanced {
                body,
                head,
                wal_bytes,
            } => {
                position.basis.read_basis_mut().head = head;
                if let Err(error) =
                    Arc::make_mut(&mut position.tail).push_object(namespace_id, &body, wal_bytes)
                {
                    // The WAL is already durable. Discard the position;
                    // replay and folding will report the accounting error.
                    tracing::warn!(
                        namespace_id = %namespace_id,
                        error = %error,
                        "could not update the committed WAL projection"
                    );
                    self.invalidate_projection();
                    return TailProjectionUpdate::of(&position);
                }
            }
        }
        self.current.set(position);
        // The report describes the position that the engine keeps, which a
        // manifest published meanwhile may have moved.
        self.current
            .get()
            .as_ref()
            .map_or_else(TailProjectionUpdate::default, TailProjectionUpdate::of)
    }
}

/// The view that one publication unit plans against, with the observation
/// that its publication clock starts from.
pub(super) struct LoadedPublishView<'a, S: ObjectStore + ?Sized> {
    pub(super) view: crate::commit::publish_view::PublishMetadataView<'a, S>,
    /// When the unit began.
    attempt: Observation,
}

/// What folding one batch into the tail projection left: the WAL-tail length
/// the caller schedules maintenance on. The default is the report of a
/// position that the engine dropped, which leaves nothing to fold.
#[derive(Default)]
struct TailProjectionUpdate {
    wal_tail_objects: u64,
    wal_tail_bytes: usize,
    wal_tail_inline_bytes: usize,
    wal_tail_oldest_commit_at_ms: Option<u64>,
}

impl TailProjectionUpdate {
    fn of(position: &WriterPosition) -> Self {
        Self {
            wal_tail_objects: position.wal_tail_objects(),
            wal_tail_bytes: position.wal_tail_bytes(),
            wal_tail_inline_bytes: position.wal_tail_inline_bytes(),
            wal_tail_oldest_commit_at_ms: position.wal_tail_oldest_commit_at_ms(),
        }
    }
}

/// Returns whether `result` is the result of a commit whose WAL put found its
/// number taken.
fn is_number_taken(result: &Result<RecordedCommit>) -> bool {
    matches!(
        result,
        Err(CoreError::WalPublish(WalPublishError::NumberTaken))
    )
}

/// Returns `report` with the batch's effect set to drop the position when a
/// result is `ManifestReplaced`, so the next unit plans on the current
/// manifest, where the caller publishes that result's candidate again.
///
/// A batch that wrote nothing found its view replaced, and nothing confirms
/// that view, so every result of the batch takes the `ManifestReplaced`
/// error, except a result that stands without confirmation (see
/// [`stands_without_confirmation`]), and the caller publishes those
/// candidates again. A batch whose put succeeded keeps its other results,
/// because the put confirmed its view.
fn drop_replaced_basis(mut report: PublishBatchReport) -> PublishBatchReport {
    let Some(replaced) = report
        .results
        .iter()
        .find(|result| matches!(result, Err(CoreError::ManifestReplaced { .. })))
        .cloned()
    else {
        return report;
    };
    if matches!(report.effect, PublishViewEffect::Unchanged) {
        for result in &mut report.results {
            if !stands_without_confirmation(result) {
                *result = replaced.clone();
            }
        }
    }
    report.effect = PublishViewEffect::Invalidated;
    report
}
