//! [`PositionState`], the position that each publication unit of a writer
//! session moves, and the loads and publications that move the position.

use super::{NamespaceCommitEnginePublishOutcome, TailSource, UnitStart, WalTailReport};
use crate::commit::batch::{PublishBatchReport, PublishViewEffect};
use crate::commit::engine::CommitCandidate;
use crate::commit::publish_view::{ViewStart, WriterPosition};
use crate::commit::session_epoch::SessionEpoch;
use crate::commit::session_status::{KeptPosition, LockedWriterSessionStatus};
use crate::commit::unit_report::UnitBasis;
use crate::error::{CoreError, Result};
use crate::namespace::store::NamespaceStore;
use crate::time::{Observation, OperationClock};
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
    /// `start`: the claim's discovery, the position once the store shows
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
            UnitStart::Claimed(claim) => (claim.writer, ViewStart::Anchor(claim.anchor)),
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
        let writer_epoch = publish_view.acquired_writer.writer_epoch;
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
        let published = drop_replaced_basis(published);
        let basis = match published.effect {
            PublishViewEffect::Unchanged if !wal_tail_discovered => {
                UnitBasis::Session { writer_epoch }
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
        }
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

/// Returns `report` with the batch's effect set to drop the position when a
/// result is `ManifestReplaced`, so the next unit plans on the current
/// manifest, where the caller publishes that result's candidate again.
fn drop_replaced_basis(mut report: PublishBatchReport) -> PublishBatchReport {
    let replaced = report
        .results
        .iter()
        .any(|result| matches!(result, Err(CoreError::ManifestReplaced { .. })));
    if replaced {
        report.effect = PublishViewEffect::Invalidated;
    }
    report
}
