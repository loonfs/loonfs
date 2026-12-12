//! How a writer session keeps its own position correct: the one way that it
//! settles a position that something found replaced, and the one way that it
//! confirms a value that it computed from its position without a put.
//!
//! Only the session's queues (the commit queue and the publication lane)
//! change its position. A commit advances it, a publication of the lane
//! records its manifest and the position follows, and the writer's load (a
//! discovery of the namespace from the store under the session's writer
//! epoch, which returns `writer_fenced` after another writer's claim) loads
//! it again. A read never moves the position onto a manifest that the read
//! found and never drops it. A read whose check finds a newer manifest asks
//! the session to settle its position (see
//! [`NamespacePublisher::settle_replaced_position`]).

use super::folds::Paused;
use super::{LockedEngine, NamespacePublisher};
use crate::runtime_core::CheckedPosition;
use crate::{CoreError, Error, Result};
use loonfs_core::publish::{UnitBasis, UnitReport, WriterPosition};
use loonfs_types::ManifestNo;
use std::future::Future;

impl NamespacePublisher {
    /// Settles the session's position after something found its manifest,
    /// manifest `replaced`, replaced by a newer manifest: a read's check, or
    /// a fold's, a compaction unit's or a snapshot's use of the position.
    ///
    /// A newer manifest is the session's own publication between its put
    /// and its record, or another writer's claim. When the session's
    /// position follows a manifest above `replaced`, the newer manifest was
    /// the session's own (a put that succeeds at the number after `replaced`
    /// shows that no other writer's manifest is there), and the call returns
    /// at once. Otherwise the call waits for the session's publication lane,
    /// and a publication in flight has recorded its manifest once the call
    /// has the lane, so the call tests the position again. A call that
    /// returns at either test doesn't lock the engine, so no commit waits for
    /// it. Otherwise, with the engine, and only while the session keeps its
    /// writer epoch and the engine's position is on `replaced` or an earlier
    /// manifest (each release of the engine moves the engine's position onto
    /// the session's newest published manifest), the call drops the position
    /// and runs the writer's load, which returns `writer_fenced`, and marks
    /// the session fenced, when another writer claimed the namespace.
    ///
    /// A session without its epoch has no position to settle. When it returns, the
    /// session's position isn't on `replaced`: it follows a newer manifest of
    /// the session, or it was loaded again, or the session has none.
    pub(crate) async fn settle_replaced_position(
        &self,
        replaced: ManifestNo,
    ) -> std::result::Result<(), CoreError> {
        let follows_newer = |position: Option<WriterPosition>| {
            position.is_some_and(|position| position.basis().manifest_no() > replaced)
        };
        if follows_newer(self.current_position()) {
            return Ok(());
        }
        let _lane = self.lock_lane().await;
        if follows_newer(self.current_position()) {
            return Ok(());
        }
        self.reload_replaced_position(&mut self.lock_engine().await, replaced)
            .await
    }

    /// Runs the writer's load with `engine`, which the caller locked with the
    /// session's publication lane kept, when the session keeps its writer
    /// epoch and the engine's position is on `replaced` or an earlier
    /// manifest (see [`Self::settle_replaced_position`]).
    async fn reload_replaced_position(
        &self,
        engine: &mut LockedEngine<'_>,
        replaced: ManifestNo,
    ) -> std::result::Result<(), CoreError> {
        match engine.writer_position() {
            Some(position) if position.basis().manifest_no() <= replaced => {}
            _ => return Ok(()),
        }
        engine.invalidate_projection();
        engine.load_position().await.map(drop)
    }

    /// Runs `run`, one unit of the session's commit queue or of its
    /// publication lane, and returns its value once the value is confirmed.
    ///
    /// A value that rests on the store needs no check: a put that succeeds
    /// at the next number shows that no other writer's fence or claim is at
    /// that number. A value that the unit computed from the session's own
    /// state without a put (see [`UnitBasis::Session`]), such as a batch
    /// whose commits were all refused, a deletion whose expected head doesn't
    /// match, or a window that the manifest already has, is confirmed by the
    /// session's check, the check that a strong read makes, which the reads
    /// and refusals in flight share and which settles a position that it
    /// finds replaced (see
    /// [`RuntimeCore::checked_writer_position`](crate::runtime_core::RuntimeCore::checked_writer_position)).
    /// A session that another writer displaced and that hasn't put since
    /// finds the other writer's claim here.
    ///
    /// The check confirms the position that the session has when the check
    /// runs. A session has one writer epoch from its claim to its end, and
    /// the table of sessions keeps a session while a unit of it runs, in its
    /// worker or as admitted maintenance, so that position is the session's
    /// own, under the epoch that the unit computed its value under. When the
    /// check confirms no position, `run` runs once more, for example when
    /// the session dropped its position while `run` computed.
    /// The second run's value rests on the store when its start loads
    /// a position, and a session that the check found fenced returns
    /// `writer_fenced`. A second value that the unit computed from the
    /// session's own state again is confirmed by the same check, and when
    /// the check doesn't confirm it either, the call returns
    /// `store_contention`, so the caller tries again.
    ///
    /// A unit that returns an error isn't confirmed. Every such error comes
    /// from the store or from the session's own status, not from the kept
    /// position: a fenced, closed or deleted session's refusal, an acquisition's or
    /// a load's error, a write of segments or content, a publication budget
    /// that ran out on the unit's own clock, and a position found behind,
    /// which [`Self::run_from_position`] settles.
    /// A commit's refusals are values of its batch, not errors of the unit.
    ///
    /// The check costs one HEAD of the successor of the position's manifest
    /// and one conditional read of the manifest boundary, and a unit that
    /// puts costs nothing more.
    pub(super) async fn run_confirmed<T, E, Fut>(
        &self,
        mut run: impl FnMut() -> Fut,
    ) -> std::result::Result<T, E>
    where
        E: From<CoreError>,
        Fut: Future<Output = std::result::Result<UnitReport<T>, E>>,
    {
        let first = run().await?;
        if self.confirms(first.basis).await? {
            return Ok(first.value);
        }
        let second = run().await?;
        if self.confirms(second.basis).await? {
            return Ok(second.value);
        }
        Err(CoreError::StoreContention {
            object_key: format!("{} writer position", self.namespace_id),
        }
        .into())
    }

    /// Returns whether a unit's value with `basis` can be returned: a value
    /// from the store can, and a value from the session's own state can when
    /// the session's check confirms the session's position.
    pub(super) async fn confirms(&self, basis: UnitBasis) -> std::result::Result<bool, CoreError> {
        match basis {
            UnitBasis::Store => Ok(true),
            UnitBasis::Session => {
                let checked = self
                    .context
                    .runtime_core
                    .checked_writer_position(&self.namespace_id, None)
                    .await?;
                Ok(matches!(checked, CheckedPosition::Confirmed(_)))
            }
        }
    }

    /// Runs `run`, the writes of a fold or a compaction unit before its put,
    /// or a load of the manifest that a retention advance or an extension's
    /// change plans from, from the session's position (see
    /// [`Self::writer_position`]), and runs it once more from the position
    /// after a settle when the first position turns out to be behind. The
    /// writes then take the session's publication lane for their put.
    ///
    /// A position is "behind" when `run` returns `head_moved`, because the
    /// position's manifest is missing from the store and at or below the
    /// manifest boundary (see
    /// [`NamespaceStore::load_publication_basis`](loonfs_core::NamespaceStore::load_publication_basis)),
    /// or `manifest_replaced`, because a segment of that manifest is missing
    /// and a newer manifest replaced it (see `SegmentKeeper::load_error` in
    /// core). Either way a newer manifest replaced the position's manifest,
    /// so the session settles its position (see
    /// [`Self::settle_replaced_position`]), which returns `writer_fenced`
    /// when another writer claimed the namespace, and takes its position
    /// again. When the second run finds its position behind too, the session
    /// settles once more and returns that settle's error, such as
    /// `writer_fenced`, or the second run's error.
    pub(super) async fn run_from_position<T, Fut>(
        &self,
        run: impl FnMut(WriterPosition) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = loonfs_core::Result<T>>,
    {
        self.run_from_position_under(&mut PositionLocks::Taken, run)
            .await
    }

    /// Runs `run` as [`Self::run_from_position`] does, with the locks that
    /// `locks` says the caller keeps: under [`PositionLocks::Paused`], the
    /// position is the engine's, and a settle runs the writer's load with
    /// the caller's engine instead of waiting for the lane.
    pub(super) async fn run_from_position_under<T, Fut>(
        &self,
        locks: &mut PositionLocks<'_, '_>,
        mut run: impl FnMut(WriterPosition) -> Fut,
    ) -> Result<T>
    where
        Fut: Future<Output = loonfs_core::Result<T>>,
    {
        let position = self.position_under(locks).await?;
        let replaced = position.basis().manifest_no();
        match run(position).await {
            Err(CoreError::HeadMoved(_) | CoreError::ManifestReplaced { .. }) => {
                self.settle_under(locks, replaced).await?;
            }
            settled => return settled.map_err(Error::from),
        }
        let position = self.position_under(locks).await?;
        let replaced = position.basis().manifest_no();
        match run(position).await {
            Err(behind @ (CoreError::HeadMoved(_) | CoreError::ManifestReplaced { .. })) => {
                self.settle_under(locks, replaced).await?;
                Err(behind.into())
            }
            settled => settled.map_err(Error::from),
        }
    }

    /// Returns the session's position (see [`Self::writer_position`]), or,
    /// under [`PositionLocks::Paused`], the position of the caller's engine.
    async fn position_under(&self, locks: &mut PositionLocks<'_, '_>) -> Result<WriterPosition> {
        match locks {
            PositionLocks::Taken => self.writer_position().await,
            PositionLocks::Paused(paused) => {
                drop(self.live_session()?);
                paused.engine.load_position().await.map_err(Error::from)
            }
        }
    }

    /// Settles a position found replaced (see
    /// [`Self::settle_replaced_position`]), with the caller's engine under
    /// [`PositionLocks::Paused`].
    async fn settle_under(
        &self,
        locks: &mut PositionLocks<'_, '_>,
        replaced: ManifestNo,
    ) -> std::result::Result<(), CoreError> {
        match locks {
            PositionLocks::Taken => self.settle_replaced_position(replaced).await,
            PositionLocks::Paused(paused) => {
                self.reload_replaced_position(&mut paused.engine, replaced)
                    .await
            }
        }
    }
}

/// The locks that a run from the session's position keeps (see
/// [`NamespacePublisher::run_from_position_under`]).
pub(super) enum PositionLocks<'g, 'p> {
    /// The run takes the engine only to load a position that the session
    /// doesn't keep, and a settle waits for the lane.
    Taken,
    /// A deletion's pause: the caller keeps the session's publication lane
    /// and the engine (see
    /// [`FoldTurn::pause`](super::folds::FoldTurn::pause)).
    Paused(&'g mut Paused<'p>),
}
