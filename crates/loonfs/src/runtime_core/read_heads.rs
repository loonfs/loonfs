//! The heads that runtime reads start from: the position of the namespace's
//! writer session in this runtime, or else the namespace's cached head. Each
//! strong read of a cached head waits for a refresh, whose WAL probe finds
//! new commits and whose interval check finds a newer manifest. Each strong
//! read of the position waits for the session's check for a newer manifest.
//! The reads that need a refresh or a check share one. An eventual read
//! skips these while its head was confirmed less than the runtime's maximum
//! staleness ago. In a writable runtime, a read that loads or refreshes the
//! cached head keeps the namespace's head gate shared, so the load waits for
//! a turn of the writer session in flight and the turn waits for the load.

use super::{position_contention, CheckedPosition, RuntimeCore};
use crate::metrics::ReadHeadSource;
use crate::pinned_read::PinnedRead;
use crate::trace::phase_span;
use crate::{Consistency, CoreError, NamespaceId, SnapshotId};
use crate::{Error, Result};
use loonfs_core::cache::{CachedHead, ProjectedWalTail, WalTailCacheKey};
use loonfs_core::control::{
    project_anchor_tail, Held, NamespaceReadAnchor, ReadBasis, SnapshotReadBasis,
};
use loonfs_core::limits::{MAX_CONTENTION_ATTEMPTS, READ_REVALIDATION_BOUND_MS};
use loonfs_core::time::Observation;
use loonfs_core::Phase;
use loonfs_core::{MetadataProjectionLoadError, RuntimeReadContext, VerifiedSnapshot};
use loonfs_types::format::control::NamespaceStatus;
use std::collections::HashMap;
use std::sync::{Arc, Weak};
use tracing::Instrument;

/// How a read confirms the namespace head that it starts from.
#[derive(Debug, Clone, Copy)]
pub(crate) enum HeadConfirmation {
    /// As the read's consistency asks.
    Consistency(Consistency),
    /// As a load of the namespace's immutable identity, or a check before a
    /// write that commits through the writer session, needs: the writer
    /// position as it is, in a runtime with the namespace's writer session,
    /// and otherwise the cached head confirmed as a `strong` read confirms
    /// it.
    ///
    /// The position includes every access change and receipt that the
    /// session committed, and another writer's takeover fences the session
    /// at the write's own publish, so a check there needs no request. A
    /// check before an operation that the session doesn't publish, such as
    /// a snapshot change or a fork, confirms the head as a `strong` read.
    View,
}

impl From<Consistency> for HeadConfirmation {
    fn from(consistency: Consistency) -> Self {
        Self::Consistency(consistency)
    }
}

impl RuntimeCore {
    /// Returns the namespace's head, confirmed or loaded for an eventual read
    /// with the maximum staleness `max_staleness_ms`, or for a `strong` read
    /// when it's `None`.
    ///
    /// One refresh of the namespace's head runs at a time in this runtime,
    /// and the reads that need one share it (see
    /// [`HeadAndWalTailCache::check_or_join_head`](loonfs_core::cache::HeadAndWalTailCache::check_or_join_head)).
    /// A read waits for the refresh in flight, and then an eventual read
    /// takes the head that the refresh confirmed if it's within the read's
    /// maximum staleness. Otherwise the read shares the next refresh, or
    /// runs it. So a wave of concurrent eventual reads costs at most one
    /// refresh, and a wave of strong reads at most two.
    ///
    /// The refresh installs its result with the refresh's start, as
    /// [`HeadStart::install`](loonfs_core::cache::HeadStart::install)
    /// installs a head, which keeps the newer of the result and the cached head, so the
    /// cached head doesn't move backwards whatever order a refresh and the
    /// end of a writer position finish in. The reads start from whichever
    /// head that returns.
    async fn load_namespace_head_cached(
        &self,
        namespace_id: &NamespaceId,
        max_staleness_ms: Option<u64>,
    ) -> std::result::Result<Arc<CachedHead>, CoreError> {
        let cache = &self.inner.head_and_wal_tail_cache;
        cache
            .check_or_join_head(
                namespace_id,
                || self.eventual_head(namespace_id, max_staleness_ms),
                || async {
                    let cached = cache.get_head(namespace_id);
                    self.refresh_namespace_head(namespace_id, cached.as_deref().cloned())
                        .instrument(phase_span!(self, Phase::ValidationRefresh, namespace_id))
                        .await
                        .inspect_err(|_| cache.invalidate_head(namespace_id))
                },
            )
            .await
    }

    async fn refresh_namespace_head(
        &self,
        namespace_id: &NamespaceId,
        cached: Option<CachedHead>,
    ) -> std::result::Result<CachedHead, CoreError> {
        let namespace = self.namespace_store(namespace_id);
        if let Some(mut head) = cached {
            // The WAL probe comes first, and the manifest check after its
            // response. If a fold moved a WAL object above the view's tip into
            // a newer manifest and a collection then deleted the WAL object,
            // the WAL probe finds nothing, but the manifest check finds the
            // newer manifest, or the boundary above the view's manifest.
            // Whether the check is due is decided after the probe's
            // response too: a probe that waits past the interval may have
            // waited past such a fold and collection. The check records its
            // own observation, taken before its HEAD request.
            let probed = head
                .probe_wal(
                    self.store(),
                    &self.inner.head_and_wal_tail_cache,
                    self.observation(),
                )
                .instrument(phase_span!(self, Phase::ValidationWalProbe, namespace_id))
                .await
                .map_err(MetadataProjectionLoadError::LoadHead)?;
            let check_due = head.basis().checked().age_ms()
                >= self.inner.config.manifest_revalidation_interval_ms;
            let current = probed
                && (!check_due
                    || head
                        .check_manifest(&namespace, self.observation())
                        .instrument(phase_span!(
                            self,
                            Phase::ValidationManifestProbe,
                            namespace_id
                        ))
                        .await?);
            if current {
                return Ok(head);
            }
        }
        let observed = self.observation();
        let loaded = namespace
            .load_read_anchor(observed.clone())
            .instrument(phase_span!(self, Phase::ValidationAnchorLoad, namespace_id))
            .await?;
        if loaded.read_state().status.is_active() {
            let tail = project_anchor_tail(&loaded)?;
            self.inner.head_and_wal_tail_cache.insert_tail(
                WalTailCacheKey {
                    namespace_id: namespace_id.clone(),
                    manifest_no: loaded.basis().manifest_no(),
                    head_seq: loaded.read_state().seq,
                    wal_no: loaded.read_state().wal_no,
                },
                tail,
            );
        }
        Ok(cached_head(&loaded, observed))
    }

    /// Returns the read context of the namespace's current head, confirmed
    /// as `confirmation` asks.
    ///
    /// In a runtime with the namespace's writer session, the head is the
    /// session's position (see [`Self::checked_writer_position`]). Otherwise
    /// it's the namespace's cached head. An eventual read takes either head
    /// as it is while it was confirmed less than the runtime's maximum
    /// staleness ago (see [`Self::eventual_head`] for the cached head), and
    /// every other read confirms or loads the head.
    ///
    /// The runtime's maximum staleness is at most the revalidation bound
    /// (see [`RuntimeConfig::validate`](crate::RuntimeConfig::validate)), so
    /// an eventual read starts from the writer position without a new check
    /// only while the position's last check is younger than the revalidation
    /// bound, the same limit that [`Self::eventual_head`] applies to the
    /// cached head's manifest check.
    pub(crate) async fn current_read_context(
        &self,
        namespace_id: &NamespaceId,
        confirmation: impl Into<HeadConfirmation>,
    ) -> Result<RuntimeReadContext> {
        self.with_current_head(namespace_id, confirmation, |basis, tail| {
            self.read_context(basis, tail)
        })
        .await
    }

    /// Finds the namespace's current head as [`Self::current_read_context`]
    /// does, and returns what `build` returns for the head's basis and, for a
    /// writer session's position, the position's WAL tail.
    ///
    /// The read makes at most `MAX_CONTENTION_ATTEMPTS` attempts and then
    /// returns `store_contention`. An attempt returns a confirmed position.
    /// An attempt whose check didn't confirm the position starts the next
    /// attempt (see [`CheckedPosition::Unconfirmed`]). An attempt that finds
    /// no position returns the cached head when the read can take it as it
    /// is, and otherwise loads the head under the namespace's head gate (see
    /// [`Self::load_head_without_position`]), or starts the next attempt when
    /// a position appeared while it waited for the gate. So a read never loads
    /// the head while a position is visible.
    async fn with_current_head<T>(
        &self,
        namespace_id: &NamespaceId,
        confirmation: impl Into<HeadConfirmation>,
        build: impl FnOnce(&Held<ReadBasis>, Option<Arc<ProjectedWalTail>>) -> Result<T>,
    ) -> Result<T> {
        let (max_staleness_ms, position_staleness_ms) = match confirmation.into() {
            HeadConfirmation::Consistency(consistency) => {
                let max_staleness_ms = self.max_staleness_ms(consistency);
                (max_staleness_ms, max_staleness_ms)
            }
            HeadConfirmation::View => (None, Some(READ_REVALIDATION_BOUND_MS)),
        };
        for _attempt in 0..MAX_CONTENTION_ATTEMPTS {
            match self
                .checked_writer_position(namespace_id, position_staleness_ms)
                .await?
            {
                CheckedPosition::Confirmed(position) => {
                    self.inner.instruments.read_head(ReadHeadSource::Position);
                    return build(position.basis(), Some(Arc::clone(position.tail())));
                }
                CheckedPosition::Unconfirmed => continue,
                CheckedPosition::Absent => {}
            }
            if let Some(head) = self.eventual_head(namespace_id, max_staleness_ms) {
                self.inner.instruments.read_head(ReadHeadSource::Eventual);
                return build(head.basis(), None);
            }
            if let Some(head) = self
                .load_head_without_position(namespace_id, max_staleness_ms)
                .await?
            {
                return build(head.basis(), None);
            }
        }
        Err(position_contention(namespace_id).into())
    }

    /// Loads or refreshes the namespace's cached head as
    /// [`Self::load_namespace_head_cached`] does, while the read keeps the
    /// namespace's head gate shared, and returns `None` without a request
    /// when the namespace's writer session has a position once the read has
    /// the gate.
    ///
    /// The session's turns that put a position into an empty slot keep the
    /// gate exclusively (see [`Self::head_gate`]), so no position appears
    /// while the load is in flight, and a read that waited
    /// for such a turn finds its position and starts from it. The look at the
    /// slot is [`ReadPositionSlot::current`](super::ReadPositionSlot::current),
    /// which never waits, because a check of the position can settle it,
    /// which waits for the gate exclusively. The read releases the gate once the load has installed its head,
    /// before it reads from the head.
    async fn load_head_without_position(
        &self,
        namespace_id: &NamespaceId,
        max_staleness_ms: Option<u64>,
    ) -> std::result::Result<Option<Arc<CachedHead>>, CoreError> {
        let gate = self.head_gate(namespace_id);
        let _shared = gate.read().await;
        let positioned = self
            .head_positions()
            .and_then(|positions| positions.read_position_slot(namespace_id))
            .is_some_and(|slot| slot.current().is_some());
        if positioned {
            return Ok(None);
        }
        // The read records whether it refreshed or loaded the head only once
        // it has the gate, because a turn that the read waited for can drop
        // the cached head.
        let source = match self.inner.head_and_wal_tail_cache.get_head(namespace_id) {
            Some(_) => ReadHeadSource::Refreshed,
            None => ReadHeadSource::Loaded,
        };
        let head = self
            .load_namespace_head_cached(namespace_id, max_staleness_ms)
            .await?;
        self.inner.instruments.read_head(source);
        Ok(Some(head))
    }

    /// Returns the namespace's head gate, which orders the reads that load
    /// the namespace's head from the store against the turns of its writer
    /// session's engine, which put positions into the slot.
    ///
    /// Every turn of the engine keeps the gate exclusively from before its
    /// first store request until its release has stored the position (see
    /// `NamespacePublisher::lock_engine`), and a read keeps it shared while
    /// it loads (see [`Self::load_head_without_position`]). So no read's load
    /// is in flight when a position appears, and a read that waited for the
    /// gate starts from the position. The core keeps the table, so every
    /// session of the namespace and every read through this core, from a
    /// writable or a read-only handle, gets the same gate while any of them
    /// keeps it, even after the session registry is gone.
    pub(crate) fn head_gate(&self, namespace_id: &NamespaceId) -> Arc<tokio::sync::RwLock<()>> {
        self.inner
            .head_gates
            .lock()
            .expect("the head gate table lock should not be poisoned")
            .get_or_create(namespace_id)
    }

    /// Returns the namespace's cached head for an eventual read that can take
    /// it without a request, or `None` when the read confirms the head the
    /// way a `strong` read does.
    ///
    /// An eventual read takes the cached head while the head was confirmed
    /// less than the runtime's maximum staleness ago, so the read sees every
    /// commit acknowledged before that confirmation. The head's manifest
    /// check must also be younger than the revalidation bound: garbage
    /// collection deletes the segments of a replaced manifest once the
    /// manifest is older than the grace window, and the bound is shorter than
    /// the grace window (format section 4.2). A read that still finds a
    /// segment missing runs once more from the current manifest.
    fn eventual_head(
        &self,
        namespace_id: &NamespaceId,
        max_staleness_ms: Option<u64>,
    ) -> Option<Arc<CachedHead>> {
        let max_staleness_ms = max_staleness_ms?;
        let cached = self.inner.head_and_wal_tail_cache.get_head(namespace_id)?;
        let confirmed = cached.head_confirmed().age_ms() < max_staleness_ms
            && cached.basis().checked().is_within_revalidation_bound();
        if !confirmed {
            return None;
        }
        Some(cached)
    }

    /// Returns the maximum staleness of a read with `consistency`: the
    /// runtime's setting for an `eventual` read, and `None` for a `strong`
    /// read.
    fn max_staleness_ms(&self, consistency: Consistency) -> Option<u64> {
        match consistency {
            Consistency::Eventual => Some(self.inner.config.max_staleness_ms),
            Consistency::Strong => None,
        }
    }

    /// Returns the read context of `basis`, which is a cached head's basis or
    /// a writer position's basis, or `namespace_not_found` or
    /// `namespace_deleted` when the head isn't active.
    ///
    /// `tail` is the WAL tail of a writer session's position, which reads
    /// from the position take instead of a tail from the read cache. Every
    /// other read passes `None` and looks its tail up in the read cache.
    pub(crate) fn read_context(
        &self,
        basis: &Held<ReadBasis>,
        tail: Option<Arc<ProjectedWalTail>>,
    ) -> Result<RuntimeReadContext> {
        RuntimeReadContext::new(basis, tail).map_err(Error::from)
    }

    /// The shared preamble of every pinned read: the read context of the
    /// namespace's current head. The context's `head` is the head the read
    /// is pinned to, and the namespace's immutable identity travels inside
    /// it, so a read resolves everything it needs from one object.
    pub(crate) async fn pinned_read(
        &self,
        namespace_id: &NamespaceId,
        confirmation: impl Into<HeadConfirmation>,
    ) -> Result<PinnedRead> {
        let context = self
            .current_read_context(namespace_id, confirmation)
            .await?;
        Ok(PinnedRead {
            engine: self.reader_engine(namespace_id),
            context,
        })
    }

    /// Pins the metadata view that an unexpired snapshot, or one of the
    /// namespace's fork snapshots, captured.
    pub(crate) async fn pinned_read_at_snapshot(
        &self,
        namespace_id: &NamespaceId,
        snapshot_id: &SnapshotId,
    ) -> Result<PinnedRead> {
        let live = self
            .current_read_context(namespace_id, Consistency::Strong)
            .await?;
        let basis = self
            .namespace_store(namespace_id)
            .load_snapshot_read_basis(live.read_basis().head(), snapshot_id)
            .await
            .map_err(Error::from)?;
        Ok(self.pinned_read_at_basis(namespace_id, basis, live))
    }

    /// Pins the metadata view of the snapshot `created`, which this runtime
    /// wrote on the namespace and verified, from the record in memory.
    ///
    /// The newest manifest that the snapshot's verification read after the
    /// record write confirms the position of the namespace's writer session
    /// for the live head, as a `strong` read would. Without a position that
    /// the check confirms, the live head is confirmed as a `strong` read
    /// confirms it.
    pub(crate) async fn pinned_read_at_created_snapshot(
        &self,
        namespace_id: &NamespaceId,
        created: &VerifiedSnapshot,
    ) -> Result<PinnedRead> {
        let checked_position = self.record_writer_position_check(namespace_id, created.verified());
        let live = match checked_position {
            Some(position) => {
                self.inner.instruments.read_head(ReadHeadSource::Position);
                self.read_context(position.basis(), Some(Arc::clone(position.tail())))?
            }
            None => {
                self.current_read_context(namespace_id, Consistency::Strong)
                    .await?
            }
        };
        let basis = self
            .namespace_store(namespace_id)
            .load_created_snapshot_read_basis(live.read_basis().head(), created.record().clone())
            .await
            .map_err(Error::from)?;
        Ok(self.pinned_read_at_basis(namespace_id, basis, live))
    }

    fn pinned_read_at_basis(
        &self,
        namespace_id: &NamespaceId,
        basis: SnapshotReadBasis,
        live: RuntimeReadContext,
    ) -> PinnedRead {
        PinnedRead {
            engine: self.reader_engine(namespace_id),
            context: RuntimeReadContext::at_snapshot(basis, live),
        }
    }

    /// Returns the namespace's current head as [`HeadConfirmation::View`]
    /// confirms it, for an active or a deleted namespace, `namespace_not_found`
    /// for a namespace that's missing or initializing, and `namespace_deleted`
    /// for a retired namespace.
    /// An upload's abort and a snapshot's deletion use it, because LoonFS
    /// still aborts uploads and deletes snapshots in a deleted namespace.
    pub(crate) async fn current_head_of_created_namespace(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<ReadBasis> {
        self.with_current_head(namespace_id, HeadConfirmation::View, |basis, _| match basis
            .read_basis()
            .head()
            .status
        {
            NamespaceStatus::Initializing {} => Err(Error::from(CoreError::NamespaceNotFound {
                namespace_id: namespace_id.clone(),
            })),
            NamespaceStatus::Active {} | NamespaceStatus::Deleted { .. } => {
                Ok(basis.read_basis().clone())
            }
        })
        .await
    }

    /// Drops the namespace's cached head, so the next read that doesn't start
    /// from a writer position loads the namespace by discovery, whatever its
    /// consistency (see
    /// [`HeadAndWalTailCache::invalidate_head`](loonfs_core::cache::HeadAndWalTailCache::invalidate_head)).
    /// The position of the namespace's writer session stays, because only
    /// the session's own queues change it.
    ///
    /// Cached WAL-tail projections stay. A tail is keyed by namespace,
    /// manifest number, and head sequence, and that key identifies one
    /// immutable fact: a namespace id identifies one lifetime, a manifest
    /// number that a read takes as current identifies one manifest (a put
    /// that writes other bytes at a number that a collection emptied is at
    /// or below the manifest boundary, so no read takes that manifest as
    /// current), each WAL number identifies one object that is never
    /// replaced or recreated, a fence adds no rows, and a read inserts only
    /// a tail it read from the store or extended with WAL objects it read. The tail
    /// that a writer session's position ends with (see
    /// [`ReadPositionSlot::end_as_cached_head`] and
    /// [`ReadPositionSlot::discard`]) is the tail of a head that the session
    /// wrote. A tail whose key the confirmed head no longer uses is never
    /// wrong, only unused, and recency evicts it.
    pub(crate) fn invalidate_namespace_read_cache(&self, namespace_id: &NamespaceId) {
        let _span = phase_span!(self, Phase::UpdateCache, namespace_id).entered();
        self.inner
            .head_and_wal_tail_cache
            .invalidate_head(namespace_id);
    }
}

/// Returns the head that a load observed at `observed` read, with the
/// anchor's check and its head confirmed at that observation.
fn cached_head(anchor: &NamespaceReadAnchor, observed: Observation) -> CachedHead {
    CachedHead::new(anchor.held_basis(), observed)
}

/// The head gates of a runtime's namespaces, kept weakly, so a gate that
/// nothing keeps is dropped.
///
/// A lookup that finds a live gate is one hash probe. A lookup that creates
/// a gate removes the entries of dropped gates only once the table has twice
/// the entries it had after the last removal, so creating N gates costs
/// O(N) in all, and the table has at most twice the live gates that it had
/// at the last removal, or two entries. A scan of the table visits every
/// slot that the table has allocated, not only its entries, so a removal
/// also shrinks the allocation to the remaining entries.
#[derive(Default)]
pub(super) struct HeadGates {
    gates: HashMap<NamespaceId, Weak<tokio::sync::RwLock<()>>>,
    /// The number of entries after the last removal of dropped gates.
    pruned_len: usize,
}

impl HeadGates {
    fn get_or_create(&mut self, namespace_id: &NamespaceId) -> Arc<tokio::sync::RwLock<()>> {
        if let Some(gate) = self.gates.get(namespace_id).and_then(Weak::upgrade) {
            return gate;
        }
        if self.gates.len() >= 2 * self.pruned_len.max(1) {
            self.gates.retain(|_, gate| gate.strong_count() > 0);
            self.gates.shrink_to_fit();
            self.pruned_len = self.gates.len();
        }
        let gate = Arc::default();
        self.gates
            .insert(namespace_id.clone(), Arc::downgrade(&gate));
        gate
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::NamespaceId;

    /// Checks that the gate table doesn't grow without bound when gates are
    /// created and dropped, and keeps the live ones.
    #[test]
    fn the_gate_table_stays_bounded_as_gates_come_and_go() {
        let mut table = HeadGates::default();
        let namespace = |index: usize| NamespaceId::parse(format!("ns-{index}")).expect("id");
        let live: Vec<_> = (0..10)
            .map(|index| table.get_or_create(&namespace(index)))
            .collect();
        for index in 10..10_000 {
            drop(table.get_or_create(&namespace(index)));
            assert!(
                table.gates.len() <= 2 * live.len() + 1,
                "{}",
                table.gates.len()
            );
        }
        for (index, gate) in live.iter().enumerate() {
            assert!(Arc::ptr_eq(gate, &table.get_or_create(&namespace(index))));
        }
    }
    /// Checks that the table shrinks once many live gates are dropped, so
    /// each later removal of dropped gates scans a table the size of the live
    /// gates, and not one the size of the old peak.
    #[test]
    fn the_gate_table_shrinks_after_its_live_gates_are_dropped() {
        let mut table = HeadGates::default();
        let namespace = |index: usize| NamespaceId::parse(format!("ns-{index}")).expect("id");
        let peak: Vec<_> = (0..10_000)
            .map(|index| table.get_or_create(&namespace(index)))
            .collect();
        drop(peak);
        for index in 10_000..20_000 {
            drop(table.get_or_create(&namespace(index)));
        }
        assert!(
            table.gates.capacity() < 64,
            "the table keeps room for {} entries after its gates were dropped",
            table.gates.capacity()
        );
    }
}
