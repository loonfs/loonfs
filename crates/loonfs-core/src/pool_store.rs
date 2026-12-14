//! [`PoolStore`]: one pool's object store with the caches, clocks, content
//! and upload write permits, run policy, inline tail limit, and inline
//! threshold that its members use.

use crate::namespace::head_cache::HeadAndWalTailCache;
use crate::namespace::store::NamespaceStore;
use crate::object_cache::ObjectCache;
use crate::permits::Permits;
use crate::segment::{MetadataRunPolicy, MetadataSegmentCache};
use crate::time::OperationClock;
use loonfs_types::{MonotonicTimer, NamespaceId, PoolId, WallClock};
use std::sync::Arc;

/// One pool's object store, with the components that a member's
/// [`NamespaceStore`] is built from.
#[derive(Debug, Clone)]
pub struct PoolStore<S> {
    pub(crate) store: S,
    pub(crate) pool_id: PoolId,
    /// The decoded segment blocks that member reads go through.
    pub(crate) segment_cache: Arc<MetadataSegmentCache>,
    pub(crate) head_and_wal_tail_cache: Arc<HeadAndWalTailCache>,
    pub(crate) object_cache: Arc<ObjectCache>,
    pub(crate) wall_clock: Arc<dyn WallClock>,
    pub(crate) timer: Arc<dyn MonotonicTimer>,
    pub(crate) content_writes: Arc<Permits>,
    pub(crate) upload_writes: Arc<Permits>,
    pub(crate) run_policy: MetadataRunPolicy,
    pub(crate) inline_content_tail_limit_bytes: usize,
    pub(crate) inline_content_threshold_bytes: usize,
}

impl<S> PoolStore<S> {
    /// Returns the components of `pool_id` in `store`.
    #[allow(
        clippy::too_many_arguments,
        reason = "each component is required, and each has its own type"
    )]
    pub fn new(
        store: S,
        pool_id: PoolId,
        segment_cache: Arc<MetadataSegmentCache>,
        head_and_wal_tail_cache: Arc<HeadAndWalTailCache>,
        object_cache: Arc<ObjectCache>,
        wall_clock: Arc<dyn WallClock>,
        timer: Arc<dyn MonotonicTimer>,
        content_writes: Arc<Permits>,
        upload_writes: Arc<Permits>,
        run_policy: MetadataRunPolicy,
        inline_content_tail_limit_bytes: usize,
        inline_content_threshold_bytes: usize,
    ) -> Self {
        Self {
            store,
            pool_id,
            segment_cache,
            head_and_wal_tail_cache,
            object_cache,
            wall_clock,
            timer,
            content_writes,
            upload_writes,
            run_policy,
            inline_content_tail_limit_bytes,
            inline_content_threshold_bytes,
        }
    }

    /// Returns the components of `namespace_id`, a member of the pool, over a
    /// borrow of this store.
    pub(crate) fn member(&self, namespace_id: NamespaceId) -> NamespaceStore<&S> {
        NamespaceStore::new(
            &self.store,
            namespace_id,
            Arc::clone(&self.segment_cache),
            Arc::clone(&self.head_and_wal_tail_cache),
            Arc::clone(&self.object_cache),
            Arc::clone(&self.wall_clock),
            Arc::clone(&self.timer),
            Arc::clone(&self.content_writes),
            Arc::clone(&self.upload_writes),
            self.run_policy,
            self.inline_content_tail_limit_bytes,
            self.inline_content_threshold_bytes,
        )
    }

    /// Starts the clock of one operation at the current times of the wall
    /// clock and the timer.
    pub fn start_clock(&self) -> OperationClock {
        OperationClock::start(self.wall_clock.now_ms(), Arc::clone(&self.timer))
    }

    /// Returns the pool these components belong to.
    pub fn pool_id(&self) -> &PoolId {
        &self.pool_id
    }
}
