//! [`NamespaceStore`]: one namespace's object store with the caches, clocks,
//! content and upload write permits, run policy, and inline tail limit that its
//! operations use. Each operation is a method in the module that implements
//! it.

use crate::engine::RuntimeReadContext;
use crate::namespace::basis::ReadBasis;
use crate::namespace::head_cache::HeadAndWalTailCache;
use crate::namespace::state::NamespaceReadState;
use crate::object_cache::ObjectCache;
use crate::permits::Permits;
use crate::segment::{MetadataRunPolicy, MetadataSegmentCache};
use crate::time::OperationClock;
use loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;
use loonfs_types::{MonotonicTimer, NamespaceId, WallClock};
use std::sync::Arc;

/// One namespace's object store, with the segment cache, clocks, content
/// and upload write permits, run policy, and inline tail limit that the namespace's
/// operations use.
#[derive(Debug, Clone)]
pub struct NamespaceStore<S> {
    pub(crate) store: S,
    pub(crate) namespace_id: NamespaceId,
    /// The decoded segment blocks that reads, folds, and compactions go
    /// through.
    pub(crate) segment_cache: Arc<MetadataSegmentCache>,
    /// The projected WAL tails that reads take instead of replaying the WAL.
    pub(crate) head_and_wal_tail_cache: Arc<HeadAndWalTailCache>,
    /// The content objects that file reads take before the store.
    pub(crate) object_cache: Arc<ObjectCache>,
    /// The clock behind every timestamp an operation records.
    pub(crate) wall_clock: Arc<dyn WallClock>,
    /// The timer behind every operation clock and observation.
    pub(crate) timer: Arc<dyn MonotonicTimer>,
    /// Where the engine's own content writes take their permits: folds,
    /// validation, merges, and direct downloads, which wait only for the
    /// store.
    pub(crate) content_writes: Arc<Permits>,
    /// Where staging a caller's bytes takes its permit. A streamed upload
    /// keeps its permit while the caller sends the body, so these permits are
    /// apart from `content_writes`, and a slow caller never keeps the
    /// engine's content writes waiting.
    pub(crate) upload_writes: Arc<Permits>,
    /// The budgets that folds and compactions run under.
    pub(crate) run_policy: MetadataRunPolicy,
    /// The inline content bytes of an unfolded tail at which publications
    /// stop (see [`DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES`]).
    ///
    /// [`DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES`]: crate::limits::DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES
    pub(crate) inline_content_tail_limit_bytes: usize,
    /// The runtime's inline threshold: the most bytes that a fold keeps in a
    /// chain's layout row before it writes them to an object (format spec,
    /// "Publishing a manifest"), and the largest copy or restore whose bytes
    /// a commit includes.
    pub(crate) inline_content_threshold_bytes: usize,
}

impl<S> NamespaceStore<S> {
    /// Returns the components of `namespace_id` in `store`.
    #[allow(
        clippy::too_many_arguments,
        reason = "each component is required, and each has its own type"
    )]
    pub fn new(
        store: S,
        namespace_id: NamespaceId,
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
        assert!(
            inline_content_threshold_bytes <= MAX_WAL_INLINE_CONTENT_BYTES,
            "the runtime's configuration bounds the inline threshold by the largest piece"
        );
        Self {
            store,
            namespace_id,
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

    /// Returns the same components for `namespace_id`, over a borrow of this
    /// store, such as for a fork's target.
    pub fn with_namespace(&self, namespace_id: NamespaceId) -> NamespaceStore<&S> {
        NamespaceStore {
            store: &self.store,
            namespace_id,
            segment_cache: Arc::clone(&self.segment_cache),
            head_and_wal_tail_cache: Arc::clone(&self.head_and_wal_tail_cache),
            object_cache: Arc::clone(&self.object_cache),
            wall_clock: Arc::clone(&self.wall_clock),
            timer: Arc::clone(&self.timer),
            content_writes: Arc::clone(&self.content_writes),
            upload_writes: Arc::clone(&self.upload_writes),
            run_policy: self.run_policy,
            inline_content_tail_limit_bytes: self.inline_content_tail_limit_bytes,
            inline_content_threshold_bytes: self.inline_content_threshold_bytes,
        }
    }

    /// Starts the clock of one operation at the current times of the wall
    /// clock and the timer.
    pub fn start_clock(&self) -> OperationClock {
        OperationClock::start(self.wall_clock.now_ms(), Arc::clone(&self.timer))
    }

    /// Returns the namespace these components belong to.
    pub fn namespace_id(&self) -> &NamespaceId {
        &self.namespace_id
    }

    /// Returns `head` after checking that it's a head of this store's
    /// namespace. The check compares only the namespace ID, so a head of
    /// this namespace passes whatever its status.
    ///
    /// Panics when `head` is another namespace's head. That's a bug in the
    /// caller, and without the panic this store would read or write the other
    /// namespace's objects through this namespace's caches and permits.
    pub(crate) fn own_head<'a>(&self, head: &'a NamespaceReadState) -> &'a NamespaceReadState {
        assert_eq!(
            head.namespace_id, self.namespace_id,
            "a namespace store should act only on its own namespace's head"
        );
        head
    }

    /// Returns the head and metadata basis that `context` reads, after
    /// checking the head with [`Self::own_head`].
    pub(crate) fn context_read_basis<'a>(&self, context: &'a RuntimeReadContext) -> &'a ReadBasis {
        let read_basis = context.read_basis();
        self.own_head(&read_basis.head);
        read_basis
    }
}
