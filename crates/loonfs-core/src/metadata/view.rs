//! [`MetadataView`]: seq-scoped metadata lookups over manifest segments
//! combined with the WAL tail.

use super::durable_cache::{DurableVisibilityCache, DurableVisibilityCacheInner, SharedRows};
use super::loaded_rows::{AnswersOf, LoadedRows};
use super::manifest_index;
use super::manifest_tail_combiner::{ManifestPage, ManifestTailCombiner, TieOrder};
use super::tail_rows::{TailFamily, TailRows};
use super::view_session::{LeafRevisionPreload, MetadataViewSession};
use super::visibility::{self, MetadataVisibilityReads, VisiblePathWalk};
use crate::error::{CoreError, Result};
use crate::heap_bytes::HeapBytes;
use crate::limits::MAX_INODES_PER_LOAD;
use crate::manifest::error::ManifestLoadError;
use crate::metadata::{
    AccessRevisionRecord, CommitReceiptRecord, ContentLayoutRecord, DirentryBindingRecord,
    InodeRecord, MetadataState, ResolvedVisiblePath, SubtreeTombstoneRecord,
};
use crate::segment::{
    BlocksPerRefill, CacheOnlyStore, KeyBlockLoad, LookupKey, RunsRead, VerifiedMetadataSegments,
};
use crate::wal::ProjectedWalTail;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{
    lookup_keys, MergeIndexRecord, MetadataRow, MetadataRowFamily,
};
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::format::wal::WalCommitPayload;
use loonfs_types::{AbsolutePath, CommitId, CommitSeq, InodeId, NameKey, NamespaceId};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

pub(crate) struct MetadataSourceStack<'a, 'store, S: ObjectStore + ?Sized> {
    overlay: Option<&'a MetadataState>,
    batch_accepted: Option<&'a MetadataState>,
    wal_tail: Option<&'a ProjectedWalTail>,
    manifest: &'a VerifiedMetadataSegments<'store, S>,
    durable_cache: Option<&'a DurableVisibilityCache>,
    loaded_rows: LoadedRowsUse<'a>,
}

/// The use that a view makes of a request's loaded rows (see [`LoadedRows`]).
#[derive(Clone, Copy)]
enum LoadedRowsUse<'a> {
    /// The view has no loaded rows.
    NoRows,
    /// A manifest lookup through the view uses the rows' answer for its key
    /// when the rows have one, and the view keeps nothing in the rows. A
    /// request's plan reads its rows this way.
    Read(&'a LoadedRows),
    /// A manifest lookup through the view uses the rows' answer for its key
    /// when the rows have one, and otherwise keeps the answer that it reads
    /// in the rows. A request's load fills its rows this way.
    Fill(&'a LoadedRows),
}

/// Inodes whose rows' blocks [`MetadataView::load_inode_rows`] chooses in
/// one step, before it checks its limit on decoded bytes.
///
/// A load checks its limit after each step, so it can pass the limit by the
/// blocks of one step. A step chooses, for each of its inodes, in each view
/// and each family, at most two blocks in each run that the family's lookup
/// reads: the block where the inode's key falls, in the segment where the
/// key's rows start, and the next block of that segment when the key's rows
/// can continue past the first block. The step is kept small so that this
/// overshoot is small. For example, 16 inodes whose rows are each in a block
/// of their own in six families choose 96 blocks in one run of one view,
/// about 6 MiB at the 64 KiB data-block target, and 64 such inodes would
/// choose 24 MiB. A view whose lookups read every run can choose that much
/// again in each run.
///
/// Small steps cost little. A step loads the filters and indexes of the
/// segments that its keys fall in through the read's memo, and the inodes
/// of the next step fall in mostly the same segments, so each step after
/// the first finds most of its filters and indexes in the memo (or in the
/// block cache, when the memo has evicted them) and sends no request for
/// them.
pub(crate) const INODES_PER_LOAD_STEP: usize = 16;

/// A row family whose keys start with an inode ID, so the rows of inodes in
/// ID order are in key order (see [`MetadataView::load_inode_rows`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InodeRowFamily {
    /// The inode's row, looked up by its exact key.
    Inodes,
    /// The inode's binding rows in its parents, under the inode's prefix of
    /// the `direntry_bindings_by_child` family.
    ParentBindings,
    /// The tombstone events of the subtree that the inode is the root of.
    Tombstones,
    FileRevisions,
    AttributesRevisions,
    AccessRevisions,
}

impl InodeRowFamily {
    /// The families whose rows a merge reads for one inode's state.
    const ALL: [Self; 6] = [
        Self::Inodes,
        Self::ParentBindings,
        Self::Tombstones,
        Self::FileRevisions,
        Self::AttributesRevisions,
        Self::AccessRevisions,
    ];

    fn row_family(self) -> MetadataRowFamily {
        match self {
            Self::Inodes => MetadataRowFamily::Inodes,
            Self::ParentBindings => MetadataRowFamily::DirentryBindingsByChild,
            Self::Tombstones => MetadataRowFamily::Tombstones,
            Self::FileRevisions => MetadataRowFamily::FileRevisions,
            Self::AttributesRevisions => MetadataRowFamily::AttributesRevisions,
            Self::AccessRevisions => MetadataRowFamily::AccessRevisions,
        }
    }

    /// Returns the key that a lookup of `inode_id`'s rows in this family
    /// reads.
    fn lookup_key(self, inode_id: InodeId) -> LookupKey {
        match self {
            Self::Inodes => LookupKey::exact(lookup_keys::inode_key(inode_id)),
            Self::ParentBindings => LookupKey::prefix(
                lookup_keys::direntry_child_prefix(inode_id),
                lookup_keys::direntry_child_probe(inode_id),
            ),
            Self::Tombstones => LookupKey::prefix(
                lookup_keys::tombstone_prefix(inode_id),
                lookup_keys::tombstone_probe(inode_id),
            ),
            Self::FileRevisions => LookupKey::prefix(
                lookup_keys::revision_prefix(inode_id),
                lookup_keys::revision_probe(inode_id),
            ),
            Self::AttributesRevisions => LookupKey::prefix(
                lookup_keys::attributes_prefix(inode_id),
                lookup_keys::attributes_probe(inode_id),
            ),
            Self::AccessRevisions => LookupKey::prefix(
                lookup_keys::access_prefix(inode_id),
                lookup_keys::access_probe(inode_id),
            ),
        }
    }
}

pub(crate) struct MetadataView<'a, 'store, S: ObjectStore + ?Sized> {
    visible_seq: CommitSeq,
    sources: MetadataSourceStack<'a, 'store, S>,
}

#[async_trait::async_trait]
impl<S: ObjectStore + ?Sized> crate::storage::content_location::LayoutLookup
    for MetadataView<'_, '_, S>
{
    async fn content_layout(
        &self,
        content_id: &loonfs_types::ContentId,
    ) -> Result<Option<ContentLayoutRecord>> {
        self.content_layout(content_id).await
    }

    async fn basis_content_layout(
        &self,
        content_id: &loonfs_types::ContentId,
    ) -> Result<Option<ContentLayoutRecord>> {
        super::manifest_index::content_layout(self.sources.manifest, content_id).await
    }
}

impl<S: ObjectStore + ?Sized> Copy for MetadataSourceStack<'_, '_, S> {}

impl<S: ObjectStore + ?Sized> Clone for MetadataSourceStack<'_, '_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: ObjectStore + ?Sized> Copy for MetadataView<'_, '_, S> {}

impl<S: ObjectStore + ?Sized> Clone for MetadataView<'_, '_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'a, 'store, S: ObjectStore + ?Sized> MetadataView<'a, 'store, S> {
    /// Creates a view of `base`'s rows over `manifest`, for a test that
    /// builds its rows in memory.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn in_memory(
        manifest: &'a VerifiedMetadataSegments<'store, S>,
        base: &'a ProjectedWalTail,
        overlay: Option<&'a MetadataState>,
        visible_seq: CommitSeq,
    ) -> Self {
        Self {
            visible_seq,
            sources: MetadataSourceStack {
                overlay,
                batch_accepted: None,
                wal_tail: Some(base),
                manifest,
                durable_cache: None,
                loaded_rows: LoadedRowsUse::NoRows,
            },
        }
    }

    /// Creates a view of a manifest's segments and the WAL tail replayed
    /// above them, at `visible_seq`, which can be below the tail's head and
    /// below the manifest's head. The view's retention floor is the
    /// manifest's.
    pub(crate) fn over_loaded_basis(
        segments: &'a VerifiedMetadataSegments<'store, S>,
        wal_tail: &'a ProjectedWalTail,
        visible_seq: CommitSeq,
    ) -> Self {
        Self {
            visible_seq,
            sources: MetadataSourceStack {
                overlay: None,
                batch_accepted: None,
                wal_tail: Some(wal_tail),
                manifest: segments,
                durable_cache: None,
                loaded_rows: LoadedRowsUse::NoRows,
            },
        }
    }

    /// Creates a view containing only one manifest, at its folded head.
    ///
    /// Unlike [`Self::over_loaded_basis`], this view does not replay the current
    /// WAL tail, so later commits can't affect the result. Tests use it to
    /// read one manifest's rows at a sequence.
    #[cfg(test)]
    pub(crate) fn over_manifest_segments(
        segments: &'a VerifiedMetadataSegments<'store, S>,
        folded_head_seq: CommitSeq,
    ) -> Self {
        Self {
            visible_seq: folded_head_seq,
            sources: MetadataSourceStack {
                overlay: None,
                batch_accepted: None,
                wal_tail: None,
                manifest: segments,
                durable_cache: None,
                loaded_rows: LoadedRowsUse::NoRows,
            },
        }
    }

    pub(crate) fn with_overlay<'view>(
        &'view self,
        overlay: Option<&'view MetadataState>,
        batch_accepted: &'view MetadataState,
        visible_seq: CommitSeq,
    ) -> MetadataView<'view, 'store, S> {
        MetadataView {
            visible_seq,
            sources: MetadataSourceStack {
                overlay,
                batch_accepted: Some(batch_accepted),
                wal_tail: self.sources.wal_tail,
                manifest: self.sources.manifest,
                durable_cache: self.sources.durable_cache,
                loaded_rows: self.sources.loaded_rows,
            },
        }
    }

    pub(crate) fn visible_seq(&self) -> CommitSeq {
        self.visible_seq
    }

    /// Returns this view's sources at `visible_seq`, at or below this view's
    /// sequence, without the durable cache, which keeps only the newest rows,
    /// and without loaded rows, which answer only for a view at or above the
    /// manifest's head.
    pub(crate) fn at_seq(&self, visible_seq: CommitSeq) -> MetadataView<'a, 'store, S> {
        assert!(
            visible_seq <= self.visible_seq,
            "a view at an earlier sequence is at or below the view it comes from"
        );
        MetadataView {
            visible_seq,
            sources: MetadataSourceStack {
                overlay: self.sources.overlay,
                batch_accepted: self.sources.batch_accepted,
                wal_tail: self.sources.wal_tail,
                manifest: self.sources.manifest,
                durable_cache: None,
                loaded_rows: LoadedRowsUse::NoRows,
            },
        }
    }

    /// The view's retention floor, which is its manifest's
    /// `retention_floor_seq` (format spec, "Replaying the visible WAL"). A deletion at or below it has expired in the view.
    pub(crate) fn retention_floor_seq(&self) -> CommitSeq {
        self.sources
            .manifest
            .manifest()
            .payload()
            .retention_floor_seq
    }

    /// Attaches a cache for durable lookups performed during one batch.
    ///
    /// Use it only when every derived view has a `visible_seq` at or after the
    /// sequence used to load the durable layers. Overlay rows are still applied
    /// separately for each lookup. The cache keeps only the manifest's newest
    /// row of each edge and of each tombstone root, so it doesn't have the
    /// older row that a view below the manifest's head would read.
    pub(crate) fn with_durable_cache(
        mut self,
        durable_cache: &'a DurableVisibilityCache,
    ) -> MetadataView<'a, 'store, S> {
        assert!(
            self.visible_seq >= self.sources.manifest.manifest().payload().head_seq,
            "a view with a durable cache is at or above its manifest's head"
        );
        self.sources.durable_cache = Some(durable_cache);
        self
    }

    /// Attaches a request's loaded rows for the request's plan. A manifest
    /// lookup through the view uses the rows' answer for its key when the
    /// rows have one, and the view keeps nothing in the rows (see
    /// [`LoadedRows`]).
    pub(crate) fn with_loaded_rows(
        self,
        loaded_rows: &'a LoadedRows,
    ) -> MetadataView<'a, 'store, S> {
        self.attach_loaded_rows(LoadedRowsUse::Read(loaded_rows))
    }

    /// Attaches a request's loaded rows for the request's load. A manifest
    /// lookup through the view uses the rows' answer for its key when the
    /// rows have one, and otherwise keeps the answer that it reads in the
    /// rows (see [`LoadedRows`]).
    pub(crate) fn with_rows_to_load(
        self,
        loaded_rows: &'a LoadedRows,
    ) -> MetadataView<'a, 'store, S> {
        self.attach_loaded_rows(LoadedRowsUse::Fill(loaded_rows))
    }

    fn attach_loaded_rows(mut self, loaded_rows: LoadedRowsUse<'a>) -> MetadataView<'a, 'store, S> {
        assert!(
            self.visible_seq >= self.sources.manifest.manifest().payload().head_seq,
            "a view with loaded rows is at or above its manifest's head"
        );
        self.sources.loaded_rows = loaded_rows;
        self
    }

    /// Returns the answer for `key` in the manifest's segments. When the
    /// view's loaded rows have the answer, the function returns it, and
    /// otherwise it returns the answer that `read()` reads from the segments,
    /// which a view that fills its rows keeps in them.
    ///
    /// The function takes a closure that makes the read, because an async
    /// function that takes a future as an argument stores that future twice
    /// in its own future.
    pub(super) async fn manifest_answer<K, V, F>(
        &self,
        answers_of: AnswersOf<K, V>,
        key: K,
        read: impl FnOnce() -> F,
    ) -> Result<V>
    where
        K: Eq + std::hash::Hash + HeapBytes,
        V: Clone + HeapBytes,
        F: Future<Output = Result<V>>,
    {
        let manifest = self.sources.manifest.manifest();
        if let LoadedRowsUse::Read(loaded_rows) | LoadedRowsUse::Fill(loaded_rows) =
            self.sources.loaded_rows
        {
            if let Some(answer) = loaded_rows.answer(manifest, answers_of, &key) {
                return Ok(answer);
            }
        }
        let answer = read().await?;
        if let LoadedRowsUse::Fill(loaded_rows) = self.sources.loaded_rows {
            loaded_rows.keep(manifest, answers_of, key, answer.clone());
        }
        Ok(answer)
    }

    pub(super) fn row_states(&self) -> impl Iterator<Item = &'a MetadataState> + '_ {
        self.overlay_states().chain(self.durable_row_states())
    }

    fn overlay_states(&self) -> impl Iterator<Item = &'a MetadataState> + '_ {
        [self.sources.overlay, self.sources.batch_accepted]
            .into_iter()
            .flatten()
    }

    /// Returns a merge of the view's rows of `F` whose keys are at or after
    /// `lower_bound` and before `upper_bound`, at or below the view's
    /// sequence.
    pub(super) fn tail_rows<F: TailFamily>(
        &self,
        lower_bound: &str,
        upper_bound: Option<&str>,
    ) -> TailRows<'a, F> {
        let visible_seq = self.visible_seq;
        let chunks = self
            .sources
            .wal_tail
            .into_iter()
            .flat_map(move |tail| tail.visible_chunks(visible_seq))
            .map(|chunk| (&chunk.rows, Some(&chunk.orders)));
        TailRows::new(
            self.overlay_states()
                .map(|state| (state, None))
                .chain(chunks),
            lower_bound,
            upper_bound,
            visible_seq,
        )
    }

    fn durable_row_states(&self) -> impl Iterator<Item = &'a MetadataState> + '_ {
        let visible_seq = self.visible_seq;
        self.sources
            .wal_tail
            .into_iter()
            .flat_map(move |tail| tail.row_states(visible_seq))
    }

    pub(crate) fn manifest_segments(&self) -> &'a VerifiedMetadataSegments<'store, S> {
        self.sources.manifest
    }

    /// Returns this view over `segments`, the cache-only segments of its
    /// manifest (see [`VerifiedMetadataSegments::cache_only`]), at the same
    /// sequence over the same overlays and WAL tail. The view reads the
    /// request's loaded rows without adding to them, and has no durable
    /// cache, which its lookups would fill, so a lookup through it keeps no
    /// answer, and only the block memo of `segments` keeps the blocks that
    /// it read. It sends no request, but it can still insert a segment's
    /// filter into the block cache when the manifest holds the filter
    /// inline, because that needs no request.
    pub(crate) fn cache_only<'b>(
        &self,
        segments: &'b VerifiedMetadataSegments<'b, CacheOnlyStore>,
    ) -> MetadataView<'b, 'b, CacheOnlyStore>
    where
        'a: 'b,
    {
        let loaded_rows = match self.sources.loaded_rows {
            LoadedRowsUse::Read(rows) | LoadedRowsUse::Fill(rows) => LoadedRowsUse::Read(rows),
            LoadedRowsUse::NoRows => LoadedRowsUse::NoRows,
        };
        MetadataView {
            visible_seq: self.visible_seq,
            sources: MetadataSourceStack {
                overlay: self.sources.overlay,
                batch_accepted: self.sources.batch_accepted,
                wal_tail: self.sources.wal_tail,
                manifest: segments,
                durable_cache: None,
                loaded_rows,
            },
        }
    }

    /// Returns the rows of one key that a caller needs to find the key's
    /// newest row at the view's visible sequence.
    ///
    /// The manifest contributes every row that `fetch` reads. A row state (the
    /// rows of one WAL tail chunk, of the batch's earlier commits, or of the
    /// commit being validated) contributes only its newest row of the key when
    /// all of its rows are at or below the visible sequence, and `newest_in`
    /// reads that row from the state's index. Any other row state contributes
    /// each row that `matches` selects.
    ///
    /// Without the index, every lookup would read every row of the WAL tail
    /// and of the batch's earlier commits. Both sets of rows grow with the
    /// batch size, and commit validation makes several lookups per commit, so
    /// a batch's validation cost would grow with the square of its size.
    pub(super) async fn shared_rows<T, K>(
        &self,
        select_map: fn(&mut DurableVisibilityCacheInner) -> &mut HashMap<K, Arc<Vec<T>>>,
        key: K,
        fetch: Pin<Box<dyn Future<Output = Result<Vec<T>>> + Send + '_>>,
        rows_of: fn(&MetadataState) -> &[T],
        matches: impl Fn(&T) -> bool,
        newest_in: impl Fn(&MetadataState) -> Option<T>,
    ) -> Result<SharedRows<T>>
    where
        T: Clone,
        K: Clone + Eq + std::hash::Hash,
    {
        let visible_seq = self.visible_seq;
        let state_rows = |state: &MetadataState, rows: &mut Vec<T>| {
            if state.indexed_seq() <= visible_seq {
                rows.extend(newest_in(state));
            } else {
                rows.extend(rows_of(state).iter().filter(|row| matches(row)).cloned());
            }
        };
        let durable = if let Some(cached) = self
            .sources
            .durable_cache
            .and_then(|cache| cache.get(select_map, &key))
        {
            cached
        } else {
            let mut durable = fetch.await?;
            for state in self.durable_row_states() {
                state_rows(state, &mut durable);
            }
            let durable = Arc::new(durable);
            if let Some(cache) = self.sources.durable_cache {
                cache.insert(select_map, key, Arc::clone(&durable));
            }
            durable
        };
        let mut overlay = Vec::new();
        for state in self.overlay_states() {
            state_rows(state, &mut overlay);
        }
        Ok(SharedRows { durable, overlay })
    }
}

impl<'a, 'store, S: ObjectStore + ?Sized> MetadataView<'a, 'store, S> {
    /// Adapts this view to [`MetadataVisibilityReads`] so composite visibility
    /// rules remain centralized in [`super::visibility`].
    ///
    /// `MetadataView` is `Copy`, so the adapter owns a copy instead of borrowing
    /// `self`.
    pub(crate) fn reads(&self) -> MetadataViewReads<'a, 'store, S> {
        MetadataViewReads { view: *self }
    }

    /// Opens a fresh session over this view; the view is `Copy`, so the
    /// session owns its copy.
    pub(crate) fn session(self) -> MetadataViewSession<'a, 'store, S> {
        self.session_with(BlocksPerRefill::One)
    }

    /// Opens a fresh session whose lookups of an inode's rows fetch the
    /// manifest's blocks in refills of `blocks_per_refill`.
    ///
    /// A diff page opens its session with [`BlocksPerRefill::ReadAhead`],
    /// because it looks up the rows of each inode that its commits touch,
    /// and the inodes that consecutive commits touch often have their rows in
    /// the blocks that follow.
    pub(crate) fn session_with(
        self,
        blocks_per_refill: BlocksPerRefill,
    ) -> MetadataViewSession<'a, 'store, S> {
        MetadataViewSession::new(self, blocks_per_refill)
    }

    /// Returns whether the directory has at least one visible child.
    ///
    /// The lookup requests a single-entry page, so its work does not grow with
    /// the directory's total size.
    pub(crate) async fn has_visible_children(&self, parent_inode_id: InodeId) -> Result<bool> {
        let mut session = self.session();
        Ok(!session
            .visible_children_page_by_name_key(parent_inode_id, None, 1)
            .await?
            .is_empty())
    }

    pub(crate) async fn resolve_visible_path(
        &self,
        absolute_path: &AbsolutePath,
    ) -> Result<ResolvedVisiblePath> {
        self.session()
            .resolve_visible_path(absolute_path, LeafRevisionPreload::Skip)
            .await
    }

    /// Walks `absolute_path` from the root to its inode, or to the first
    /// component that has no visible child.
    pub(crate) async fn walk_visible_path(
        &self,
        absolute_path: &AbsolutePath,
    ) -> Result<VisiblePathWalk> {
        self.session()
            .walk_visible_path(absolute_path, LeafRevisionPreload::Skip)
            .await
    }

    pub(crate) async fn visible_child(
        &self,
        parent_inode_id: InodeId,
        name_key: &NameKey,
    ) -> Result<Option<DirentryBindingRecord>> {
        visibility::visible_child(&mut self.reads(), parent_inode_id, name_key).await
    }

    pub(crate) async fn visible_inode(&self, inode_id: InodeId) -> Result<Option<InodeRecord>> {
        visibility::visible_inode(&mut self.reads(), inode_id).await
    }

    pub(crate) async fn inode_at_seq(&self, inode_id: InodeId) -> Result<Option<InodeRecord>> {
        self.inode_at_seq_with(inode_id, BlocksPerRefill::One).await
    }

    /// Returns the same result as [`Self::inode_at_seq`], but fetches the
    /// manifest's blocks in refills of `blocks_per_refill`.
    pub(crate) async fn inode_at_seq_with(
        &self,
        inode_id: InodeId,
        blocks_per_refill: BlocksPerRefill,
    ) -> Result<Option<InodeRecord>> {
        if let Some(inode) = self
            .overlay_states()
            .find_map(|state| state.inode_at_seq(inode_id, self.visible_seq()))
        {
            return Ok(Some(inode));
        }
        if let Some(cache) = self.sources.durable_cache {
            if let Some(cached) = cache.get(|inner| &mut inner.inodes, &inode_id) {
                return Ok(cached);
            }
        }
        let mut durable = self
            .durable_row_states()
            .find_map(|state| state.inode_at_seq(inode_id, self.visible_seq()));
        if durable.is_none() {
            durable = self
                .manifest_answer(
                    |answers| &mut answers.inodes,
                    inode_id,
                    move || {
                        manifest_index::inode_at_seq(
                            self.manifest_segments(),
                            inode_id,
                            self.visible_seq(),
                            blocks_per_refill,
                        )
                    },
                )
                .await?;
        }
        if let Some(cache) = self.sources.durable_cache {
            cache.insert(|inner| &mut inner.inodes, inode_id, durable.clone());
        }
        Ok(durable)
    }

    /// Returns the decoded bytes that one [`Self::load_inode_rows`] through
    /// `views` chooses before it stops: the smallest view's
    /// [`VerifiedMetadataSegments::key_load_limit`], or zero without views. A
    /// limit of zero means that a load fetches nothing.
    pub(crate) fn key_load_limit(views: &[Self]) -> usize {
        views
            .iter()
            .map(|view| view.manifest_segments().key_load_limit())
            .min()
            .unwrap_or(0)
    }

    /// Loads the manifest's blocks that the lookups of the rows of
    /// `inode_ids`, sorted, in every family of [`InodeRowFamily::ALL`] read
    /// through each view of `views` into the block cache, and returns how many of the leading inodes the
    /// load covered: at least one step of them, and all of them when the
    /// load's limit is zero.
    ///
    /// A caller that looks up the rows of many inodes in turn calls this
    /// first, so that the lookups' blocks are fetched together, then looks
    /// up the rows of the covered inodes, and then loads the rest. The load
    /// chooses the blocks of [`INODES_PER_LOAD_STEP`] inodes at a time, in
    /// every view and every family (see
    /// [`VerifiedMetadataSegments::choose_key_blocks`]). It stops after the
    /// first step that takes the blocks that the views chose to at least the
    /// smallest view's [`VerifiedMetadataSegments::key_load_limit`], or that
    /// takes the inodes that it covered to [`MAX_INODES_PER_LOAD`], whichever
    /// comes first. The count bounds a load of inodes that choose few or no
    /// blocks, such as inodes whose rows are all in the WAL tail. A block
    /// that several views choose, because they read the same segments (as a
    /// fork's views and the namespace that it was forked from do), counts
    /// once (see [`KeyBlockLoad::add`]).
    /// Every inode of the steps that the load examined is covered, whatever
    /// each view chose for it, so a caller's loads examine each inode once.
    /// The load then fetches each view's chosen blocks that the block cache
    /// doesn't have (see [`KeyBlockLoad::finish`]), one view after another,
    /// so the whole call has at most
    /// [`STORE_READS_IN_FLIGHT`](crate::in_flight::STORE_READS_IN_FLIGHT)
    /// GETs of data blocks in flight.
    ///
    /// The load reads the runs that each view's lookups of each family read.
    /// It chooses the keys of every inode in every view, including an inode
    /// row that a view's overlay, durable cache, or WAL tail has: a view at
    /// an earlier sequence can still need that row from the manifest, and a
    /// key whose block is cached costs no GET.
    ///
    /// The load only saves the lookups their GETs, so it doesn't fail. At
    /// its first error, it returns the inodes of the steps that it examined
    /// without fetching the rest of the blocks that it chose. When a fetch
    /// fails, the blocks of the views fetched before it, and the blocks that
    /// its other GETs already fetched, can already be in the block cache. A
    /// lookup that needs a block that the load didn't fetch reads the block
    /// itself, and returns the error of that read. The load's own errors
    /// don't go through the read's segment keeper, so they can't change what
    /// a lookup's error turns into.
    pub(crate) async fn load_inode_rows(views: &[Self], inode_ids: &[InodeId]) -> usize {
        let limit = Self::key_load_limit(views);
        if limit == 0 {
            return inode_ids.len();
        }
        let mut loads: Vec<KeyBlockLoad<'a>> =
            views.iter().map(|_| KeyBlockLoad::default()).collect();
        let mut counted = HashSet::new();
        let mut decoded_bytes = 0;
        let mut covered = 0;
        for step in inode_ids.chunks(INODES_PER_LOAD_STEP) {
            covered += step.len();
            let keys: Vec<Vec<LookupKey>> = InodeRowFamily::ALL
                .iter()
                .map(|family| step.iter().map(|&id| family.lookup_key(id)).collect())
                .collect();
            for (view, load) in views.iter().zip(&mut loads) {
                if let Err(error) = view
                    .choose_inode_rows(&keys, load, &mut counted, &mut decoded_bytes)
                    .await
                {
                    log_dropped_load_error(&error);
                    return covered;
                }
            }
            if decoded_bytes >= limit || covered >= MAX_INODES_PER_LOAD {
                break;
            }
        }
        for (view, load) in views.iter().zip(loads) {
            if let Err(error) = load.finish(view.manifest_segments()).await {
                log_dropped_load_error(&error);
                break;
            }
        }
        covered
    }

    /// Adds the blocks that this view's lookups read for `keys` to `load`,
    /// and the decoded bytes of the blocks that `counted` didn't have to
    /// `decoded_bytes`. `keys` has the lookup keys of one step's inodes,
    /// sorted, for each family of [`InodeRowFamily::ALL`], and the families'
    /// blocks are chosen together.
    async fn choose_inode_rows(
        &self,
        keys: &[Vec<LookupKey>],
        load: &mut KeyBlockLoad<'a>,
        counted: &mut HashSet<(String, u64)>,
        decoded_bytes: &mut usize,
    ) -> std::result::Result<(), ManifestLoadError> {
        #[cfg(test)]
        INODES_EXAMINED.with(|examined| {
            examined.set(examined.get() + keys.first().map_or(0, Vec::len));
        });
        let segments = self.manifest_segments();
        let prefix_runs = if segments.every_row_is_visible_at(self.visible_seq) {
            RunsRead::NewestAdmitted
        } else {
            RunsRead::EveryAdmitted
        };
        let choices = InodeRowFamily::ALL.iter().zip(keys).map(|(&family, keys)| {
            let runs = match family {
                InodeRowFamily::Inodes => RunsRead::EveryAdmitted,
                _ => prefix_runs,
            };
            async move {
                segments
                    .choose_key_blocks(family.row_family(), keys, runs)
                    .await
            }
        });
        for chosen in futures::future::try_join_all(choices).await? {
            *decoded_bytes += load.add(chosen, counted);
        }
        Ok(())
    }

    /// Returns up to `limit` of the view's inode rows after the inode
    /// `after`, in inode order. The manifest's rows combine with the WAL
    /// tail's rows, as in [`Self::revisions_page`].
    ///
    /// A page reads the tail's rows from its start key, and only as many as
    /// it returns.
    pub(crate) async fn inodes_page(
        &self,
        after: Option<InodeId>,
        limit: usize,
    ) -> Result<Vec<InodeRecord>> {
        let visible_seq = self.visible_seq();
        let lower_bound = match after {
            Some(after) => lookup_keys::inode_key_after(after),
            None => lookup_keys::INODE_ROW_PREFIX.to_owned(),
        };
        let tail = self.tail_rows(&lower_bound, None);
        let segments = self.manifest_segments();
        let upper_bound = string_prefix_upper_bound(lookup_keys::INODE_ROW_PREFIX);
        let upper_bound = upper_bound.as_deref();
        // A short page is the end of the range.
        let refill = |lower_bound: String| async move {
            let rows = segments
                .scan_range(
                    MetadataRowFamily::Inodes,
                    &lower_bound,
                    upper_bound,
                    limit,
                    None,
                    BlocksPerRefill::KeyRange,
                )
                .await?;
            Ok(ManifestPage {
                more: rows.len() >= limit,
                rows: rows
                    .into_iter()
                    .map(|(row_key, row)| match row {
                        MetadataRow::Inode(inode) => Ok((row_key, inode)),
                        _ => Err(CoreError::NamespaceCorrupt(format!(
                            "inodes family returned a non-inode row at `{row_key}`"
                        ))),
                    })
                    .collect::<Result<_>>()?,
            })
        };
        let mut combiner = ManifestTailCombiner::new(lower_bound, tail, TieOrder::TailFirst);
        let mut inodes = Vec::with_capacity(limit);
        while inodes.len() < limit {
            let Some((_, inode)) = combiner.next(refill).await? else {
                break;
            };
            if inode.committed_seq <= visible_seq {
                inodes.push(inode);
            }
        }
        Ok(inodes)
    }

    pub(crate) async fn find_commit_receipt(
        &self,
        commit_id: &CommitId,
    ) -> Result<Option<CommitReceiptRecord>> {
        // Each row state looks up the commit in its receipt index (newest per commit
        // id) instead of a scan over every receipt row; the seq guard stays
        // as written even though composed states never contain rows past the
        // visible seq.
        let row_receipt = self
            .row_states()
            .filter_map(|state| state.find_commit_receipt(commit_id))
            .filter(|receipt| receipt.committed_seq <= self.visible_seq())
            .max_by_key(|receipt| receipt.committed_seq)
            .cloned();
        Ok(newest(
            row_receipt,
            manifest_index::commit_receipt(self.manifest_segments(), commit_id, self.visible_seq())
                .await?,
            |receipt| receipt.committed_seq,
        ))
    }

    /// Returns the newest merge from `source_namespace_id` that the view
    /// contains, from the merge index.
    pub(crate) async fn newest_merge(
        &self,
        source_namespace_id: &NamespaceId,
    ) -> Result<Option<MergeIndexRecord>> {
        let row_merge = self
            .row_states()
            .flat_map(MetadataState::commits)
            .filter(|commit| commit.committed_seq <= self.visible_seq())
            .flat_map(MergeIndexRecord::from_commit)
            .filter(|merge| merge.source_namespace_id == *source_namespace_id)
            .max_by_key(|merge| merge.committed_seq);
        Ok(newest(
            row_merge,
            manifest_index::newest_merge(
                self.manifest_segments(),
                source_namespace_id,
                self.visible_seq(),
            )
            .await?,
            |merge| merge.committed_seq,
        ))
    }

    pub(crate) async fn commit_at_seq(&self, seq: CommitSeq) -> Result<Option<WalCommitPayload>> {
        if seq > self.visible_seq() {
            return Ok(None);
        }
        if let Some(record) = self
            .row_states()
            .flat_map(MetadataState::commits)
            .find(|record| record.committed_seq == seq)
        {
            return Ok(Some(record.clone()));
        }
        manifest_index::commit_at_seq(self.manifest_segments(), seq).await
    }

    /// Up to `limit` commits after `after_seq`, from the manifest rows and
    /// then the tail, ending with the commit that takes the records' heap
    /// bytes to `max_bytes` or past.
    pub(crate) async fn commits_after(
        &self,
        after_seq: CommitSeq,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Vec<WalCommitPayload>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let visible_seq = self.visible_seq();
        let mut page: Vec<WalCommitPayload> = manifest_index::commits_after_page(
            self.manifest_segments(),
            after_seq,
            limit,
            max_bytes,
        )
        .await?
        .into_iter()
        .filter(|record| record.committed_seq <= visible_seq)
        .collect();
        let mut page_bytes: usize = page.iter().map(HeapBytes::heap_bytes).sum();
        // A manifest page that either bound ended has rows after it, and
        // every one of them comes before the tail.
        if page.len() == limit || page_bytes >= max_bytes {
            return Ok(page);
        }
        let remaining = limit - page.len();
        let mut tail: Vec<&WalCommitPayload> = self
            .row_states()
            .flat_map(MetadataState::commits)
            .filter(|record| {
                after_seq < record.committed_seq && record.committed_seq <= visible_seq
            })
            .collect();
        tail.sort_by_key(|record| record.committed_seq);
        // Every manifest row is at or below the basis head and every tail or overlay row is
        // above it, so no sort across the two sides is needed.
        for record in tail.into_iter().take(remaining) {
            if page_bytes >= max_bytes {
                break;
            }
            page_bytes = page_bytes.saturating_add(record.heap_bytes());
            page.push(record.clone());
        }
        Ok(page)
    }
}

/// [`MetadataView`] as a [`MetadataVisibilityReads`] source: it serves only
/// the primitive lookups (over the manifest segments combined with the row-state
/// tail) and takes every composite rule from the provided trait methods, so
/// the object-store-backed view determines visibility through the exact same
/// bodies as the in-memory state.
pub(crate) struct MetadataViewReads<'a, 'store, S: ObjectStore + ?Sized> {
    view: MetadataView<'a, 'store, S>,
}

impl<S: ObjectStore + ?Sized> MetadataVisibilityReads for MetadataViewReads<'_, '_, S> {
    type Error = CoreError;

    fn retention_floor_seq(&self) -> CommitSeq {
        self.view.retention_floor_seq()
    }

    async fn find_inode(
        &mut self,
        inode_id: InodeId,
    ) -> std::result::Result<Option<InodeRecord>, Self::Error> {
        self.view.inode_at_seq(inode_id).await
    }

    async fn find_latest_slot_binding(
        &mut self,
        parent_inode_id: InodeId,
        name_key: &NameKey,
    ) -> std::result::Result<Option<DirentryBindingRecord>, Self::Error> {
        self.view.bound_child(parent_inode_id, name_key).await
    }

    async fn find_latest_parent_binding_for_child(
        &mut self,
        child_inode_id: InodeId,
    ) -> std::result::Result<Option<DirentryBindingRecord>, Self::Error> {
        self.view
            .latest_parent_binding_for_child(child_inode_id)
            .await
    }

    async fn find_hiding_subtree_tombstone(
        &mut self,
        root_inode_id: InodeId,
    ) -> std::result::Result<Option<SubtreeTombstoneRecord>, Self::Error> {
        self.view.hiding_subtree_tombstone(root_inode_id).await
    }

    async fn find_access_row(
        &mut self,
        inode_id: InodeId,
    ) -> std::result::Result<Option<AccessRevisionRecord>, Self::Error> {
        self.view.latest_access_revision(inode_id).await
    }
}

pub(super) fn latest_visible_binding<'a>(
    rows: impl Iterator<Item = &'a DirentryBindingRecord>,
    visible_seq: CommitSeq,
) -> Option<DirentryBindingRecord> {
    rows.filter(|direntry| direntry.committed_seq <= visible_seq)
        .max_by_key(|direntry| direntry.position())
        .cloned()
}

/// Returns the newer of a row-state row and a manifest row by `key`.
pub(crate) fn newest<T, K: Ord>(
    row: Option<T>,
    manifest: Option<T>,
    key: impl Fn(&T) -> K,
) -> Option<T> {
    row.into_iter().chain(manifest).max_by_key(key)
}

/// Whether a load of inode rows has logged a dropped error at warn level.
static LOAD_ERROR_LOGGED: AtomicBool = AtomicBool::new(false);

/// Logs an error that a load of inode rows dropped: the first at warn level,
/// and later ones at debug.
fn log_dropped_load_error(error: &ManifestLoadError) {
    if LOAD_ERROR_LOGGED.swap(true, Ordering::Relaxed) {
        tracing::debug!(%error, "a load of inode rows stopped");
    } else {
        tracing::warn!(
            %error,
            "a load of inode rows stopped, and later stops are logged at debug"
        );
    }
}

#[cfg(test)]
thread_local! {
    /// The inodes that loads of inode rows on this thread examined, once for
    /// each view, for a test that checks that loads examine each inode once.
    pub(crate) static INODES_EXAMINED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}
