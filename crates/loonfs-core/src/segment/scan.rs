//! Verified row scans over a loaded manifest's segments, with per-segment
//! caching and prefix-window pruning.

use super::block_memo::SessionBlockMemo;
use super::cache::MetadataSegmentCache;
use super::data_block_load::load_segment_data_block_span;
use super::index_block_load::{load_segment_filter, load_segment_index_for_compaction};
use super::inline_extent_block_load::{
    load_inline_extent_block, load_inline_extent_block_range, InlineExtentBlockLocation,
};
#[cfg(any(test, feature = "test-support"))]
use super::keeper::KeptBy;
use super::keeper::SegmentKeeper;
use super::runs::{MetadataFamilySegments, MetadataRunManifest};
use super::scan_load::{ScanDescriptor, ScanLoader};
use crate::compaction::run_iterator::{refill_iterators, SegmentRowIterator};
use crate::heap_bytes::HeapBytes;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::limits::MAX_SCAN_DECODED_BYTES;
use crate::manifest::error::ManifestLoadError;
use crate::manifest::DecodedManifest;
#[cfg(test)]
use crate::metadata::MetadataState;
use crate::namespace::control::LoadedManifest;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{
    MetadataRow, MetadataRowFamily, MetadataSegmentRef, NamespaceManifestEnvelope,
};
use loonfs_types::format::segment_blocks::string_prefix_upper_bound;
use loonfs_types::format::segment_blocks::{DecodedDataBlock, SegmentIndexEntry};
use loonfs_types::CommitSeq;
use std::collections::BTreeMap;
use std::sync::Arc;

/// Pending segments a bounded scan opens together when it has none open. It
/// opens every segment that starts no later than the sixteenth, so their
/// first blocks load in one refill.
const SCAN_ITERATORS_OPEN: usize = 16;

/// The bounds of one scan page: at most `max_rows` rows, and the rows'
/// decoded heap bytes at most `max_bytes` and one row, because the page ends
/// with the row that takes its bytes to `max_bytes` or past.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PageBounds {
    pub(crate) max_rows: usize,
    pub(crate) max_bytes: usize,
}

/// A row iterator of one scan.
type ScanIterator<'d> = SegmentRowIterator<MetadataRow, ScanDescriptor<'d>, ()>;

/// What a scan records beside each row that it returns, from the iterator
/// whose head the row is. A plain scan records nothing, and a lookup of a
/// layout records where the row's inline extent block is.
pub(crate) trait ScannedRowExtra: Sized {
    fn of_head(iterator: &ScanIterator<'_>) -> Self;
}

impl ScannedRowExtra for () {
    fn of_head(_: &ScanIterator<'_>) -> Self {}
}

impl ScannedRowExtra for Option<InlineExtentBlockLocation> {
    fn of_head(iterator: &ScanIterator<'_>) -> Self {
        let handle = *iterator.head_inline_extent_block()?;
        let segment = iterator
            .current_segment()
            .expect("an iterator with a head row has an open segment");
        Some(InlineExtentBlockLocation {
            segment: segment.descriptor.clone(),
            handle,
        })
    }
}

/// Whether a page of `rows` holding `rows_bytes` is at either of `bounds`.
fn page_full<X>(
    rows: &BTreeMap<String, (MetadataRow, X)>,
    rows_bytes: usize,
    bounds: PageBounds,
) -> bool {
    rows.len() == bounds.max_rows || (!rows.is_empty() && rows_bytes >= bounds.max_bytes)
}

/// How many data blocks of a segment one refill of a scan asks for.
///
/// A refill loads the blocks that it asks for and no others: it fetches the
/// ones that no cache has, decodes each one, and inserts each one into the
/// block cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BlocksPerRefill {
    /// The next block of each open segment, for a lookup of one exact key,
    /// which fetches the block that has the key.
    One,
    /// The next blocks of the scan's remaining key range, up to
    /// `MAX_SCAN_REFILL_BYTES` of stored bytes and the segment's share of
    /// `MAX_SCAN_DECODED_BYTES`, for a scan of a key range, so a cold page of
    /// several blocks of a segment loads in one GET. The scan keeps the blocks
    /// until it has consumed them, and the memo doesn't record them.
    KeyRange,
    /// The next blocks of the segment, past the end of the scan's key range,
    /// within the same caps as `KeyRange`. A scan of one directory's children
    /// uses this mode, because a recursive listing scans a tree's directories
    /// one after another and the next directory's rows are often in the
    /// blocks that follow. A diff page and a merge plan use this mode too
    /// when they look up an inode's rows, because the inodes that a series of
    /// commits touches often have their rows in the blocks that follow, and a
    /// merge plan looks up the inodes that the fork's commits touch in ID
    /// order (see [What a read fetches](https://github.com/loonfs/loonfs/blob/main/docs/design/block-cache.md#what-a-read-fetches)).
    /// The scan keeps a refill's blocks as it does for `KeyRange`, and the
    /// refill inserts every block that it fetches into the block cache.
    /// Without a block cache, a scan in this mode reads no further than a
    /// `KeyRange` scan, because the scan would drop the blocks past its
    /// range.
    ReadAhead,
}

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ManifestStateForInspection {
    pub(crate) manifest: NamespaceManifestEnvelope,
    pub(crate) metadata_state: MetadataState,
}

pub(crate) struct VerifiedMetadataSegments<'a, S: ObjectStore + ?Sized> {
    pub(crate) store: &'a S,
    pub(super) segment_cache: Option<&'a MetadataSegmentCache>,
    pub(super) manifest_object_key: String,
    pub(crate) manifest: Arc<NamespaceManifestEnvelope>,
    pub(crate) manifest_bytes: u64,
    /// The manifest's runs, newest first, grouped once during load
    /// validation and shared through the manifest cache entry. Combining the runs
    /// doesn't depend on this order, because row keys are unique across
    /// runs, but [`Self::scan_prefix_in_newest_run_for_lookup`] does.
    pub(crate) scan_runs: Arc<Vec<MetadataRunManifest>>,
    /// The decoded blocks that this view's reads have loaded, up to
    /// [`MAX_BLOCK_MEMO_BYTES`](crate::limits::MAX_BLOCK_MEMO_BYTES), until
    /// the view ends.
    pub(super) block_memo: SessionBlockMemo,
    /// What keeps the segments in the store.
    pub(crate) keeper: SegmentKeeper<'a>,
    #[cfg(test)]
    pub(super) peak_page_rows: std::sync::atomic::AtomicUsize,
    /// The most data blocks that this view's scans have kept at once.
    #[cfg(test)]
    pub(super) peak_resident_blocks: std::sync::atomic::AtomicUsize,
}

#[cfg(test)]
impl<'a, S: ObjectStore + ?Sized> VerifiedMetadataSegments<'a, S> {
    pub(crate) fn peak_page_rows(&self) -> usize {
        self.peak_page_rows
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn peak_resident_blocks(&self) -> usize {
        self.peak_resident_blocks
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn from_runs(
        store: &'a S,
        segment_cache: &'a MetadataSegmentCache,
        scan_runs: Vec<MetadataRunManifest>,
    ) -> Self {
        Self::with_initial_manifest(store, Some(segment_cache), scan_runs)
    }
}

#[cfg(any(test, feature = "test-support"))]
impl<'a, S: ObjectStore + ?Sized> VerifiedMetadataSegments<'a, S> {
    /// Returns the segments of a namespace's first manifest, which lists no
    /// runs, for a view whose rows a test builds in memory.
    pub(crate) fn initial(store: &'a S) -> Self {
        Self::with_initial_manifest(store, None, Vec::new())
    }

    fn with_initial_manifest(
        store: &'a S,
        segment_cache: Option<&'a MetadataSegmentCache>,
        scan_runs: Vec<MetadataRunManifest>,
    ) -> Self {
        let payload = loonfs_types::format::manifest::NamespaceManifestPayload::initial(
            loonfs_types::NamespaceId::parse("runs").expect("a static namespace id should parse"),
            loonfs_types::PoolId::generate(),
            0,
            loonfs_types::ActorId::parse("runs").expect("a static actor id should parse"),
        );
        let namespace_id = payload.namespace_id.clone();
        let manifest = loonfs_types::format::manifest::encode_namespace_manifest_json(payload)
            .expect("an initial manifest should encode")
            .into_envelope();
        Self::new(
            store,
            segment_cache,
            String::new(),
            Arc::new(manifest),
            0,
            Arc::new(scan_runs),
            SegmentKeeper::new(
                crate::test_support::namespace_store(store, &namespace_id),
                KeptBy::Current,
            ),
        )
    }
}

impl<'a, S: ObjectStore + ?Sized> VerifiedMetadataSegments<'a, S> {
    /// Returns the segments of `manifest`, stored at `manifest_object_key`,
    /// which `keeper` keeps in the store, with an empty block memo.
    #[allow(
        clippy::too_many_arguments,
        reason = "each part of the segments is required, and each has its own type"
    )]
    pub(crate) fn new(
        store: &'a S,
        segment_cache: Option<&'a MetadataSegmentCache>,
        manifest_object_key: String,
        manifest: Arc<NamespaceManifestEnvelope>,
        manifest_bytes: u64,
        scan_runs: Arc<Vec<MetadataRunManifest>>,
        keeper: SegmentKeeper<'a>,
    ) -> Self {
        Self {
            store,
            segment_cache,
            manifest_object_key,
            manifest,
            manifest_bytes,
            scan_runs,
            block_memo: SessionBlockMemo::default(),
            keeper,
            #[cfg(test)]
            peak_page_rows: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            peak_resident_blocks: std::sync::atomic::AtomicUsize::new(0),
        }
    }

    /// Returns the segments of `decoded`, a manifest that a load returned,
    /// which `keeper` keeps in the store, with an empty block memo.
    pub(crate) fn from_decoded(
        store: &'a S,
        segment_cache: Option<&'a MetadataSegmentCache>,
        decoded: DecodedManifest,
        keeper: SegmentKeeper<'a>,
    ) -> Self {
        let DecodedManifest {
            manifest,
            scan_runs,
        } = decoded;
        Self::new(
            store,
            segment_cache,
            manifest.object_key,
            manifest.envelope,
            manifest.manifest_bytes,
            scan_runs,
            keeper,
        )
    }

    /// Returns `result`, a load of these segments, with its error replaced as
    /// [`SegmentKeeper::load_error`] replaces it.
    async fn kept<T>(&self, result: Result<T, ManifestLoadError>) -> crate::error::Result<T> {
        match result {
            Ok(value) => Ok(value),
            Err(error) => Err(self
                .keeper
                .load_error(self.manifest.payload().manifest_no, error)
                .await),
        }
    }

    /// Checks that every segment that the manifest lists exists, with one
    /// HEAD request for each segment.
    pub(crate) async fn verify_segments_exist(&self) -> crate::error::Result<()> {
        let object_keys = self
            .manifest
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(metadata_segment_object_key)
            .collect::<std::collections::BTreeSet<_>>();
        let verified = stream::iter(object_keys)
            .map(|object_key| async move {
                match self.store.head(&object_key).await.map_err(|error| {
                    ManifestLoadError::ReadSegment {
                        object_key: object_key.clone(),
                        message: error.public_message().into_owned(),
                        kind: error.kind(),
                    }
                })? {
                    Some(_) => Ok(()),
                    None => Err(ManifestLoadError::MissingSegment { object_key }),
                }
            })
            .buffer_unordered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await;
        self.kept(verified).await
    }

    /// Loads the inline extent block at `location`, the location of a row of
    /// these segments, through the block cache and without the memo, and
    /// returns the inline extent's bytes.
    pub(crate) async fn load_inline_extent_block(
        &self,
        location: &InlineExtentBlockLocation,
    ) -> crate::error::Result<Bytes> {
        let loaded = load_inline_extent_block(self.store, self.segment_cache, location).await;
        self.kept(loaded).await
    }

    /// Fetches the stored bytes of `descriptor`, a compaction input segment
    /// of this manifest, from `start` to `end`, a range of its inline extent
    /// blocks, without the block cache.
    pub(crate) async fn load_inline_extent_block_range(
        &self,
        descriptor: &MetadataSegmentRef,
        start: u64,
        end: u64,
    ) -> crate::error::Result<Bytes> {
        let loaded = load_inline_extent_block_range(self.store, descriptor, start, end).await;
        self.kept(loaded).await
    }

    /// Loads the index of `descriptor`, a compaction input segment of this
    /// manifest, without the memo or the block cache, with the segment's
    /// bytes when the load fetched the whole object (see
    /// [`load_segment_index_for_compaction`]).
    pub(crate) async fn load_index_for_compaction(
        &self,
        descriptor: &MetadataSegmentRef,
    ) -> crate::error::Result<(Arc<Vec<SegmentIndexEntry>>, Option<Bytes>)> {
        let loaded = load_segment_index_for_compaction(self.store, descriptor).await;
        self.kept(loaded).await
    }

    /// Loads the data blocks of `entries` in `descriptor`, a compaction input
    /// segment of this manifest, without the memo or the block cache.
    pub(crate) async fn load_data_blocks_for_compaction(
        &self,
        descriptor: &MetadataSegmentRef,
        entries: &[SegmentIndexEntry],
    ) -> crate::error::Result<Vec<Arc<DecodedDataBlock>>> {
        let loaded =
            load_segment_data_block_span(self.store, None, None, descriptor, entries).await;
        self.kept(loaded).await
    }

    /// The same segments with an empty block memo of their own, so the
    /// blocks that one pass memoizes are released when the pass ends.
    pub(crate) fn with_empty_block_memo(&self) -> Self {
        Self::new(
            self.store,
            self.segment_cache,
            self.manifest_object_key.clone(),
            Arc::clone(&self.manifest),
            self.manifest_bytes,
            Arc::clone(&self.scan_runs),
            self.keeper.clone(),
        )
    }

    pub(crate) fn manifest(&self) -> &NamespaceManifestEnvelope {
        &self.manifest
    }

    /// Returns the manifest that these segments were loaded from.
    pub(crate) fn loaded_manifest(&self) -> LoadedManifest {
        LoadedManifest {
            object_key: self.manifest_object_key.clone(),
            manifest_bytes: self.manifest_bytes,
            envelope: Arc::clone(&self.manifest),
        }
    }

    pub(crate) fn store(&self) -> &S {
        self.store
    }

    pub(crate) async fn find_row(
        &self,
        family: MetadataRowFamily,
        key: &str,
        filter_probe: &str,
        blocks_per_refill: BlocksPerRefill,
    ) -> crate::error::Result<Option<MetadataRow>> {
        // Matching on the stored row key: the scan already selected the rows
        // by that key, and recomputing keys from rows allocates per row.
        Ok(self
            .scan_range(
                family,
                key,
                string_prefix_upper_bound(key).as_deref(),
                usize::MAX,
                Some(filter_probe),
                blocks_per_refill,
            )
            .await?
            .into_iter()
            .find(|(row_key, _)| row_key == key)
            .map(|(_, row)| row))
    }

    /// Returns up to `limit` rows of `prefix` at or after `lower_bound` from
    /// the newest run that has a row in that range.
    ///
    /// A lookup for the newest fact about one key prefix (the latest revision
    /// of an inode, the newest value of a directory slot, a child's newest
    /// binding, the newest tombstone event of a root, or the newest attribute
    /// or access revision) finds the same fact here as in the combination of every
    /// run, for two reasons:
    ///
    /// - Each run covers its own range of commit sequences, and `scan_runs`
    ///   lists the runs newest first, so every row of a run is newer than
    ///   every row of the runs after it. A fold writes the commits after the
    ///   manifest's folded WAL object into one new run. A compaction rewrites
    ///   a contiguous window of a family group's runs into one run at the
    ///   window's position, and the group's base run is older than every
    ///   delta run, whatever its sequence stamp. (Run numbers don't follow
    ///   this order, because a compaction's output is assigned a new number.)
    ///   See
    ///   [Manifests, runs, and segments](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#71-manifests-runs-and-segments),
    ///   [Compaction windows](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#102-compaction-windows),
    ///   and "Runs cover separate sequence ranges" in [Row retention during
    ///   a base compaction](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#103-row-retention-during-a-base-compaction).
    /// - A later commit assigns an inode a higher revision, attribute
    ///   revision, or access revision number, and a later value of a
    ///   directory edge or a later tombstone event has a higher position. See
    ///   [Metadata rows and row
    ///   keys](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
    ///
    /// So the newest run with a row in the range has the newest fact in it,
    /// and the older runs can only add older facts. A lookup that walks the
    /// edges of a slot or a child moves `lower_bound` past each edge it has
    /// read, and the newest fact of the whole prefix is in the run that the
    /// first page reads, so every later page can only add older facts.
    ///
    /// The lookup checks the candidate segments' filters in every run at
    /// once, as the combination does, and then reads the admitted runs one at a
    /// time, newest first. The newest admitted run has the rows unless its
    /// filter admitted the prefix by a false positive, and then the lookup
    /// reads the next admitted run. A lookup that needs every fact for a
    /// prefix (a revision listing or a tombstone check) uses
    /// [`Self::scan_range`] instead, and so does a read below a
    /// run's sequence ([`Self::every_row_is_visible_at`]), because the newest
    /// run's rows could all be above the read.
    pub(crate) async fn scan_prefix_in_newest_run_for_lookup(
        &self,
        family: MetadataRowFamily,
        prefix: &str,
        lower_bound: &str,
        filter_probe: &str,
        limit: usize,
        blocks_per_refill: BlocksPerRefill,
    ) -> crate::error::Result<Vec<(String, MetadataRow)>> {
        let upper_bound = string_prefix_upper_bound(prefix);
        let upper_bound = upper_bound.as_deref();
        let mut candidates = Vec::new();
        let mut run_ends = Vec::with_capacity(self.scan_runs.len());
        for run in self.scan_runs.iter() {
            self.push_run_candidates(&mut candidates, run, family, lower_bound, upper_bound)?;
            run_ends.push(candidates.len());
        }
        let admissions = self.filter_admissions(&candidates, filter_probe).await?;
        let mut run_start = 0;
        for run_end in run_ends {
            let admitted: Vec<_> = candidates[run_start..run_end]
                .iter()
                .zip(&admissions[run_start..run_end])
                .filter_map(|(candidate, admits)| admits.then_some(*candidate))
                .collect();
            run_start = run_end;
            if admitted.is_empty() {
                continue;
            }
            let page = self
                .combine_segment_rows::<()>(
                    admitted,
                    lower_bound,
                    upper_bound,
                    PageBounds {
                        max_rows: limit,
                        max_bytes: usize::MAX,
                    },
                    blocks_per_refill,
                    true,
                )
                .await?;
            if !page.is_empty() {
                return Ok(page.into_iter().map(|(key, (row, _))| (key, row)).collect());
            }
        }
        Ok(Vec::new())
    }

    /// Whether a read at `visible_seq` sees every row of these runs. Every
    /// row of a run is at or below the run's sequence, which each block load
    /// checks.
    pub(crate) fn every_row_is_visible_at(&self, visible_seq: CommitSeq) -> bool {
        self.scan_runs.iter().all(|run| run.run_seq <= visible_seq)
    }

    /// Whether a lookup should touch this segment at all: false only when
    /// the segment's bloom filter proves the probe key absent. A skipped
    /// segment costs one tiny cached filter read instead of index and data
    /// fetches.
    async fn segment_filter_admits(
        &self,
        descriptor: &MetadataSegmentRef,
        filter_probe: &str,
    ) -> Result<bool, ManifestLoadError> {
        let filter =
            load_segment_filter(self.store, self.segment_cache, &self.block_memo, descriptor)
                .await?;
        if filter.may_contain(filter_probe) {
            return Ok(true);
        }
        if let Some(cache) = self.segment_cache {
            cache.record_filter_skip();
        }
        Ok(false)
    }

    /// Counts a segment whose filter admitted the probe but whose rows had
    /// no match (the filter's false-positive rate as observed by lookups).
    fn record_filter_false_positive_if_empty(&self, matched_rows: usize) {
        if matched_rows == 0 {
            if let Some(cache) = self.segment_cache {
                cache.record_filter_false_positive();
            }
        }
    }

    /// Returns up to `limit` rows of `family` in `[lower_bound, upper_bound)`,
    /// with each row's stored key, in row-key order. A `None` upper bound
    /// ends the range at the family's last row.
    ///
    /// With a `filter_probe`, the scan is a point lookup: the probe is the
    /// family's exact filter key for the value being looked up, so each
    /// candidate segment's bloom filter is consulted before its index or
    /// data, and a negative skips the segment without fetching either. A
    /// scan coarser than the filter key passes no probe.
    pub(crate) async fn scan_range(
        &self,
        family: MetadataRowFamily,
        lower_bound: &str,
        upper_bound: Option<&str>,
        limit: usize,
        filter_probe: Option<&str>,
        blocks_per_refill: BlocksPerRefill,
    ) -> crate::error::Result<Vec<(String, MetadataRow)>> {
        self.scan_range_bounded(
            family,
            lower_bound,
            upper_bound,
            PageBounds {
                max_rows: limit,
                max_bytes: usize::MAX,
            },
            filter_probe,
            blocks_per_refill,
        )
        .await
    }

    /// [`Self::scan_range`] with a byte bound as well: the page ends with
    /// the row that takes the rows' decoded heap bytes to `bounds.max_bytes`
    /// or past, so a page of large rows holds at most that many bytes and one
    /// row.
    pub(crate) async fn scan_range_bounded(
        &self,
        family: MetadataRowFamily,
        lower_bound: &str,
        upper_bound: Option<&str>,
        bounds: PageBounds,
        filter_probe: Option<&str>,
        blocks_per_refill: BlocksPerRefill,
    ) -> crate::error::Result<Vec<(String, MetadataRow)>> {
        let rows = self
            .scan_range_recording::<()>(
                family,
                lower_bound,
                upper_bound,
                bounds,
                filter_probe,
                blocks_per_refill,
            )
            .await?;
        Ok(rows.into_iter().map(|(key, (row, _))| (key, row)).collect())
    }

    /// [`Self::scan_range_bounded`] that also returns what `X` records
    /// beside each row. With `Option<InlineExtentBlockLocation>`, it records
    /// where each layout row's inline extent block is, as the segment that
    /// the row came from and the block's handle, which is built from the
    /// segment's index and the row.
    pub(crate) async fn scan_range_recording<X: ScannedRowExtra>(
        &self,
        family: MetadataRowFamily,
        lower_bound: &str,
        upper_bound: Option<&str>,
        bounds: PageBounds,
        filter_probe: Option<&str>,
        blocks_per_refill: BlocksPerRefill,
    ) -> crate::error::Result<Vec<(String, (MetadataRow, X))>> {
        let mut candidates = Vec::new();
        for run in self.scan_runs.iter() {
            self.push_run_candidates(&mut candidates, run, family, lower_bound, upper_bound)?;
        }
        let admitted = self
            .filter_admitted_descriptors(candidates, filter_probe)
            .await?;
        self.combine_segment_rows(
            admitted,
            lower_bound,
            upper_bound,
            bounds,
            blocks_per_refill,
            filter_probe.is_some(),
        )
        .await
    }

    /// Adds the segments of `run` in `family` whose key range meets
    /// `[lower_bound, upper_bound)` to `candidates`.
    fn push_run_candidates<'r>(
        &self,
        candidates: &mut Vec<ScanDescriptor<'r>>,
        run: &'r MetadataRunManifest,
        family: MetadataRowFamily,
        lower_bound: &str,
        upper_bound: Option<&str>,
    ) -> Result<(), ManifestLoadError> {
        let family_segments =
            manifest_segment_for_family(&self.manifest_object_key, &run.segments, family)?;
        candidates.extend(
            segments_in_key_range(&family_segments.segments, lower_bound, upper_bound)
                .iter()
                .map(|descriptor| ScanDescriptor {
                    descriptor,
                    max_seq: run.run_seq,
                }),
        );
        Ok(())
    }

    /// Combines the rows of `descriptors` in `[lower_bound, upper_bound)` into
    /// one page within `bounds` in row-key order. When a filter
    /// admitted the descriptors, a descriptor with no row in the range is
    /// recorded as a false positive.
    async fn combine_segment_rows<X: ScannedRowExtra>(
        &self,
        mut descriptors: Vec<ScanDescriptor<'_>>,
        lower_bound: &str,
        upper_bound: Option<&str>,
        bounds: PageBounds,
        blocks_per_refill: BlocksPerRefill,
        filter_admitted: bool,
    ) -> crate::error::Result<Vec<(String, (MetadataRow, X))>> {
        if bounds.max_rows == 0 {
            return Ok(Vec::new());
        }
        descriptors.sort_by(|left, right| {
            left.descriptor
                .min_row_key
                .cmp(&right.descriptor.min_row_key)
                .then(
                    left.descriptor
                        .max_row_key
                        .cmp(&right.descriptor.max_row_key),
                )
                // Segment ids are unique and provide the final tie-breaker.
                .then(left.descriptor.segment_id.cmp(&right.descriptor.segment_id))
        });

        let loader = ScanLoader {
            store: self.store,
            segment_cache: self.segment_cache,
            block_memo: &self.block_memo,
            blocks_per_refill,
            upper_bound,
        };
        let mut iterators = Vec::new();
        let mut descriptors = descriptors.into_iter();
        let mut rows: BTreeMap<String, (MetadataRow, X)> = BTreeMap::new();
        let mut rows_bytes = 0_usize;
        loop {
            let mut open_through = rows
                .last_key_value()
                .map_or(lower_bound, |(key, _)| key.as_str());
            if iterators.is_empty() && !page_full(&rows, rows_bytes, bounds) {
                if let Some(candidate) =
                    descriptors.as_slice()[..descriptors.len().min(SCAN_ITERATORS_OPEN)].last()
                {
                    open_through = open_through.max(&candidate.descriptor.min_row_key);
                }
            }
            let previously_open = iterators.len();
            while descriptors
                .as_slice()
                .first()
                .is_some_and(|candidate| candidate.descriptor.min_row_key.as_str() <= open_through)
            {
                let descriptor = descriptors
                    .next()
                    .expect("a pending descriptor should exist");
                iterators.push(SegmentRowIterator::new(
                    (),
                    vec![descriptor],
                    Some(lower_bound.to_owned()),
                ));
            }
            if iterators.is_empty() {
                break;
            }
            let refilled = refill_iterators(&loader, &mut iterators, MAX_SCAN_DECODED_BYTES).await;
            let _resident_blocks = self.kept(refilled).await?;
            #[cfg(test)]
            self.peak_resident_blocks
                .fetch_max(_resident_blocks, std::sync::atomic::Ordering::Relaxed);
            if filter_admitted {
                for iterator in &iterators[previously_open..] {
                    let matched = iterator
                        .head()
                        .is_some_and(|(key, _)| upper_bound.is_none_or(|upper| key < upper));
                    self.record_filter_false_positive_if_empty(usize::from(matched));
                }
            }
            // Keeping only the smallest page lets exhausted blocks refill together.
            for iterator in &mut iterators {
                while let Some((key, _)) = iterator.head() {
                    if upper_bound.is_some_and(|upper| key >= upper) {
                        break;
                    }
                    if page_full(&rows, rows_bytes, bounds) {
                        if rows
                            .last_key_value()
                            .is_some_and(|(last, _)| key >= last.as_str())
                        {
                            break;
                        }
                        if rows.len() == bounds.max_rows {
                            let (_, (dropped, _)) =
                                rows.pop_last().expect("a full page has a last row");
                            rows_bytes -= dropped.heap_bytes();
                        }
                    }
                    let key = key.to_owned();
                    let extra = X::of_head(iterator);
                    let row = iterator.take_head();
                    rows_bytes = rows_bytes.saturating_add(row.heap_bytes());
                    rows.insert(key, (row, extra));
                    // The page ends with the row that takes it to its bytes,
                    // so the rows after that one leave.
                    while rows.len() > 1 {
                        let last_bytes = rows
                            .last_key_value()
                            .map_or(0, |(_, (last, _))| last.heap_bytes());
                        if rows_bytes - last_bytes < bounds.max_bytes {
                            break;
                        }
                        rows.pop_last();
                        rows_bytes -= last_bytes;
                    }
                    #[cfg(test)]
                    self.peak_page_rows
                        .fetch_max(rows.len(), std::sync::atomic::Ordering::Relaxed);
                }
            }
            iterators.retain(|iterator| {
                let Some(last_key) = iterator.loaded_through_key() else {
                    return false;
                };
                iterator.head().is_none()
                    && iterator
                        .current_segment()
                        .is_some_and(|segment| last_key < segment.descriptor.max_row_key.as_str())
                    && upper_bound.is_none_or(|upper| last_key < upper)
                    && (!page_full(&rows, rows_bytes, bounds)
                        || rows
                            .last_key_value()
                            .is_some_and(|(last, _)| last_key < last.as_str()))
            });
        }

        Ok(rows.into_iter().collect())
    }

    /// Drops the descriptors whose bloom filter rules the probe out; with no
    /// probe every descriptor is admitted untouched.
    async fn filter_admitted_descriptors<'d>(
        &self,
        descriptors: Vec<ScanDescriptor<'d>>,
        filter_probe: Option<&str>,
    ) -> crate::error::Result<Vec<ScanDescriptor<'d>>> {
        let Some(filter_probe) = filter_probe else {
            return Ok(descriptors);
        };
        let admissions = self.filter_admissions(&descriptors, filter_probe).await?;
        Ok(descriptors
            .into_iter()
            .zip(admissions)
            .filter_map(|(descriptor, admits)| admits.then_some(descriptor))
            .collect())
    }

    /// Whether each descriptor's bloom filter admits the probe, in order.
    async fn filter_admissions(
        &self,
        descriptors: &[ScanDescriptor<'_>],
        filter_probe: &str,
    ) -> crate::error::Result<Vec<bool>> {
        let admissions = stream::iter(0..descriptors.len())
            .map(|index| {
                let descriptor = descriptors[index];
                async move {
                    self.segment_filter_admits(descriptor.descriptor, filter_probe)
                        .await
                }
            })
            .buffered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await;
        self.kept(admissions).await
    }
}

/// Returns the segments of one run and family whose key range meets
/// `[lower_bound, upper_bound)`, in key order.
///
/// The function finds the segments with two binary searches.
/// `validate_segment_key_ranges` rejects a manifest in which a segment of a
/// run and family has no rows or starts at or below the previous segment's
/// last key, so both the first keys and the last keys of `segments` rise.
fn segments_in_key_range<'a>(
    segments: &'a [MetadataSegmentRef],
    lower_bound: &str,
    upper_bound: Option<&str>,
) -> &'a [MetadataSegmentRef] {
    let first = segments.partition_point(|segment| segment.max_row_key.as_str() < lower_bound);
    let end = upper_bound.map_or(segments.len(), |upper_bound| {
        segments.partition_point(|segment| segment.min_row_key.as_str() < upper_bound)
    });
    &segments[first.min(end)..end]
}

pub(crate) fn ordered_manifest_segments<'a>(
    manifest_object_key: &str,
    segments_by_family: &'a [MetadataFamilySegments],
) -> Result<Vec<&'a MetadataFamilySegments>, ManifestLoadError> {
    let mut ordered = Vec::with_capacity(MetadataRowFamily::ALL.len());
    for family in MetadataRowFamily::ALL {
        let mut matching = segments_by_family
            .iter()
            .filter(|family_segments| family_segments.family == family);
        let Some(family_segments) = matching.next() else {
            return Err(ManifestLoadError::MissingRowFamily {
                object_key: manifest_object_key.to_owned(),
                family,
            });
        };
        if matching.next().is_some() {
            return Err(ManifestLoadError::DuplicateRowFamily {
                object_key: manifest_object_key.to_owned(),
                family,
            });
        }
        ordered.push(family_segments);
    }
    Ok(ordered)
}

pub(super) fn manifest_segment_for_family<'a>(
    manifest_object_key: &str,
    segments_by_family: &'a [MetadataFamilySegments],
    family: MetadataRowFamily,
) -> Result<&'a MetadataFamilySegments, ManifestLoadError> {
    // Family-set integrity is validated once when the segments are loaded;
    // scans only need the lookup.
    segments_by_family
        .iter()
        .find(|family_segments| family_segments.family == family)
        .ok_or(ManifestLoadError::MissingRowFamily {
            object_key: manifest_object_key.to_owned(),
            family,
        })
}

#[cfg(test)]
mod tests {
    use super::segments_in_key_range;
    use loonfs_types::format::manifest::{MetadataRowFamily, MetadataSegmentRef};
    use loonfs_types::format::segment_blocks::{key_range_may_intersect, BlockHandle};
    use loonfs_types::{Checksum, MetadataSegmentId, NamespaceId};

    /// Returns a descriptor of an `inodes` segment whose rows run from
    /// `min_row_key` to `max_row_key`, for a test that reads only the key
    /// range of the segment.
    fn segment(min_row_key: &str, max_row_key: &str) -> MetadataSegmentRef {
        let handle = BlockHandle {
            offset: 0,
            stored_bytes: 1,
            decoded_bytes: 1,
            crc32c: 0,
        };
        MetadataSegmentRef {
            owner_namespace_id: NamespaceId::parse("main").expect("namespace"),
            segment_id: MetadataSegmentId::generate(),
            checksum: Checksum::crc64nvme(b"segment"),
            family: MetadataRowFamily::Inodes,
            format_version: 1,
            row_count: if min_row_key == max_row_key { 1 } else { 2 },
            min_row_key: min_row_key.to_owned(),
            max_row_key: max_row_key.to_owned(),
            index_block: handle,
            filter_block: handle,
            filter_inline: None,
            extent_filter_block: None,
        }
    }

    #[test]
    fn a_binary_search_finds_the_segments_that_a_key_range_filter_finds() {
        let lists: [&[(&str, &str)]; 8] = [
            &[],
            &[("d", "d")],
            &[("d", "h")],
            &[("d", "d"), ("f", "f")],
            &[("b", "d"), ("f", "h")],
            &[("b", "d"), ("dm", "f")],
            &[("b", "b"), ("d", "f"), ("h", "h"), ("j", "l")],
            &[
                ("b", "c"),
                ("cm", "cm"),
                ("e", "g"),
                ("gm", "h"),
                ("k", "l"),
            ],
        ];
        // Each letter is a segment key or a key between two segment keys,
        // and the letter followed by `m` sorts just above the letter and
        // below the next letter.
        let mut bounds = vec![String::new()];
        for letter in 'a'..='m' {
            bounds.push(letter.to_string());
            bounds.push(format!("{letter}m"));
        }
        for ranges in lists {
            assert!(
                ranges.iter().all(|(min, max)| min <= max)
                    && ranges.windows(2).all(|pair| pair[0].1 < pair[1].0),
                "the ranges {ranges:?} rise"
            );
            let segments: Vec<_> = ranges.iter().map(|&(min, max)| segment(min, max)).collect();
            for lower_bound in &bounds {
                let upper_bounds =
                    std::iter::once(None).chain(bounds.iter().map(|bound| Some(bound.as_str())));
                for upper_bound in upper_bounds {
                    let expected: Vec<&MetadataSegmentRef> = segments
                        .iter()
                        .filter(|segment| {
                            key_range_may_intersect(
                                &segment.min_row_key,
                                &segment.max_row_key,
                                segment.row_count,
                                lower_bound,
                                upper_bound,
                            )
                        })
                        .collect();
                    let actual: Vec<&MetadataSegmentRef> =
                        segments_in_key_range(&segments, lower_bound, upper_bound)
                            .iter()
                            .collect();
                    assert_eq!(
                        actual, expected,
                        "ranges {ranges:?}, lower bound {lower_bound:?}, upper bound {upper_bound:?}"
                    );
                }
            }
        }
    }
}
