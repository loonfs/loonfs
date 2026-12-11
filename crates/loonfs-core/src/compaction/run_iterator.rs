//! Combines sorted runs: streams the rows of several runs in row-key order
//! with bounded buffering.

use crate::error::Result;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::manifest::validate::validate_manifest_row_seq_range;
use crate::segment::data_block_load::decode_data_blocks_from_object;
use crate::segment::index_block_load::locate_segment_inline_extent_blocks;
use crate::segment::VerifiedMetadataSegments;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily, MetadataSegmentRef};
use loonfs_types::format::segment_blocks::{BlockHandle, DecodedDataBlock, SegmentIndexEntry};
use loonfs_types::CommitSeq;
use std::collections::VecDeque;
use std::future::Future;
use std::sync::Arc;

/// Stored bytes one refill asks for in a single ranged read; at object-store
/// latency the round trip, not the bytes, is what a refill costs.
pub(crate) const ITERATOR_FETCH_TARGET_BYTES: usize = 2 * 1024 * 1024;

/// Defines which adjacent rows a retention rule processes together.
///
/// Groups use the shortest shared row-key prefix required by the rule: a
/// binding edge, a deletion identity, an inode, or a single row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalityGrouping {
    /// Every row is judged on its own.
    Row,
    /// Rows sharing the first `n` hyphen-separated components after their
    /// family's row-key prefix are judged together. Every component of the
    /// grammar is digits or lowercase hex, and a hyphen sorts below both, so
    /// rows of one grouping are contiguous in row-key order and grouping
    /// order is row-key order.
    LeadingKeyComponents(usize),
}

/// Returns the row's locality group after removing the family prefix.
pub(crate) fn locality_of(
    family: MetadataRowFamily,
    row_key: &str,
    locality: LocalityGrouping,
) -> &str {
    let prefix_len = family.row_key_prefix().len();
    let tail = row_key.get(prefix_len..).unwrap_or(row_key);
    let LocalityGrouping::LeadingKeyComponents(components) = locality else {
        return tail;
    };
    let mut end = 0;
    for component in 0..components {
        if component > 0 {
            end += 1;
        }
        match tail[end..].find('-') {
            Some(offset) => end += offset,
            None => return tail,
        }
    }
    &tail[..end]
}

/// Loads the index and data blocks for one segment row iterator.
pub trait SegmentBlockLoader<Row, Segment> {
    type Error;

    /// Selects a prefix of the remaining index; zero ends the segment.
    fn data_block_count(&self, entries: &[SegmentIndexEntry], max_decoded_bytes: usize) -> usize {
        let mut count = 0;
        let mut stored_bytes = 0;
        let mut decoded_bytes = 0;
        let target_bytes = ITERATOR_FETCH_TARGET_BYTES.min(max_decoded_bytes);
        for entry in entries {
            let next_decoded_bytes = decoded_bytes + entry.block.decoded_bytes as usize;
            // A block cannot be split, even when it exceeds the iterator's share.
            if count > 0 && (stored_bytes >= target_bytes || next_decoded_bytes > max_decoded_bytes)
            {
                break;
            }
            stored_bytes += entry.block.stored_bytes as usize;
            decoded_bytes = next_decoded_bytes;
            count += 1;
        }
        count
    }

    /// Loads a segment's index. Returns the index and the segment that the
    /// iterator passes to [`Self::load_data_blocks`] for the segment's
    /// blocks, which may keep bytes that the index load fetched.
    fn load_index(
        &self,
        segment: Segment,
    ) -> impl Future<Output = std::result::Result<(Arc<Vec<SegmentIndexEntry>>, Segment), Self::Error>>;

    /// Loads the blocks of a prefix of `entries` that holds at least one
    /// block, in order, one block for each entry of the prefix. `segment` is
    /// the segment that [`Self::load_index`] returned, and
    /// `max_decoded_bytes` is the iterator's share that
    /// [`Self::data_block_count`] was given.
    fn load_data_blocks(
        &self,
        segment: Segment,
        entries: Vec<SegmentIndexEntry>,
        max_decoded_bytes: usize,
    ) -> impl Future<Output = std::result::Result<Vec<Arc<DecodedDataBlock<Row>>>, Self::Error>>;

    /// Returns the handle of each row's inline extent block in `block`, the
    /// data block at `position` of `index`, the index of `segment`, or an
    /// empty list when the segment has no inline extent blocks. The handles'
    /// offsets come from the block's interval in the index.
    fn locate_inline_extent_blocks(
        &self,
        segment: &Segment,
        index: &[SegmentIndexEntry],
        position: usize,
        block: &DecodedDataBlock<Row>,
    ) -> std::result::Result<Vec<Option<BlockHandle>>, Self::Error>;
}

/// A decoded data block that an iterator keeps, with the handle of each of
/// its rows' inline extent blocks, or no handles when its segment has no
/// inline extent blocks.
struct ResidentBlock<Row> {
    block: Arc<DecodedDataBlock<Row>>,
    inline_extent_blocks: Vec<Option<BlockHandle>>,
}

/// Walks ordered segment rows with bounded decoded-block residency.
pub struct SegmentRowIterator<Row, Segment, SortKey> {
    sort_key: SortKey,
    segments: Vec<Segment>,
    next_segment: usize,
    /// The segment that [`SegmentBlockLoader::load_index`] returned for the
    /// open segment, with the segment's index.
    open: Option<(Segment, Arc<Vec<SegmentIndexEntry>>)>,
    next_block: usize,
    blocks: VecDeque<ResidentBlock<Row>>,
    row: usize,
    lower: Option<String>,
}

impl<Row, Segment, SortKey> SegmentRowIterator<Row, Segment, SortKey> {
    /// Creates an iterator over segments already in their run's list order.
    pub fn new(sort_key: SortKey, segments: Vec<Segment>, lower: Option<String>) -> Self {
        Self {
            sort_key,
            segments,
            next_segment: 0,
            open: None,
            next_block: 0,
            blocks: VecDeque::new(),
            row: 0,
            lower,
        }
    }

    /// Returns the source ordering key.
    pub fn sort_key(&self) -> &SortKey {
        &self.sort_key
    }

    /// Returns the open segment, which owns the current row, as the
    /// loader's [`SegmentBlockLoader::load_index`] returned it.
    pub fn current_segment(&self) -> Option<&Segment> {
        self.open.as_ref().map(|(segment, _)| segment)
    }

    /// Borrows the next row key and row.
    pub fn head(&self) -> Option<(&str, &Row)> {
        let block = &self.blocks.front()?.block;
        Some((block.row_keys[self.row].as_str(), &block.rows[self.row]))
    }

    /// Returns the handle of the next row's inline extent block in
    /// [`Self::current_segment`], or `None` when the row has no inline
    /// extent.
    pub fn head_inline_extent_block(&self) -> Option<&BlockHandle> {
        self.blocks
            .front()?
            .inline_extent_blocks
            .get(self.row)?
            .as_ref()
    }

    /// Returns the handles of the inline extent blocks of the next row and
    /// the rows after it that the iterator has decoded, in row order.
    pub fn resident_inline_extent_blocks(&self) -> impl Iterator<Item = &BlockHandle> {
        self.blocks
            .iter()
            .enumerate()
            .flat_map(move |(position, resident)| {
                let first = if position == 0 { self.row } else { 0 };
                resident
                    .inline_extent_blocks
                    .get(first..)
                    .unwrap_or_default()
                    .iter()
                    .flatten()
            })
    }

    pub(crate) fn loaded_through_key(&self) -> Option<&str> {
        self.open
            .as_ref()?
            .1
            .get(self.next_block.checked_sub(1)?)
            .map(|entry| entry.last_row_key.as_str())
    }

    /// Removes and returns the next row.
    pub fn take_head(&mut self) -> Row
    where
        Row: Clone,
    {
        let row = self
            .blocks
            .front()
            .expect("an iterator with a head row should have a front block")
            .block
            .rows[self.row]
            .clone();
        self.row += 1;
        while self
            .blocks
            .front()
            .is_some_and(|resident| self.row >= resident.block.rows.len())
        {
            self.blocks.pop_front();
            self.row = 0;
        }
        row
    }

    fn needs_fill(&self) -> bool {
        self.blocks.is_empty() && !self.is_exhausted()
    }

    fn is_exhausted(&self) -> bool {
        self.blocks.is_empty()
            && self.next_segment >= self.segments.len()
            && self
                .open
                .as_ref()
                .is_none_or(|(_, index)| self.next_block >= index.len())
    }

    fn resident_blocks(&self) -> usize {
        self.blocks.len()
    }

    async fn fill<Loader>(
        &mut self,
        loader: &Loader,
        max_decoded_bytes: usize,
    ) -> std::result::Result<(), Loader::Error>
    where
        Segment: Clone,
        Loader: SegmentBlockLoader<Row, Segment>,
    {
        while self.blocks.is_empty() {
            let (segment, index) = match &self.open {
                Some((segment, index)) if self.next_block < index.len() => {
                    (segment.clone(), Arc::clone(index))
                }
                _ => {
                    self.open = None;
                    let Some(segment) = self.segments.get(self.next_segment).cloned() else {
                        return Ok(());
                    };
                    self.next_segment += 1;
                    let (index, segment) = loader.load_index(segment).await?;
                    self.next_block = self.lower.as_deref().map_or(0, |lower| {
                        index.partition_point(|entry| entry.last_row_key.as_str() < lower)
                    });
                    self.open = Some((segment.clone(), Arc::clone(&index)));
                    (segment, index)
                }
            };
            let count = loader.data_block_count(&index[self.next_block..], max_decoded_bytes);
            if count == 0 {
                self.next_block = index.len();
                continue;
            }
            let entries = index[self.next_block..self.next_block + count].to_vec();
            let loaded = loader
                .load_data_blocks(segment, entries, max_decoded_bytes)
                .await?;
            assert!(
                !loaded.is_empty() && loaded.len() <= count,
                "a refill should load a non-empty prefix of the blocks it asked for"
            );
            let (open_segment, _) = self
                .open
                .as_ref()
                .expect("a refill loads the blocks of the open segment");
            for block in loaded {
                let inline_extent_blocks = loader.locate_inline_extent_blocks(
                    open_segment,
                    &index,
                    self.next_block,
                    &block,
                )?;
                self.next_block += 1;
                let next_row = self.lower.as_deref().map_or(0, |lower| {
                    block
                        .row_keys
                        .partition_point(|row_key| row_key.as_str() < lower)
                });
                if next_row < block.rows.len() {
                    if self.blocks.is_empty() {
                        self.row = next_row;
                    }
                    self.blocks.push_back(ResidentBlock {
                        block,
                        inline_extent_blocks,
                    });
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
pub(crate) struct MetadataSegmentInput {
    pub(super) descriptor: MetadataSegmentRef,
    max_seq: CommitSeq,
    /// The whole segment object, once the index load has fetched it whole.
    pub(super) object: Option<Bytes>,
}

pub(crate) type MetadataSegmentRowIterator =
    SegmentRowIterator<MetadataRow, MetadataSegmentInput, MetadataRowFamily>;

impl MetadataSegmentRowIterator {
    pub(crate) fn metadata(
        family: MetadataRowFamily,
        max_seq: CommitSeq,
        segments: Vec<MetadataSegmentRef>,
    ) -> Self {
        Self::new(
            family,
            segments
                .into_iter()
                .map(|descriptor| MetadataSegmentInput {
                    descriptor,
                    max_seq,
                    object: None,
                })
                .collect(),
            None,
        )
    }
}

/// Loads the blocks of a compaction's input segments through the segments of
/// the manifest that the compaction plans from.
pub(crate) struct MetadataSegmentBlockLoader<'a, S: ObjectStore + ?Sized> {
    segments: &'a VerifiedMetadataSegments<'a, S>,
}

impl<'a, S: ObjectStore + ?Sized> MetadataSegmentBlockLoader<'a, S> {
    pub(crate) fn new(segments: &'a VerifiedMetadataSegments<'a, S>) -> Self {
        Self { segments }
    }
}

impl<S: ObjectStore + ?Sized> SegmentBlockLoader<MetadataRow, MetadataSegmentInput>
    for MetadataSegmentBlockLoader<'_, S>
{
    type Error = crate::error::CoreError;

    /// Fetches a small segment whole, so its data blocks need no second GET.
    async fn load_index(
        &self,
        segment: MetadataSegmentInput,
    ) -> Result<(Arc<Vec<SegmentIndexEntry>>, MetadataSegmentInput)> {
        let (index, object) = self
            .segments
            .load_index_for_compaction(&segment.descriptor)
            .await?;
        Ok((index, MetadataSegmentInput { object, ..segment }))
    }

    async fn load_data_blocks(
        &self,
        segment: MetadataSegmentInput,
        entries: Vec<SegmentIndexEntry>,
        _max_decoded_bytes: usize,
    ) -> Result<Vec<Arc<DecodedDataBlock<MetadataRow>>>> {
        let blocks = match &segment.object {
            Some(object) => decode_data_blocks_from_object(&segment.descriptor, object, &entries)?,
            None => {
                self.segments
                    .load_data_blocks_for_compaction(&segment.descriptor, &entries)
                    .await?
            }
        };
        validate_manifest_row_seq_range(
            &metadata_segment_object_key(&segment.descriptor),
            blocks.iter().flat_map(|block| block.rows.iter()),
            segment.max_seq,
        )?;
        Ok(blocks)
    }

    fn locate_inline_extent_blocks(
        &self,
        segment: &MetadataSegmentInput,
        index: &[SegmentIndexEntry],
        position: usize,
        block: &DecodedDataBlock<MetadataRow>,
    ) -> Result<Vec<Option<BlockHandle>>> {
        Ok(locate_segment_inline_extent_blocks(
            &segment.descriptor,
            index,
            position,
            block,
        )?)
    }
}

/// Fills every iterator that has run out of rows, with a bounded number of
/// fills in flight, and returns the decoded blocks they then keep together.
///
/// The iterators share `max_decoded_input_bytes` equally; each share caps a
/// refill below the fetch target when many inputs are open.
pub async fn refill_iterators<Row, Segment, SortKey, Loader>(
    loader: &Loader,
    iterators: &mut [SegmentRowIterator<Row, Segment, SortKey>],
    max_decoded_input_bytes: usize,
) -> std::result::Result<usize, Loader::Error>
where
    Segment: Clone,
    Loader: SegmentBlockLoader<Row, Segment>,
{
    let max_decoded_bytes = max_decoded_input_bytes / iterators.len().max(1);
    let fills: Vec<_> = iterators
        .iter_mut()
        .filter(|iterator| iterator.needs_fill())
        .map(|iterator| Box::pin(iterator.fill(loader, max_decoded_bytes)))
        .collect();
    stream::iter(fills)
        .buffer_unordered(STORE_READS_IN_FLIGHT)
        .try_collect::<()>()
        .await?;
    Ok(iterators
        .iter()
        .map(SegmentRowIterator::resident_blocks)
        .sum())
}

/// The iterator whose next row sorts first, or `None` when every iterator is
/// spent.
///
/// A linear scan rather than a heap: an iterator is opened per run per family
/// of one cluster, which is a handful, and the scan compares borrowed key
/// slices while a heap would have to own them.
pub fn select_next_iterator<Row, Segment, SortKey, Locality>(
    iterators: &[SegmentRowIterator<Row, Segment, SortKey>],
    mut locality: Locality,
) -> Option<usize>
where
    SortKey: Ord,
    Locality: for<'a> FnMut(&SortKey, &'a str) -> &'a str,
{
    let mut best: Option<(usize, &str, &str)> = None;
    for (position, iterator) in iterators.iter().enumerate() {
        let Some((row_key, _)) = iterator.head() else {
            continue;
        };
        let candidate = locality(iterator.sort_key(), row_key);
        let take = match best {
            // Locality first so a group's rows arrive together whatever
            // family they come from, then family, then key: within one
            // family that is row-key order, which is the order a segment
            // builder demands.
            Some((best_position, best_locality, best_key)) => {
                (candidate, iterators[position].sort_key(), row_key)
                    < (best_locality, iterators[best_position].sort_key(), best_key)
            }
            None => true,
        };
        if take {
            best = Some((position, candidate, row_key));
        }
    }
    best.map(|(position, _, _)| position)
}

#[cfg(test)]
mod tests {
    use super::{
        locality_of, refill_iterators, LocalityGrouping, SegmentBlockLoader, SegmentRowIterator,
    };
    use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily};
    use loonfs_types::format::segment_blocks::{BlockHandle, DecodedDataBlock, SegmentIndexEntry};
    use loonfs_types::{CommitSeq, DisplayName, InodeId, NameKey};
    use std::sync::{Arc, Mutex};

    fn bind(parent: u64, name: &str, bind_seq: u64) -> MetadataRow {
        MetadataRow::DirentryBinding(crate::metadata::DirentryBindingRecord {
            parent_inode_id: InodeId(u128::from(parent)),
            name_key: NameKey::parse(name).expect("name key"),
            state: loonfs_types::format::manifest::DirentryBindingState::Bound {
                display_name: DisplayName::parse(name).expect("display name"),
                revision: Some(crate::test_support::revision_summary()),
            },
            child_inode_id: InodeId(42),
            child_kind: loonfs_types::InodeKind::File,
            child_created_by: loonfs_types::ActorId::loonfs(),
            child_created_at_ms: 4_200,
            committed_seq: CommitSeq(bind_seq),
            delta_index: 0,
            commit_id: crate::test_support::binding_commit_id(),
            committed_by: loonfs_types::ActorId::loonfs(),
            committed_at_ms: 0,
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: CommitSeq(bind_seq),
                delta_index: 0,
            },
        })
    }

    fn unbind(parent: u64, name: &str, bind_seq: u64) -> MetadataRow {
        MetadataRow::DirentryBinding(crate::metadata::DirentryBindingRecord {
            parent_inode_id: InodeId(u128::from(parent)),
            name_key: NameKey::parse(name).expect("name key"),
            child_inode_id: InodeId(42),
            child_kind: loonfs_types::InodeKind::File,
            child_created_by: loonfs_types::ActorId::loonfs(),
            child_created_at_ms: 4_200,
            committed_seq: CommitSeq(bind_seq + 1),
            delta_index: 0,
            commit_id: crate::test_support::binding_commit_id(),
            committed_by: loonfs_types::ActorId::loonfs(),
            committed_at_ms: 0,
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: CommitSeq(bind_seq + 1),
                delta_index: 0,
            },
            state: loonfs_types::format::manifest::DirentryBindingState::Unbound {},
        })
    }

    const SLOT_AND_CHILD: LocalityGrouping = LocalityGrouping::LeadingKeyComponents(3);

    #[test]
    fn changes_to_one_slot_and_child_share_a_locality_group() {
        let bound = bind(7, "report.txt", 11);
        let retired = unbind(7, "report.txt", 11);
        let bind_key = bound.row_key_for_family(MetadataRowFamily::DirentryBindings);
        let unbind_key = retired.row_key_for_family(MetadataRowFamily::DirentryBindings);

        assert_eq!(
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &bind_key,
                SLOT_AND_CHILD
            ),
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &unbind_key,
                SLOT_AND_CHILD
            ),
        );
        let regenerated =
            bind(7, "report.txt", 12).row_key_for_family(MetadataRowFamily::DirentryBindings);
        assert_eq!(
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &bind_key,
                SLOT_AND_CHILD
            ),
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &regenerated,
                SLOT_AND_CHILD
            ),
        );
        // Another name under the same parent is a different group: the rules
        // read one binding, not one directory.
        let other =
            bind(7, "other.txt", 11).row_key_for_family(MetadataRowFamily::DirentryBindings);
        assert_ne!(
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &bind_key,
                SLOT_AND_CHILD
            ),
            locality_of(MetadataRowFamily::DirentryBindings, &other, SLOT_AND_CHILD),
        );
        // And so is the same name under another parent.
        let elsewhere =
            bind(8, "report.txt", 11).row_key_for_family(MetadataRowFamily::DirentryBindings);
        assert_ne!(
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &bind_key,
                SLOT_AND_CHILD
            ),
            locality_of(
                MetadataRowFamily::DirentryBindings,
                &elsewhere,
                SLOT_AND_CHILD
            ),
        );
    }

    #[test]
    fn locality_order_follows_row_key_order() {
        let mut keys: Vec<String> = ["a", "ab", "b", "a-b"]
            .into_iter()
            .flat_map(|name| {
                [11u64, 12].map(|seq| {
                    bind(7, name, seq).row_key_for_family(MetadataRowFamily::DirentryBindings)
                })
            })
            .collect();
        keys.sort();

        let localities: Vec<&str> = keys
            .iter()
            .map(|key| locality_of(MetadataRowFamily::DirentryBindings, key, SLOT_AND_CHILD))
            .collect();
        let mut runs = localities.clone();
        runs.dedup();
        let mut distinct = runs.clone();
        distinct.sort_unstable();
        distinct.dedup();
        assert_eq!(
            runs.len(),
            distinct.len(),
            "a group must not reappear after another group began: {localities:?}"
        );
        assert!(
            runs.windows(2).all(|pair| pair[0] < pair[1]),
            "grouping order must be row-key order: {runs:?}"
        );
    }

    /// A loader of one in-memory segment of two-row blocks that returns at
    /// most two blocks of each request, and records how many blocks each
    /// request asked for.
    struct ShortBatches {
        blocks: Vec<Arc<DecodedDataBlock<String>>>,
        index: Arc<Vec<SegmentIndexEntry>>,
        requests: Mutex<Vec<usize>>,
    }

    impl ShortBatches {
        fn new(block_count: u64) -> Self {
            let row_key = |row: u64| format!("key-{row:03}");
            let blocks = (0..block_count)
                .map(|block| {
                    let row_keys = vec![row_key(2 * block), row_key(2 * block + 1)];
                    Arc::new(DecodedDataBlock {
                        rows: row_keys.clone(),
                        row_keys,
                    })
                })
                .collect();
            let index = (0..block_count)
                .map(|block| SegmentIndexEntry {
                    last_row_key: row_key(2 * block + 1),
                    block: BlockHandle {
                        offset: block * 100,
                        stored_bytes: 100,
                        decoded_bytes: 100,
                        crc32c: 0,
                    },
                    inline_extents_offset: None,
                })
                .collect();
            Self {
                blocks,
                index: Arc::new(index),
                requests: Mutex::new(Vec::new()),
            }
        }
    }

    impl SegmentBlockLoader<String, ()> for ShortBatches {
        type Error = ();

        async fn load_index(&self, segment: ()) -> Result<(Arc<Vec<SegmentIndexEntry>>, ()), ()> {
            Ok((Arc::clone(&self.index), segment))
        }

        async fn load_data_blocks(
            &self,
            _segment: (),
            entries: Vec<SegmentIndexEntry>,
            _max_decoded_bytes: usize,
        ) -> Result<Vec<Arc<DecodedDataBlock<String>>>, ()> {
            self.requests.lock().expect("requests").push(entries.len());
            let first = usize::try_from(entries[0].block.offset / 100).expect("block number");
            let count = entries.len().min(2);
            Ok(self.blocks[first..first + count].to_vec())
        }

        /// The segment of strings has no inline extent blocks.
        fn locate_inline_extent_blocks(
            &self,
            _segment: &(),
            _index: &[SegmentIndexEntry],
            _position: usize,
            _block: &DecodedDataBlock<String>,
        ) -> Result<Vec<Option<BlockHandle>>, ()> {
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn a_refill_that_loads_a_shorter_prefix_loads_the_rest_on_the_next_refill() {
        let loader = ShortBatches::new(5);
        let mut iterator = SegmentRowIterator::new((), vec![()], Some("key-001".to_owned()));
        let mut rows = Vec::new();
        loop {
            refill_iterators(&loader, std::slice::from_mut(&mut iterator), usize::MAX)
                .await
                .expect("refill");
            if iterator.head().is_none() {
                break;
            }
            assert!(iterator.resident_blocks() <= 2);
            while iterator.head().is_some() {
                rows.push(iterator.take_head());
            }
        }
        let expected: Vec<_> = (1..10).map(|row| format!("key-{row:03}")).collect();
        assert_eq!(rows, expected);
        assert_eq!(*loader.requests.lock().expect("requests"), [5, 3, 1]);
    }
}
