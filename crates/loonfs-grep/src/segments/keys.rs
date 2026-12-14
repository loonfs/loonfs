//! The reads of the rows at a set of keys in an index's segments: content
//! values' `texts` rows, which tell a build step or a query's tail scan
//! whether the index has examined a value, and value table rows.

use super::GrepSegments;
use crate::codec::{lookup, ContentValue, IndexRow};
use crate::index_read::{load_data_block, load_index_block};
use crate::{GrepError, Result};
use futures::{future, stream, StreamExt, TryStreamExt};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::lookup_keys::after_row_key;
use loonfs_types::format::manifest::ExtensionSegmentRef;
use loonfs_types::format::segment_blocks::{
    index_blocks_for_key_range, key_range_may_intersect, BlockHandle,
};
use std::collections::{BTreeMap, BTreeSet};

/// The row at one key that a read looks up.
pub(super) struct KeyLookup {
    /// The row's filter key, when the segments' filters decide whether a
    /// segment may hold the row.
    probe: Option<String>,
    row_key: String,
    /// The exclusive bound just after `row_key`.
    upper_bound: String,
}

impl KeyLookup {
    pub(super) fn new(row_key: String, probe: Option<String>) -> Self {
        Self {
            probe,
            upper_bound: after_row_key(&row_key),
            row_key,
        }
    }
}

/// A row that a read found, with the positions of its lookup and of its
/// segment.
pub(super) struct FoundRow {
    pub(super) lookup: usize,
    pub(super) segment: usize,
    pub(super) row: IndexRow,
}

/// One data block of one segment, and the lookups whose rows the block may
/// contain.
///
/// The block refers to its segment and its lookups by position, so a read of
/// the block is a future without borrowed arguments. (A server's router
/// requires a handler's future to be `Send`, and a stream whose closures take
/// borrowed arguments makes the future fail that check.)
struct KeyBlock {
    /// The position of the block's segment in the segments that the read
    /// reads.
    segment: usize,
    handle: BlockHandle,
    /// The positions of the lookups whose keys the block may contain.
    lookups: Vec<usize>,
}

impl<S: ObjectStore + ?Sized> GrepSegments<'_, S> {
    /// Returns whether each of `values` that has a `texts` row in `segments`
    /// was eligible, and leaves out the values without a row.
    ///
    /// Rows of one value in two segments record the same eligibility, because
    /// eligibility is a property of the bytes, so a disagreement is index
    /// corruption.
    pub(crate) async fn text_rows(
        &self,
        segments: &[ExtensionSegmentRef],
        values: &BTreeSet<ContentValue>,
        in_flight: usize,
    ) -> Result<BTreeMap<ContentValue, bool>> {
        let values: Vec<&ContentValue> = values.iter().collect();
        let lookups: Vec<KeyLookup> = values
            .iter()
            .map(|value| {
                let content_id = value.content_id();
                KeyLookup::new(
                    lookup::text_row_key(&content_id, value.size_bytes),
                    Some(lookup::text_probe(&content_id)),
                )
            })
            .collect();
        let mut texts = BTreeMap::new();
        for found in self.rows_at_keys(segments, &lookups, in_flight).await? {
            let IndexRow::Text(row) = found.row else {
                return Err(GrepError::IndexCorrupt {
                    message: format!(
                        "index segment `{}` has a row of another family under a `texts` key",
                        self.object_key(&segments[found.segment])
                    ),
                });
            };
            let value = values[found.lookup];
            if texts.insert(*value, row.eligible) == Some(!row.eligible) {
                return Err(GrepError::IndexCorrupt {
                    message: format!(
                        "the index records content `{}` of {} bytes as both eligible and \
                         ineligible",
                        value.content_id(),
                        value.size_bytes
                    ),
                });
            }
        }
        Ok(texts)
    }

    /// Returns the rows at the keys of `lookups` in `segments`.
    ///
    /// The read reads the filter of each segment whose key range covers a
    /// lookup with a probe once, and probes it for each such lookup. Then it
    /// reads the index block of each segment that may hold a row, and each
    /// data block that a key falls in, once. So however many keys a call
    /// looks up, it reads each segment's filter, index block, and data blocks
    /// at most once, and it reads nothing from a segment whose key range
    /// covers none of the keys.
    ///
    /// The segments are read `in_flight` at a time. The filter and index reads
    /// of a batch all finish before the batch's data blocks are read, with at
    /// most `in_flight` data block reads in flight, and then the next batch
    /// starts. A sliding window over both stages would keep a segment's
    /// started index read without polling it while the window of data block
    /// reads was full, and a read that isn't polled can keep something that
    /// the polled reads need, such as the store's credentials while that read
    /// refreshes them. Reading a batch's data blocks right after the batch's
    /// index blocks, rather than after every segment's index block, also
    /// reads a block that a whole-segment load cached before later segments'
    /// loads can evict that block.
    pub(super) async fn rows_at_keys(
        &self,
        segments: &[ExtensionSegmentRef],
        lookups: &[KeyLookup],
        in_flight: usize,
    ) -> Result<Vec<FoundRow>> {
        let mut found = Vec::new();
        for (batch, batch_segments) in segments.chunks(in_flight).enumerate() {
            let first = batch * in_flight;
            let blocks =
                future::try_join_all(batch_segments.iter().enumerate().map(
                    |(offset, descriptor)| self.key_blocks(first + offset, descriptor, lookups),
                ))
                .await?;
            let mut reads = stream::iter(blocks.into_iter().flatten())
                .map(|block| {
                    let descriptor = &segments[block.segment];
                    async move {
                        let data = load_data_block(
                            self.store,
                            self.block_cache,
                            &self.object_key(descriptor),
                            &descriptor.segment_id,
                            &block.handle,
                        )
                        .await?;
                        Ok::<_, GrepError>((block, data))
                    }
                })
                .buffered(in_flight);
            while let Some((block, data)) = reads.try_next().await? {
                for position in block.lookups {
                    if let Ok(row) = data.row_keys.binary_search_by(|row_key| {
                        row_key.as_str().cmp(&lookups[position].row_key)
                    }) {
                        found.push(FoundRow {
                            lookup: position,
                            segment: block.segment,
                            row: data.rows[row].clone(),
                        });
                    }
                }
            }
        }
        Ok(found)
    }

    /// Returns the data blocks of `descriptor` (the segment at position
    /// `segment`) that may contain the rows of `lookups`, each with the
    /// lookups whose keys the block may contain.
    ///
    /// Only the keys in the segment's key range that the segment's filter
    /// admits, or that have no probe, are looked up in the segment's index.
    async fn key_blocks(
        &self,
        segment: usize,
        descriptor: &ExtensionSegmentRef,
        lookups: &[KeyLookup],
    ) -> Result<Vec<KeyBlock>> {
        let in_range: Vec<usize> = (0..lookups.len())
            .filter(|position| {
                let lookup = &lookups[*position];
                key_range_may_intersect(
                    &descriptor.min_row_key,
                    &descriptor.max_row_key,
                    descriptor.row_count,
                    &lookup.row_key,
                    Some(&lookup.upper_bound),
                )
            })
            .collect();
        let filter = if in_range
            .iter()
            .any(|position| lookups[*position].probe.is_some())
        {
            Some(self.filter(descriptor).await?)
        } else {
            None
        };
        let admitted: Vec<usize> = in_range
            .into_iter()
            .filter(|position| match (&filter, &lookups[*position].probe) {
                (Some(filter), Some(probe)) => filter.may_contain(probe),
                _ => true,
            })
            .collect();
        if admitted.is_empty() {
            return Ok(Vec::new());
        }
        let entries = load_index_block(
            self.store,
            self.block_cache,
            &self.object_key(descriptor),
            descriptor,
        )
        .await?;
        let mut blocks: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
        for position in admitted {
            let lookup = &lookups[position];
            if let Some(index) =
                index_blocks_for_key_range(&entries, &lookup.row_key, Some(&lookup.upper_bound))
                    .next()
            {
                blocks.entry(index).or_default().push(position);
            }
        }
        Ok(blocks
            .into_iter()
            .map(|(index, lookups)| KeyBlock {
                segment,
                handle: entries[index].block,
                lookups,
            })
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::GrepSegments;
    use crate::cache::GrepBlockCache;
    use crate::codec::{ContentValue, IndexRow};
    use crate::index_read::{segment_object_bytes, MAX_WHOLE_SEGMENT_LOAD_BYTES};
    use loonfs::engine::DecodedBlockCacheConfig;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_test_support::clock::bounded;
    use loonfs_test_support::stores::{
        Intercept, InterceptStore, Interceptor, KeyPredicate, OperationContext, OperationKind,
        RecordingStore,
    };
    use loonfs_types::{ContentId, NamespaceId};
    use std::collections::{BTreeMap, BTreeSet};
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::{OwnedSemaphorePermit, Semaphore};

    const SEGMENTS: u64 = 4;
    /// Enough `texts` rows that a segment's filter isn't inline.
    const SMALL_SEGMENT_ROWS: u64 = 1_024;
    /// Enough `texts` rows that a segment is too large to read whole.
    const LARGE_SEGMENT_ROWS: u64 = 32_768;
    /// The values of each segment that the lookup asks for.
    const FOUND_PER_SEGMENT: u64 = 16;

    fn value(id: u64) -> ContentValue {
        ContentValue::new(&ContentId::from_be_bytes(u128::from(id).to_be_bytes()), id)
    }

    /// Checks that a lookup of many values reads each segment's filter,
    /// index block, and data block once, rather than once for each value, and
    /// that a block cache turns those reads into one load of each segment.
    #[tokio::test]
    async fn a_texts_lookup_reads_each_segment_once_whatever_the_number_of_values() {
        texts_lookup_reads(SMALL_SEGMENT_ROWS, false, [3, 1]).await;
    }

    /// Checks that through a block cache, a lookup in a segment too large to
    /// read whole reads the segment's filter and index block in one GET, and
    /// then the data block.
    #[tokio::test]
    async fn a_cached_lookup_in_a_large_segment_reads_its_filter_and_index_in_one_get() {
        texts_lookup_reads(LARGE_SEGMENT_ROWS, true, [3, 2]).await;
    }

    /// Writes `SEGMENTS` segments of `rows_per_segment` rows each, larger
    /// than the whole-segment load when `large`, looks up values in all of
    /// them, and checks the GETs per segment of an uncached lookup and of a
    /// lookup through a block cache, in that order.
    async fn texts_lookup_reads(rows_per_segment: u64, large: bool, gets_per_segment: [usize; 2]) {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace_id = NamespaceId::parse("texts-lookups").expect("namespace id");
        let uncached = GrepSegments {
            store: &store,
            namespace_id: &namespace_id,
            block_cache: None,
        };
        // The `n`th row has the value with the odd ID `2n + 1`, in segment
        // `n % SEGMENTS`, so every segment's key range covers every value,
        // as a build step's run usually does, because content IDs are
        // random. The lookup asks for the first values of each segment, and
        // as many values with even IDs between them, which have no row.
        let mut segments = Vec::new();
        let mut expected = BTreeMap::new();
        let mut values = BTreeSet::new();
        for segment in 0..SEGMENTS {
            let mut rows = Vec::new();
            for row in 0..rows_per_segment {
                let n = row * SEGMENTS + segment;
                let eligible = !n.is_multiple_of(3);
                rows.push(IndexRow::text(&value(2 * n + 1), eligible));
                if row < FOUND_PER_SEGMENT {
                    expected.insert(value(2 * n + 1), eligible);
                    values.extend([value(2 * n + 1), value(2 * n + 2)]);
                }
            }
            rows.sort_by_key(IndexRow::row_key);
            let run = uncached
                .write_run(rows, NonZeroUsize::MAX)
                .await
                .expect("write a run");
            assert_eq!(run.len(), 1);
            assert!(run[0].filter_inline.is_none());
            let object_bytes = segment_object_bytes("texts", &run[0]).expect("the segment's size");
            assert_eq!(
                object_bytes > MAX_WHOLE_SEGMENT_LOAD_BYTES,
                large,
                "a segment of {object_bytes} bytes"
            );
            segments.extend(run);
        }

        let cache = GrepBlockCache::new(DecodedBlockCacheConfig::new(16 << 20));
        for (block_cache, gets_per_segment) in
            [None, Some(&cache)].into_iter().zip(gets_per_segment)
        {
            store.reset();
            let found = GrepSegments {
                block_cache,
                ..uncached
            }
            .text_rows(&segments, &values, 8)
            .await
            .expect("look up the values");
            assert_eq!(found, expected);
            assert_eq!(
                store.take_gets().len(),
                gets_per_segment * segments.len(),
                "with a cache: {}",
                block_cache.is_some()
            );
        }
    }

    /// Checks that a read of many ordinals in a run's value table reads each
    /// segment's index block and data block once, and that a block cache
    /// turns those reads into one load of each segment.
    #[tokio::test]
    async fn a_value_table_read_reads_each_segment_once_whatever_the_number_of_ordinals() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let namespace_id = NamespaceId::parse("value-lookups").expect("namespace id");
        let uncached = GrepSegments {
            store: &store,
            namespace_id: &namespace_id,
            block_cache: None,
        };
        let rows_per_segment =
            NonZeroUsize::new(loonfs_types::usize_from_u64(SMALL_SEGMENT_ROWS)).expect("rows");
        let rows = (0..SEGMENTS * SMALL_SEGMENT_ROWS)
            .map(|ordinal| IndexRow::value(ordinal, &value(ordinal)))
            .collect();
        let run = uncached
            .write_run(rows, rows_per_segment)
            .await
            .expect("write a run");
        assert_eq!(run.len(), loonfs_types::usize_from_u64(SEGMENTS));
        let ordinals: BTreeSet<u64> = (0..SEGMENTS)
            .flat_map(|segment| {
                (0..FOUND_PER_SEGMENT).map(move |row| segment * SMALL_SEGMENT_ROWS + row * 3)
            })
            .collect();

        let cache = GrepBlockCache::new(DecodedBlockCacheConfig::new(16 << 20));
        for (block_cache, gets_per_segment) in [(None, 2), (Some(&cache), 1)] {
            store.reset();
            let values = GrepSegments {
                block_cache,
                ..uncached
            }
            .table_values(&run, &ordinals)
            .await
            .expect("read the values");
            assert!(ordinals
                .iter()
                .all(|ordinal| values[ordinal] == value(*ordinal)));
            assert_eq!(
                store.take_gets().len(),
                gets_per_segment * run.len(),
                "with a cache: {}",
                block_cache.is_some()
            );
        }
    }

    /// Lets one GET run at a time: a GET keeps the store's only slot until
    /// its future finishes or is dropped.
    #[derive(Debug)]
    struct OneGetAtATime(Arc<Semaphore>);

    #[async_trait::async_trait]
    impl Interceptor for OneGetAtATime {
        type Guard = Option<OwnedSemaphorePermit>;

        async fn before(&self, context: &OperationContext<'_>) -> (Intercept, Self::Guard) {
            let OperationKind::Get { .. } = context.kind() else {
                return (Intercept::Continue, None);
            };
            let slot = Arc::clone(&self.0)
                .acquire_owned()
                .await
                .expect("the slot is never closed");
            (Intercept::Continue, Some(slot))
        }
    }

    /// Checks that a lookup finishes when its store runs one GET at a time.
    ///
    /// The lookup reads two segments without a cache, two reads at a time.
    /// The slot goes to the first segment's filter read, then the second's,
    /// then the first segment's index read, then the second's. So when the
    /// first segment's index read finishes, the slot goes to the second
    /// segment's index read, and the first segment's two data block reads
    /// wait for that read. A lookup that read the first segment's data blocks
    /// without polling the second segment's index read would never get the
    /// slot.
    #[tokio::test]
    async fn a_lookup_finishes_when_its_store_runs_one_get_at_a_time() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = InterceptStore::with_interceptor(
            LocalFsStore::new(directory.path()).expect("store"),
            OneGetAtATime(Arc::new(Semaphore::new(1))),
        );
        let namespace_id = NamespaceId::parse("one-get").expect("namespace id");
        let segments = GrepSegments {
            store: &store,
            namespace_id: &namespace_id,
            block_cache: None,
        };
        // Segment 0 has the values with IDs `2n + 1` and segment 1 those
        // with IDs `2n + 2`. The lookup asks for segment 0's first and last
        // values, which are in different data blocks, and segment 1's first.
        let mut run_segments = Vec::new();
        let mut expected = BTreeMap::new();
        for segment in 0..2 {
            let mut rows: Vec<IndexRow> = (0..SMALL_SEGMENT_ROWS)
                .map(|n| IndexRow::text(&value(2 * n + 1 + segment), true))
                .collect();
            rows.sort_by_key(IndexRow::row_key);
            let run = segments
                .write_run(rows, NonZeroUsize::MAX)
                .await
                .expect("write a run");
            assert_eq!(run.len(), 1);
            run_segments.extend(run);
        }
        for id in [1, 2 * SMALL_SEGMENT_ROWS - 1, 2] {
            expected.insert(value(id), true);
        }
        let values: BTreeSet<ContentValue> = expected.keys().copied().collect();
        let found = bounded(
            Duration::from_secs(20),
            segments.text_rows(&run_segments, &values, 2),
        )
        .await
        .expect("the lookup finishes")
        .expect("look up the values");
        assert_eq!(found, expected);
    }
}
