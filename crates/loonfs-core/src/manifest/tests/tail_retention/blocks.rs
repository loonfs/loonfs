//! The ranges of inline extent blocks that a compaction fetches, the blocks
//! that it inserts into the block cache, and the blocks that a layout
//! lookup reads.

use super::*;
use crate::segment::inline_extent_block_load::{
    load_inline_extent_block, InlineExtentBlockLocation,
};
use crate::segment::{BlocksPerRefill, PageBounds};
use loonfs_types::format::manifest::lookup_keys;
use std::num::NonZeroUsize;

/// A store that records the GETs of metadata segments.
fn recording_store(directory: &tempfile::TempDir) -> RecordingStore<LocalFsStore> {
    RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
    )
}

/// Layout rows of `chains` at `seq`, each with an inline extent of
/// `inline_bytes` that doesn't compress.
fn rows_of(chains: impl IntoIterator<Item = u32>, inline_bytes: u64, seq: u64) -> Vec<MetadataRow> {
    chains
        .into_iter()
        .map(|chain| layout(&content_id(chain), inline_bytes, 0, seq))
        .collect()
}

/// Compacts `window` of `runs` under the input bound `max_decoded_input_bytes`
/// and returns the GETs of the inline extent blocks of `input`, after it
/// checks that the output's blocks are the input's stored bytes.
async fn block_gets_of_compaction(
    store: &RecordingStore<LocalFsStore>,
    runs: &[MetadataRunManifest],
    window: Range<u64>,
    input: &[MetadataSegmentRef],
    max_decoded_input_bytes: usize,
) -> Vec<loonfs_objectstore::ByteRange> {
    let input_blocks = stored_inline_extent_blocks(store.inner(), input).await;
    store.reset();
    let policy = MetadataRunPolicy {
        max_decoded_input_bytes_per_step: NonZeroUsize::new(max_decoded_input_bytes)
            .expect("a bound"),
        ..MetadataRunPolicy::default()
    };
    let (_, output) = compact_with(
        store,
        runs,
        window,
        policy,
        &MetadataSegmentCache::unshared(0),
    )
    .await
    .expect("compact");
    let fetched = inline_extent_block_gets(store, input).await;
    let output_blocks = stored_inline_extent_blocks(store.inner(), &output).await;
    for (key, stored) in &output_blocks {
        assert_eq!(Some(stored), input_blocks.get(key), "{key}");
    }
    fetched
}

/// Checks that a block range takes at most half of the iterator's share of
/// the compaction's input bound, and always the block that started the
/// fetch.
/// A base compaction keeps two adjacent chains of six, each with an inline
/// extent of 60 KiB. Under the default bound one GET fetches both kept
/// blocks, and under a bound of 160 KiB, whose half doesn't fit two blocks,
/// each kept block is fetched alone.
#[tokio::test]
async fn a_block_range_takes_at_most_half_of_the_iterators_share() {
    let directory = tempdir().expect("directory");
    let store = recording_store(&directory);
    let referenced = [8, 9].map(content_id);
    let runs = write_runs(
        &store,
        &referenced,
        vec![rows_of([1, 2, 3, 4, 8, 9], 60 * 1024, 1)],
    )
    .await;
    let input = layout_segments_of(&runs, 0);
    for (bound, gets) in [(64 * 1024 * 1024, 1), (160 * 1024, 2)] {
        let fetched = block_gets_of_compaction(&store, &runs, 0..1, &input, bound).await;
        assert_eq!(fetched.len(), gets, "{bound}: {fetched:?}");
    }
}

/// Checks that one block range can take the blocks of rows in two data
/// blocks of a segment. A delta compaction keeps 300 rows with inline
/// extents of 1 KiB, whose layout rows fill two data blocks, and fetches
/// every block with one GET.
#[tokio::test]
async fn a_block_range_crosses_a_data_block_boundary() {
    let directory = tempdir().expect("directory");
    let store = recording_store(&directory);
    let runs = write_runs(
        &store,
        &[],
        vec![rows_of([1], 10, 1), rows_of(100..400, 1024, 2)],
    )
    .await;
    let input = layout_segments_of(&runs, 1);
    let [segment] = input.as_slice() else {
        panic!("one layouts segment: {input:?}");
    };
    let (index, _) = index_block_load::load_segment_index_for_compaction(store.inner(), segment)
        .await
        .expect("index");
    assert!(index.len() >= 2, "{} data blocks", index.len());
    assert!(index_block_load::segment_object_bytes(segment) > 256 * 1024);
    let fetched = block_gets_of_compaction(&store, &runs, 1..2, &input, 64 * 1024 * 1024).await;
    assert_eq!(fetched.len(), 1, "{fetched:?}");
    let start = index[0].inline_extents_offset.expect("an offset");
    let end = segment
        .extent_filter_block
        .expect("an extent filter")
        .offset;
    assert_eq!(
        (fetched[0].start_inclusive, fetched[0].end_exclusive),
        (start, end)
    );
}

/// Checks that a compaction drops an iterator's block range when the
/// iterator opens the next segment of its run. The run has two layouts
/// segments with the same shape, so the second segment's blocks are at the
/// offsets of the first one's, and a kept range of the first segment would
/// copy the wrong bytes. The compaction fetches one range from each segment
/// and copies each block unchanged.
#[tokio::test]
async fn a_block_range_is_dropped_when_the_iterator_opens_the_next_segment() {
    let directory = tempdir().expect("directory");
    let store = recording_store(&directory);
    let mut runs = write_runs(&store, &[], vec![rows_of([1], 10, 1), rows_of([2], 10, 2)]).await;
    let cache = MetadataSegmentCache::unshared(0);
    let mut puts = MetadataSegmentPuts::new(&store, &cache, SegmentWriter::Compaction);
    let mut segments = Vec::new();
    let namespace_id = namespace_id();
    for chains in [10..15, 20..25] {
        let mut writer =
            MetadataSegmentWriter::new(ApiMetadataRowFamily::ContentLayouts, &namespace_id);
        for row in rows_of(chains, 60 * 1024, 2) {
            writer.push(write_of(&row), &mut |_| {});
        }
        segments.extend(writer.finish(&mut puts).await.expect("write a segment"));
    }
    puts.finish().await.expect("finish the puts");
    // The newest-first runs are the revisions run, then run 1, then run 0.
    runs[1].segments = vec![MetadataFamilySegments {
        family: ApiMetadataRowFamily::ContentLayouts,
        segments: segments.clone(),
    }];
    let fetched = block_gets_of_compaction(&store, &runs, 1..2, &segments, 64 * 1024 * 1024).await;
    assert_eq!(fetched.len(), 2, "{fetched:?}");
}

/// Checks that a compaction inserts the inline extent blocks of an output
/// segment that a read would fetch whole into the block cache, so a read of
/// each block sends no GET.
#[tokio::test]
async fn a_small_compaction_output_inserts_its_inline_extent_blocks() {
    let directory = tempdir().expect("directory");
    let store = recording_store(&directory);
    let runs = write_runs(
        &store,
        &[],
        vec![rows_of([1], 10, 1), rows_of([2, 3, 4], 1024, 2)],
    )
    .await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let (_, output) = compact_with(&store, &runs, 1..2, MetadataRunPolicy::default(), &cache)
        .await
        .expect("compact");
    let [segment] = output.as_slice() else {
        panic!("one output segment: {output:?}");
    };
    assert!(index_block_load::segment_object_bytes(segment) <= 256 * 1024);
    let reads = crate::test_support::segment_rows_with_inline_extents(store.inner(), segment).await;
    store.reset();
    let mut blocks = 0;
    for handle in reads.iter().filter_map(|read| read.handle) {
        let location = InlineExtentBlockLocation {
            segment: segment.clone(),
            handle,
        };
        load_inline_extent_block(&store, Some(&cache), &location)
            .await
            .expect("the block");
        blocks += 1;
    }
    assert_eq!(blocks, 3);
    assert_eq!(store.snapshot(), Vec::new());
}

/// Checks that a layout lookup reads the inline extent block of the chain's
/// greatest row and no block of the chain's older row in an older run. The
/// older run's segment starts with a row that sorts before the chain's, so
/// the lookup opens it first and meets the older row first, and a lookup
/// that read a block for each row that it meets would read the older row's
/// block. Both segments are larger than a segment that LoonFS fetches whole.
#[tokio::test]
async fn a_layout_lookup_reads_no_block_of_an_older_row_in_an_older_run() {
    let directory = tempdir().expect("directory");
    let store = recording_store(&directory);
    let chain = content_id(10);
    let mut older = rows_of([1, 2, 3, 4], 60 * 1024, 1);
    older.push(layout(&chain, 30 * 1024, 0, 1));
    let mut newer = rows_of([20, 21, 22, 23], 60 * 1024, 2);
    newer.push(layout(&chain, 60 * 1024, 0, 2));
    let runs = write_runs(&store, &[], vec![older, newer]).await;
    let (older, newer) = (layout_segments_of(&runs, 0), layout_segments_of(&runs, 1));
    for segment in older.iter().chain(&newer) {
        assert!(index_block_load::segment_object_bytes(segment) > 256 * 1024);
    }
    let cache = MetadataSegmentCache::unshared(0);
    // The lookup reads the two layout runs, without the empty revisions run.
    let segments = scan::VerifiedMetadataSegments::from_runs(&store, &cache, runs[1..].to_vec());
    store.reset();
    let prefix = lookup_keys::content_layout_prefix(&chain);
    let upper = loonfs_types::format::segment_blocks::string_prefix_upper_bound(&prefix);
    let rows = segments
        .scan_range_recording::<Option<InlineExtentBlockLocation>>(
            ApiMetadataRowFamily::ContentLayouts,
            &prefix,
            upper.as_deref(),
            PageBounds {
                max_rows: 1,
                max_bytes: usize::MAX,
            },
            Some(&lookup_keys::content_layout_probe(&chain)),
            BlocksPerRefill::One,
        )
        .await
        .expect("the lookup");
    let [(_, (_, Some(location)))] = rows.as_slice() else {
        panic!("the greatest row with its location: {rows:?}");
    };
    assert_eq!(location.segment, newer[0]);
    assert_eq!(inline_extent_block_gets(&store, &older).await, Vec::new());
    assert_eq!(inline_extent_block_gets(&store, &newer).await, Vec::new());
    segments
        .load_inline_extent_block(location)
        .await
        .expect("the block");
    assert_eq!(inline_extent_block_gets(&store, &older).await, Vec::new());
    assert_eq!(inline_extent_block_gets(&store, &newer).await.len(), 1);
}
