//! The data blocks that a read fetches: a lookup fetches the one block that
//! has its key, a bounded scan fetches the blocks of its key range, and each
//! read inserts the blocks that it fetches into the block cache, so a later
//! read through another view sends no GET. A read that fetches a small
//! segment whole inserts the segment's data blocks only when they decode to
//! at most half the default segment target.

use super::bounded_pages::rows;
use super::*;
use crate::segment::block_memo::SessionBlockMemo;
use crate::segment::{KeyBlockLoad, LookupKey, RunsRead};
use loonfs_types::format::segment_blocks::index_blocks_for_key_range;
use std::collections::HashSet;

const FAMILY: ApiMetadataRowFamily = ApiMetadataRowFamily::DirentryBindings;

/// Writes `rows` into one segment whose data blocks close at
/// `block_target_bytes` decoded, and returns the segment with its index.
async fn segment_with_block_target(
    store: &impl ObjectStore,
    rows: &[MetadataRow],
    block_target_bytes: usize,
) -> (MetadataSegmentRef, Arc<Vec<SegmentIndexEntry>>) {
    family_segment(store, FAMILY, rows, block_target_bytes).await
}

/// Writes `rows`, in `family`'s key order, into one segment of `family`
/// whose data blocks close at `block_target_bytes` decoded, and returns the
/// segment with its index.
async fn family_segment(
    store: &impl ObjectStore,
    family: ApiMetadataRowFamily,
    rows: &[MetadataRow],
    block_target_bytes: usize,
) -> (MetadataSegmentRef, Arc<Vec<SegmentIndexEntry>>) {
    let mut builder = SegmentBlocksBuilder::new(
        NonZeroUsize::new(block_target_bytes).expect("a positive block target"),
    );
    for row in rows {
        builder
            .push(
                &row.row_key_for_family(family),
                &row.filter_key_for_family(family),
                row,
            )
            .expect("encode fixture row");
    }
    let descriptor = crate::test_support::namespace_store(
        store,
        &NamespaceId::parse("block-fetches").expect("namespace"),
    )
    .write_manifest_segment(family, builder.build().expect("finish segment"))
    .await
    .expect("write fixture segment");
    let index = index_block_load::load_segment_index(
        store,
        None,
        &SessionBlockMemo::default(),
        &descriptor,
    )
    .await
    .expect("index");
    (descriptor, index)
}

fn one_segment_runs(descriptor: MetadataSegmentRef) -> Vec<MetadataRunManifest> {
    vec![MetadataRunManifest {
        run_no: RunNo(1),
        run_seq: CommitSeq(1),
        tier: RunTier::Delta,
        segments: vec![MetadataFamilySegments {
            family: FAMILY,
            segments: vec![descriptor],
        }],
    }]
}

/// The ranges of the GETs since the last take that read data blocks, which
/// all sit before the segment's filter block.
fn data_gets(
    store: &RecordingStore<LocalFsStore>,
    descriptor: &MetadataSegmentRef,
) -> Vec<(u64, u64)> {
    store
        .take_gets()
        .into_iter()
        .filter_map(|(_, range)| range)
        .filter(|(start, _)| *start < descriptor.filter_block.offset)
        .collect()
}

/// The stored byte range of `index[blocks]` in the segment object.
fn stored_range(index: &[SegmentIndexEntry], blocks: std::ops::Range<usize>) -> (u64, u64) {
    let last = index[blocks.end - 1].block;
    (
        index[blocks.start].block.offset,
        last.offset + u64::from(last.stored_bytes),
    )
}

/// The first row of block `position` of `index`, among `rows` in key order.
fn first_row_of_block<'a>(
    rows: &'a [MetadataRow],
    index: &[SegmentIndexEntry],
    position: usize,
) -> &'a MetadataRow {
    rows.iter()
        .find(|row| row.row_key_for_family(FAMILY) > index[position - 1].last_row_key)
        .expect("the block has a first row")
}

/// Checks that a cold lookup of a key in a segment of many small blocks sends
/// one data GET, of exactly the block that has the key, that the same lookup
/// through a fresh view sends no GET, and that a lookup of a key in the next
/// block sends one GET of that block alone.
#[tokio::test]
async fn a_lookup_fetches_exactly_the_block_that_has_its_key() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    assert!(
        index.len() > 40,
        "the fixture has many blocks: {}",
        index.len()
    );
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let block = 20;
    let lookup = |row: &MetadataRow| {
        (
            row.row_key_for_family(FAMILY),
            row.filter_key_for_family(FAMILY),
        )
    };

    for (position, through_fresh_view) in [(block, false), (block, true), (block + 1, true)] {
        let row = first_row_of_block(&expected, &index, position);
        let (key, probe) = lookup(row);
        let view = scan::VerifiedMetadataSegments::from_runs(
            &store,
            &cache,
            one_segment_runs(descriptor.clone()),
        );
        store.reset();
        let found = view
            .find_row(FAMILY, &key, &probe, scan::BlocksPerRefill::One)
            .await
            .expect("look up the key");
        assert_eq!(found.as_ref(), Some(row));
        if through_fresh_view && position == block {
            assert_eq!(
                store.take_gets(),
                Vec::new(),
                "the first lookup inserted its block into the block cache"
            );
        } else if through_fresh_view {
            assert_eq!(
                store.take_gets(),
                vec![(
                    metadata_segment_object_key(&descriptor),
                    Some(stored_range(&index, position..position + 1))
                )],
                "a lookup in the next block fetches that block alone"
            );
        } else {
            assert_eq!(
                data_gets(&store, &descriptor),
                vec![stored_range(&index, position..position + 1)],
                "a cold lookup fetches the one block that has its key"
            );
        }
    }
}

/// Checks that a cold scan of a key range sends ranged GETs that cover the
/// range's blocks and nothing past them, one GET for a range under 1 MiB,
/// and that the same scan through a fresh view sends no GET.
#[tokio::test]
async fn a_bounded_scan_fetches_the_blocks_of_its_key_range_and_nothing_past_them() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    assert!(
        index.len() > 60,
        "the fixture has many blocks: {}",
        index.len()
    );

    // Each case is the first and the last block of the range.
    for (first, last) in [(10, 40), (41, index.len() - 2)] {
        let lower = format!("{}\0", index[first - 1].last_row_key);
        let upper = index[last].last_row_key.clone();
        assert_eq!(
            index_blocks_for_key_range(&index, &lower, Some(&upper)),
            first..last + 1
        );
        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let wanted: Vec<_> = expected
            .iter()
            .filter(|row| {
                let key = row.row_key_for_family(FAMILY);
                key >= lower && key < upper
            })
            .cloned()
            .collect();
        for through_fresh_view in [false, true] {
            let view = scan::VerifiedMetadataSegments::from_runs(
                &store,
                &cache,
                one_segment_runs(descriptor.clone()),
            );
            store.reset();
            let page: Vec<_> = view
                .scan_range(
                    FAMILY,
                    &lower,
                    Some(&upper),
                    usize::MAX,
                    None,
                    scan::BlocksPerRefill::KeyRange,
                )
                .await
                .expect("scan the key range")
                .into_iter()
                .map(|(_, row)| row)
                .collect();
            assert_eq!(page, wanted);
            if through_fresh_view {
                assert_eq!(store.take_gets(), Vec::new(), "blocks {first}..={last}");
                continue;
            }
            let mut gets = data_gets(&store, &descriptor);
            gets.sort_unstable();
            let (range_start, range_end) = stored_range(&index, first..last + 1);
            assert_eq!(gets.first().map(|get| get.0), Some(range_start));
            assert_eq!(gets.last().map(|get| get.1), Some(range_end));
            assert!(
                gets.windows(2).all(|pair| pair[0].1 == pair[1].0),
                "the GETs cover blocks {first}..={last} once: {gets:?}"
            );
            if range_end - range_start <= crate::limits::MAX_SCAN_REFILL_BYTES {
                assert_eq!(gets.len(), 1, "blocks {first}..={last}: {gets:?}");
            }
        }
    }
}

/// Checks that a read-ahead scan of a key range inside one block fetches
/// that block and the blocks after it, up to the refill's stored and decoded
/// caps, in one GET, and that
/// later scans of the key ranges in those blocks, through a fresh view, send
/// no GET.
#[tokio::test]
async fn a_read_ahead_scan_fetches_the_blocks_after_its_key_range() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let first = 10;
    // The blocks from `first` that fit in one refill of a scan with one
    // segment open.
    let (mut stored_bytes, mut decoded_bytes) = (0, 0);
    let end = first
        + index[first..]
            .iter()
            .take_while(|entry| {
                stored_bytes += u64::from(entry.block.stored_bytes);
                decoded_bytes += entry.block.decoded_bytes as usize;
                stored_bytes <= crate::limits::MAX_SCAN_REFILL_BYTES
                    && decoded_bytes <= crate::limits::MAX_SCAN_DECODED_BYTES
            })
            .count();
    assert!(end > first + 4, "a refill reads ahead {first}..{end}");
    let block_range = |block: usize| {
        (
            format!("{}\0", index[block - 1].last_row_key),
            index[block].last_row_key.clone(),
        )
    };
    let scan = |lower: &str, upper: &str, blocks_per_refill| {
        let (lower, upper) = (lower.to_owned(), upper.to_owned());
        let (store, cache, descriptor) = (&store, &cache, descriptor.clone());
        async move {
            scan::VerifiedMetadataSegments::from_runs(store, cache, one_segment_runs(descriptor))
                .scan_range(
                    FAMILY,
                    &lower,
                    Some(&upper),
                    usize::MAX,
                    None,
                    blocks_per_refill,
                )
                .await
                .expect("scan the key range")
                .len()
        }
    };

    let (lower, upper) = block_range(first);
    store.reset();
    assert!(scan(&lower, &upper, scan::BlocksPerRefill::ReadAhead).await > 0);
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, first..end)],
        "one GET of the range's block and the blocks after it"
    );
    for block in first + 1..end {
        let (lower, upper) = block_range(block);
        assert!(scan(&lower, &upper, scan::BlocksPerRefill::KeyRange).await > 0);
        assert_eq!(store.take_gets(), Vec::new(), "block {block} is cached");
    }
}

/// Checks that a warm scan over a fully cached segment keeps at most its
/// decoded budget of blocks and one more at once, though the cache has every
/// block of the segment.
#[tokio::test]
async fn a_warm_scan_over_a_cached_segment_keeps_at_most_its_budget_and_one_block() {
    use crate::limits::MAX_SCAN_DECODED_BYTES;
    use loonfs_types::format::manifest::lookup_keys;

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let segment_decoded_bytes: usize = index
        .iter()
        .map(|entry| entry.block.decoded_bytes as usize)
        .sum();
    assert!(
        segment_decoded_bytes > 2 * MAX_SCAN_DECODED_BYTES,
        "the segment is larger than a scan's budget: {segment_decoded_bytes}"
    );
    let smallest_block = index
        .iter()
        .map(|entry| entry.block.decoded_bytes as usize)
        .min()
        .expect("a block");
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let prefix = lookup_keys::direntry_parent_prefix(loonfs_types::ROOT_INODE_ID);
    let upper = string_prefix_upper_bound(&prefix);
    for (pass, blocks_per_refill) in [
        scan::BlocksPerRefill::KeyRange,
        scan::BlocksPerRefill::ReadAhead,
    ]
    .into_iter()
    .enumerate()
    {
        let view = scan::VerifiedMetadataSegments::from_runs(
            &store,
            &cache,
            one_segment_runs(descriptor.clone()),
        );
        store.reset();
        let page = view
            .scan_range(
                FAMILY,
                &prefix,
                upper.as_deref(),
                usize::MAX,
                None,
                blocks_per_refill,
            )
            .await
            .expect("scan the segment");
        assert_eq!(page.len(), expected.len());
        if pass == 0 {
            continue;
        }
        assert_eq!(store.take_gets(), Vec::new(), "the segment is cached");
        assert!(
            view.peak_resident_blocks() <= MAX_SCAN_DECODED_BYTES / smallest_block + 1,
            "a warm scan kept {} blocks",
            view.peak_resident_blocks()
        );
    }
}

/// Checks that a refill's caps count from the first block that it fetches:
/// a read-ahead scan whose key range starts in blocks that an earlier refill
/// cached and ends in the first block past them fetches from that block in
/// one GET as long as a cold refill from that block, not a GET shortened by
/// the cached blocks in front of it.
#[tokio::test]
async fn a_refill_that_starts_in_cached_blocks_fetches_a_full_refill_after_them() {
    use crate::limits::{MAX_SCAN_DECODED_BYTES, MAX_SCAN_REFILL_BYTES};

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    // The blocks from `start` that one refill of a scan with one segment
    // open takes when none of them is cached.
    let refill_end = |start: usize| {
        let (mut stored_bytes, mut decoded_bytes) = (0, 0);
        start
            + index[start..]
                .iter()
                .take_while(|entry| {
                    stored_bytes += u64::from(entry.block.stored_bytes);
                    decoded_bytes += entry.block.decoded_bytes as usize;
                    stored_bytes <= MAX_SCAN_REFILL_BYTES && decoded_bytes <= MAX_SCAN_DECODED_BYTES
                })
                .count()
    };
    let scan = |lower: String, upper: String| {
        let (store, cache, descriptor) = (&store, &cache, descriptor.clone());
        async move {
            scan::VerifiedMetadataSegments::from_runs(store, cache, one_segment_runs(descriptor))
                .scan_range(
                    FAMILY,
                    &lower,
                    Some(&upper),
                    usize::MAX,
                    None,
                    scan::BlocksPerRefill::ReadAhead,
                )
                .await
                .expect("scan the key range")
                .len()
        }
    };
    let first = 10;
    let cached_end = refill_end(first);
    assert!(
        refill_end(cached_end) < index.len(),
        "the segment has blocks past a second refill"
    );
    store.reset();
    assert!(
        scan(
            format!("{}\0", index[first - 1].last_row_key),
            index[first].last_row_key.clone()
        )
        .await
            > 0
    );
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, first..cached_end)]
    );

    // The key range covers the last two cached blocks and the first block
    // past them.
    store.reset();
    assert!(
        scan(
            format!("{}\0", index[cached_end - 3].last_row_key),
            index[cached_end].last_row_key.clone()
        )
        .await
            > 0
    );
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, cached_end..refill_end(cached_end))],
        "one GET from the first uncached block, as long as a cold refill"
    );
}

/// Checks that a scan's refills stay within their fixed caps whatever else
/// the process is doing: a scan over many more blocks than one refill takes
/// fetches each refill with one GET of at most `MAX_SCAN_REFILL_BYTES`
/// stored and at most `MAX_SCAN_DECODED_BYTES` decoded, the GETs cover the
/// range once, and each refill stops only where its next block would pass
/// one of the caps.
#[tokio::test]
async fn a_scan_refill_stays_within_its_stored_and_decoded_caps() {
    use crate::limits::{MAX_SCAN_DECODED_BYTES, MAX_SCAN_REFILL_BYTES};

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let (first, last) = (10, index.len() - 10);
    let lower = format!("{}\0", index[first - 1].last_row_key);
    let upper = index[last].last_row_key.clone();
    let blocks_between = |start: u64, end: u64| -> Vec<&SegmentIndexEntry> {
        index
            .iter()
            .filter(|entry| entry.block.offset >= start && entry.block.offset < end)
            .collect()
    };
    let range_stored_bytes: u64 = index[first..=last]
        .iter()
        .map(|entry| u64::from(entry.block.stored_bytes))
        .sum();
    assert!(
        range_stored_bytes > 2 * MAX_SCAN_REFILL_BYTES,
        "the range needs several refills: {range_stored_bytes}"
    );
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let view = scan::VerifiedMetadataSegments::from_runs(
        &store,
        &cache,
        one_segment_runs(descriptor.clone()),
    );
    store.reset();
    let page: Vec<_> = view
        .scan_range(
            FAMILY,
            &lower,
            Some(&upper),
            usize::MAX,
            None,
            scan::BlocksPerRefill::KeyRange,
        )
        .await
        .expect("scan the key range")
        .into_iter()
        .map(|(_, row)| row)
        .collect();
    let wanted: Vec<_> = expected
        .iter()
        .filter(|row| {
            let key = row.row_key_for_family(FAMILY);
            key >= lower && key < upper
        })
        .cloned()
        .collect();
    assert_eq!(page, wanted);

    let mut gets = data_gets(&store, &descriptor);
    gets.sort_unstable();
    let (range_start, range_end) = stored_range(&index, first..last + 1);
    assert_eq!(gets.first().map(|get| get.0), Some(range_start));
    assert_eq!(gets.last().map(|get| get.1), Some(range_end));
    assert!(
        gets.windows(2).all(|pair| pair[0].1 == pair[1].0),
        "the GETs cover blocks {first}..={last} once: {gets:?}"
    );
    for (number, (start, end)) in gets.iter().enumerate() {
        let blocks = blocks_between(*start, *end);
        let stored: u64 = blocks
            .iter()
            .map(|entry| u64::from(entry.block.stored_bytes))
            .sum();
        let decoded: usize = blocks
            .iter()
            .map(|entry| entry.block.decoded_bytes as usize)
            .sum();
        assert!(
            stored <= MAX_SCAN_REFILL_BYTES,
            "refill {number}: {stored} stored"
        );
        assert!(
            decoded <= MAX_SCAN_DECODED_BYTES,
            "refill {number}: {decoded} decoded"
        );
        // A refill stops only at a cap: the next refill's first block
        // wouldn't have fit this one.
        if let Some((next_start, next_end)) = gets.get(number + 1) {
            let next = blocks_between(*next_start, *next_end)[0];
            assert!(
                stored + u64::from(next.block.stored_bytes) > MAX_SCAN_REFILL_BYTES
                    || decoded + next.block.decoded_bytes as usize > MAX_SCAN_DECODED_BYTES,
                "refill {number} stopped short of both caps: {stored} stored, {decoded} decoded"
            );
        }
    }
}

/// Checks that a cold page of a directory listing whose entries span several
/// blocks of one segment fetches those blocks in one GET, and that the same
/// page through a fresh view sends no GET.
#[tokio::test]
async fn a_cold_listing_page_fetches_its_blocks_in_one_get() {
    use loonfs_types::format::manifest::lookup_keys;

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let prefix = lookup_keys::direntry_parent_prefix(loonfs_types::ROOT_INODE_ID);
    let page_rows = 1_000;
    let page_blocks = index_blocks_for_key_range(
        &index,
        "",
        Some(&expected[page_rows].row_key_for_family(FAMILY)),
    );
    assert!(page_blocks.len() > 4, "the page spans {page_blocks:?}");

    for through_fresh_view in [false, true] {
        let view = scan::VerifiedMetadataSegments::from_runs(
            &store,
            &cache,
            one_segment_runs(descriptor.clone()),
        );
        store.reset();
        // A listing page's scan, without the parent's filter probe, which the
        // fixture's filter doesn't hold.
        let page = view
            .scan_range(
                FAMILY,
                &prefix,
                string_prefix_upper_bound(&prefix).as_deref(),
                page_rows,
                None,
                scan::BlocksPerRefill::ReadAhead,
            )
            .await
            .expect("list the directory");
        assert_eq!(page.len(), page_rows);
        if through_fresh_view {
            assert_eq!(
                store.take_gets(),
                Vec::new(),
                "the page's blocks are cached"
            );
            continue;
        }
        let gets = data_gets(&store, &descriptor);
        assert_eq!(gets.len(), 1, "one GET for the page's blocks: {gets:?}");
        let (start, end) = gets[0];
        assert_eq!(start, index[0].block.offset);
        assert!(end >= stored_range(&index, page_blocks.clone()).1);
        assert!(end - start <= crate::limits::MAX_SCAN_REFILL_BYTES);
    }
}

/// Checks that a segment that a read fetches whole is checked against the
/// checksum that its descriptor records, by a lookup's index load and by a
/// compaction's, and that a wrong recorded checksum is corruption.
#[tokio::test]
async fn a_segment_read_whole_is_checked_against_its_descriptors_checksum() {
    let temp = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp.path()).expect("store");
    let (descriptor, _) = segment_with_block_target(&store, &rows(0, 2, 1), 64 * 1024).await;
    assert!(
        index_block_load::segment_object_bytes(&descriptor) <= 256 * 1024,
        "the fixture segment is small enough to fetch whole"
    );
    index_block_load::load_segment_index_for_compaction(&store, &descriptor)
        .await
        .expect("a segment that matches its checksum loads");
    let mut wrong = descriptor;
    wrong.checksum = loonfs_types::Checksum::crc64nvme(b"another segment");
    let object_key = metadata_segment_object_key(&wrong);
    assert_matches!(
        index_block_load::load_segment_index(&store, None, &SessionBlockMemo::default(), &wrong)
            .await,
        Err(ManifestLoadError::SegmentChecksumMismatch { object_key: key, .. })
            if key == object_key
    );
    let error = index_block_load::load_segment_index_for_compaction(&store, &wrong)
        .await
        .expect_err("a compaction's whole read checks the checksum too");
    assert_matches!(
        &error,
        ManifestLoadError::SegmentChecksumMismatch { object_key: key, .. } if *key == object_key
    );
    assert_eq!(error.code(), loonfs_types::ErrorCode::NamespaceCorrupt);
}

/// The key of a lookup of `row`'s exact key, with the fixture's filter probe.
fn exact_key(row: &MetadataRow) -> LookupKey {
    let key = row.row_key_for_family(FAMILY);
    LookupKey {
        upper_bound: string_prefix_upper_bound(&key),
        filter_probe: row.filter_key_for_family(FAMILY),
        lower_bound: key,
    }
}

/// The key of a lookup of the first row of block `block` of `index`.
fn block_key(rows: &[MetadataRow], index: &[SegmentIndexEntry], block: usize) -> LookupKey {
    exact_key(if block == 0 {
        &rows[0]
    } else {
        first_row_of_block(rows, index, block)
    })
}

/// The ranges of the GETs among `gets` that read data blocks of
/// `descriptor`.
fn data_ranges(
    gets: &[loonfs_test_support::stores::RecordedGet],
    descriptor: &MetadataSegmentRef,
) -> Vec<(u64, u64)> {
    let object_key = metadata_segment_object_key(descriptor);
    gets.iter()
        .filter(|(key, _)| *key == object_key)
        .filter_map(|(_, range)| *range)
        .filter(|(start, _)| *start < descriptor.filter_block.offset)
        .collect()
}

/// Loads the blocks of `keys` through `view`.
async fn load_keys<S: ObjectStore + ?Sized>(
    view: &scan::VerifiedMetadataSegments<'_, S>,
    keys: &[LookupKey],
    runs: RunsRead,
) {
    let mut load = KeyBlockLoad::default();
    load.add(
        view.choose_key_blocks(FAMILY, keys, runs)
            .await
            .expect("choose the blocks of the keys"),
        &mut HashSet::new(),
    );
    load.finish(view).await.expect("load the chosen blocks");
}

/// Returns the stored bytes from the end of block `first` to the start of
/// block `last`.
fn stored_gap(index: &[SegmentIndexEntry], first: usize, last: usize) -> u64 {
    index[last].block.offset - stored_range(index, first..first + 1).1
}

/// Checks that a load fetches the block of an exact key alone, and the
/// block of a prefix together with the next block when the prefix's rows
/// continue past the first block's last row, which is what a lookup of the
/// prefix reads.
#[tokio::test]
async fn a_key_load_fetches_an_exact_keys_block_and_the_next_block_of_a_prefix_that_continues() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let view = scan::VerifiedMetadataSegments::from_runs(
        &store,
        &cache,
        one_segment_runs(descriptor.clone()),
    );

    store.reset();
    let keys = [block_key(&expected, &index, 20)];
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, 20..21)]
    );

    // A prefix that the last row of a block and the first row of the next
    // block share, whose rows all start in the first of the two blocks.
    let (block, prefix) = (40..index.len() - 1)
        .find_map(|block| {
            let next = first_row_of_block(&expected, &index, block + 1).row_key_for_family(FAMILY);
            let prefix: String = index[block]
                .last_row_key
                .chars()
                .zip(next.chars())
                .take_while(|(left, right)| left == right)
                .map(|(left, _)| left)
                .collect();
            (index.partition_point(|entry| entry.last_row_key < prefix) == block)
                .then_some((block, prefix))
        })
        .expect("a prefix that continues into the next block");
    store.reset();
    let keys = [LookupKey::prefix(
        prefix,
        expected[0].filter_key_for_family(FAMILY),
    )];
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, block..block + 2)]
    );
}

/// Checks that keys whose rows are in one block, including the same key
/// twice, fetch that block once, and that a load fetches no block that the
/// block cache has.
#[tokio::test]
async fn a_key_load_fetches_each_block_once_and_skips_cached_blocks() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let view = scan::VerifiedMetadataSegments::from_runs(
        &store,
        &cache,
        one_segment_runs(descriptor.clone()),
    );
    let block = 20;
    let in_block: Vec<&MetadataRow> = expected
        .iter()
        .filter(|row| {
            let key = row.row_key_for_family(FAMILY);
            key > index[block - 1].last_row_key && key < index[block].last_row_key
        })
        .collect();
    assert!(
        in_block.len() >= 2,
        "the block has two rows before its last"
    );

    store.reset();
    let keys = [
        exact_key(in_block[0]),
        exact_key(in_block[0]),
        exact_key(in_block[1]),
    ];
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, block..block + 1)]
    );

    let far = (block + 1..index.len())
        .find(|&far| stored_gap(&index, block, far) > crate::limits::MAX_JOINED_READ_GAP_BYTES)
        .expect("a block past the gap limit");
    store.reset();
    let keys = [exact_key(in_block[0]), block_key(&expected, &index, far)];
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    assert_eq!(
        data_gets(&store, &descriptor),
        vec![stored_range(&index, far..far + 1)],
        "the cached block isn't fetched again"
    );
}

/// Checks that a load fetches two blocks within the gap limit of each other
/// in one GET without inserting the blocks between them into the block
/// cache, and two blocks further apart in two GETs.
#[tokio::test]
async fn a_key_load_joins_blocks_across_a_gap_up_to_the_gap_limit() {
    use crate::limits::MAX_JOINED_READ_GAP_BYTES;

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let first = 10;
    let within = (first + 2..index.len())
        .take_while(|&last| stored_gap(&index, first, last) <= MAX_JOINED_READ_GAP_BYTES)
        .last()
        .expect("a block within the gap limit, past the next block");
    let beyond = within + 1;
    let gaps = [(within, true), (beyond, false)];
    for (last, joined) in gaps {
        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let view = scan::VerifiedMetadataSegments::from_runs(
            &store,
            &cache,
            one_segment_runs(descriptor.clone()),
        );
        store.reset();
        let keys = [
            block_key(&expected, &index, first),
            block_key(&expected, &index, last),
        ];
        load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
        let expected_gets = if joined {
            vec![(
                index[first].block.offset,
                stored_range(&index, last..last + 1).1,
            )]
        } else {
            vec![
                stored_range(&index, first..first + 1),
                stored_range(&index, last..last + 1),
            ]
        };
        let mut gets = data_gets(&store, &descriptor);
        gets.sort_unstable();
        assert_eq!(gets, expected_gets, "blocks {first} and {last}");
        if !joined {
            continue;
        }
        for (block, cached) in [(first, true), (first + 1, false), (last, true)] {
            let row = first_row_of_block(&expected, &index, block);
            let (key, probe) = (
                row.row_key_for_family(FAMILY),
                row.filter_key_for_family(FAMILY),
            );
            assert_eq!(
                view.find_row(FAMILY, &key, &probe, scan::BlocksPerRefill::One)
                    .await
                    .expect("look up the key")
                    .as_ref(),
                Some(row)
            );
            let gets = data_gets(&store, &descriptor);
            assert_eq!(gets.is_empty(), cached, "block {block}: {gets:?}");
        }
    }
}

/// Checks that a load of a key in every block of a segment of more than
/// `MAX_SCAN_REFILL_BYTES` fetches each block once, in GETs of at most that
/// many stored bytes.
#[tokio::test]
async fn a_key_load_fetches_at_most_the_refill_limit_in_one_get() {
    use crate::limits::MAX_SCAN_REFILL_BYTES;

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let blocks = index.len();
    let (start, end) = stored_range(&index, 0..blocks);
    assert!(
        end - start > 2 * MAX_SCAN_REFILL_BYTES,
        "the blocks take {} stored bytes",
        end - start
    );
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let view = scan::VerifiedMetadataSegments::from_runs(
        &store,
        &cache,
        one_segment_runs(descriptor.clone()),
    );
    let keys: Vec<_> = (0..blocks)
        .map(|block| block_key(&expected, &index, block))
        .collect();
    store.reset();
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    let mut gets = data_gets(&store, &descriptor);
    gets.sort_unstable();
    assert!(gets.len() > 2, "{gets:?}");
    assert_eq!(gets.first().map(|get| get.0), Some(start));
    assert_eq!(gets.last().map(|get| get.1), Some(end));
    assert!(
        gets.windows(2).all(|pair| pair[0].1 == pair[1].0),
        "the GETs cover the blocks once: {gets:?}"
    );
    assert!(
        gets.iter()
            .all(|(start, end)| end - start <= MAX_SCAN_REFILL_BYTES),
        "{gets:?}"
    );
}

/// Checks that a load for lookups that read the newest admitted run fetches
/// no block of an older run whose filter admits the key too, and that a load
/// for lookups that read every admitted run fetches the key's block in both.
#[tokio::test]
async fn a_key_load_reads_the_runs_that_the_lookups_read() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (newer, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let (older, _) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let runs = || {
        let mut runs = one_segment_runs(newer.clone());
        runs.extend(one_segment_runs(older.clone()));
        runs
    };
    let block = 20;
    let keys = [block_key(&expected, &index, block)];
    for (read, older_gets) in [(RunsRead::NewestAdmitted, 0), (RunsRead::EveryAdmitted, 1)] {
        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let view = scan::VerifiedMetadataSegments::from_runs(&store, &cache, runs());
        store.reset();
        load_keys(&view, &keys, read).await;
        let gets = store.take_gets();
        assert_eq!(
            data_ranges(&gets, &newer),
            vec![stored_range(&index, block..block + 1)],
            "{read:?}"
        );
        assert_eq!(data_ranges(&gets, &older).len(), older_gets, "{read:?}");
    }
}

/// Checks that a load of a prefix whose rows continue from one segment of a
/// run into the next chooses blocks only in the segment where the rows
/// start, where a lookup starts reading: the block where the prefix starts
/// and the next one. The rows in the next segment are the lookup's to fetch.
#[tokio::test]
async fn a_key_load_chooses_blocks_only_in_the_segment_where_a_prefix_starts() {
    use loonfs_types::format::manifest::lookup_keys;

    let family = ApiMetadataRowFamily::DirentryBindingsByChild;
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    // One child's binding history, long enough to fill two segments.
    let child = InodeId(u128::from(7_u64));
    let mut history = rows(0, 8_192, 1);
    for row in &mut history {
        let MetadataRow::DirentryBinding(binding) = row else {
            panic!("the fixture has binding rows only");
        };
        binding.child_inode_id = child;
    }
    history.sort_by_key(|row| row.row_key_for_family(family));
    let (first_half, second_half) = history.split_at(history.len() / 2);
    let (first, first_index) = family_segment(&store, family, first_half, 12 * 1024).await;
    let (second, _) = family_segment(&store, family, second_half, 12 * 1024).await;
    let runs = vec![MetadataRunManifest {
        run_no: RunNo(1),
        run_seq: CommitSeq(1),
        tier: RunTier::Delta,
        segments: vec![MetadataFamilySegments {
            family,
            segments: vec![first.clone(), second.clone()],
        }],
    }];
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let view = scan::VerifiedMetadataSegments::from_runs(&store, &cache, runs);
    let key = LookupKey::prefix(
        lookup_keys::direntry_child_prefix(child),
        lookup_keys::direntry_child_probe(child),
    );
    store.reset();
    let mut load = KeyBlockLoad::default();
    load.add(
        view.choose_key_blocks(family, &[key], RunsRead::EveryAdmitted)
            .await
            .expect("choose the blocks of the key"),
        &mut HashSet::new(),
    );
    load.finish(&view).await.expect("load the chosen blocks");
    let gets = store.take_gets();
    assert_eq!(
        data_ranges(&gets, &first),
        vec![stored_range(&first_index, 0..2)]
    );
    assert_eq!(data_ranges(&gets, &second), Vec::new());
}

/// Checks that a load without a block cache fetches nothing, because
/// nothing could keep the blocks for the lookups.
#[tokio::test]
async fn a_key_load_without_a_block_cache_fetches_nothing() {
    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let expected = rows(0, 8_192, 1);
    let (descriptor, index) = segment_with_block_target(&store, &expected, 12 * 1024).await;
    let view = scan::VerifiedMetadataSegments::from_runs_without_cache(
        &store,
        one_segment_runs(descriptor),
    );
    let keys: Vec<_> = (0..index.len())
        .map(|block| block_key(&expected, &index, block))
        .collect();
    store.reset();
    load_keys(&view, &keys, RunsRead::EveryAdmitted).await;
    assert_eq!(store.take_gets(), Vec::new());
}

/// Returns one run with `descriptor` in its family and no segment in every
/// other family, as a load of inode rows reads all six of its families.
fn every_family_runs(descriptor: &MetadataSegmentRef) -> Vec<MetadataRunManifest> {
    vec![MetadataRunManifest {
        run_no: RunNo(1),
        run_seq: CommitSeq(1),
        tier: RunTier::Delta,
        segments: ApiMetadataRowFamily::ALL
            .into_iter()
            .map(|family| MetadataFamilySegments {
                family,
                segments: if family == descriptor.family {
                    vec![descriptor.clone()]
                } else {
                    Vec::new()
                },
            })
            .collect(),
    }]
}

/// The budget of the block cache of the inode rows load tests, whose eighth
/// is the loads' limit.
const INODE_ROWS_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Writes a segment of binding rows with 64 KiB data blocks, and returns the
/// segment, its index, and one inode for each block: the child of the
/// block's first row, so each inode's rows start a block of their own.
async fn inode_rows_segment(
    store: &RecordingStore<LocalFsStore>,
) -> (
    MetadataSegmentRef,
    Arc<Vec<SegmentIndexEntry>>,
    Vec<InodeId>,
) {
    let family = ApiMetadataRowFamily::DirentryBindingsByChild;
    let mut expected = rows(0, 20_000, 1);
    expected.sort_by_key(|row| row.row_key_for_family(family));
    let (mut descriptor, index) = family_segment(store, family, &expected, 64 * 1024).await;
    descriptor.family = family;
    let child = |row: &MetadataRow| {
        let MetadataRow::DirentryBinding(binding) = row else {
            panic!("the fixture has binding rows only");
        };
        binding.child_inode_id
    };
    let inode_ids = (0..index.len())
        .map(|block| {
            child(if block == 0 {
                &expected[0]
            } else {
                expected
                    .iter()
                    .find(|row| row.row_key_for_family(family) > index[block - 1].last_row_key)
                    .expect("the block has a first row")
            })
        })
        .collect();
    (descriptor, index, inode_ids)
}

/// Checks that a load of many inodes' rows through `views` stops after the
/// step of inodes that takes its chosen blocks to its limit, an eighth of
/// the block cache, returns the inodes of the steps that it examined, and
/// that a second load from the next inode covers the rest, so the two loads
/// fetch every block of the segment's view once. `second_view` says which
/// view, if any, loads with the segment's view.
async fn check_inode_rows_load_steps(second_view: SecondView) {
    use crate::limits::MAX_KEY_LOAD_DECODED_BYTES;
    use crate::metadata::{MetadataView, INODES_EXAMINED, INODES_PER_LOAD_STEP};

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let (descriptor, index, inode_ids) = inode_rows_segment(&store).await;
    let cache = MetadataSegmentCache::unshared(INODE_ROWS_CACHE_BYTES);
    let segments =
        scan::VerifiedMetadataSegments::from_runs(&store, &cache, every_family_runs(&descriptor));
    let limit = segments.key_load_limit();
    assert_eq!(
        limit,
        MAX_KEY_LOAD_DECODED_BYTES.min(INODE_ROWS_CACHE_BYTES / 8)
    );
    let mut decoded_bytes = 0;
    let mut covered = 0;
    for step in index.chunks(INODES_PER_LOAD_STEP) {
        decoded_bytes += step
            .iter()
            .map(|entry| entry.block.decoded_bytes as usize)
            .sum::<usize>();
        covered += step.len();
        if decoded_bytes >= limit {
            break;
        }
    }
    let all = covered + 2 * INODES_PER_LOAD_STEP;
    assert!(all <= inode_ids.len(), "{all} of {} blocks", index.len());

    let empty = scan::VerifiedMetadataSegments::from_runs(&store, &cache, Vec::new());
    let mut views = vec![MetadataView::over_manifest_segments(
        &segments,
        CommitSeq(1),
    )];
    match second_view {
        SecondView::None => {}
        SecondView::Empty => views.push(MetadataView::over_manifest_segments(&empty, CommitSeq(1))),
        SecondView::SameSegments => {
            views.push(MetadataView::over_manifest_segments(
                &segments,
                CommitSeq(1),
            ));
        }
    }
    INODES_EXAMINED.with(|examined| examined.set(0));
    for (start, blocks) in [(0, 0..covered), (covered, covered..all)] {
        store.reset();
        assert_eq!(
            MetadataView::load_inode_rows(&views, &inode_ids[start..all]).await,
            blocks.len()
        );
        let mut gets = data_gets(&store, &descriptor);
        gets.sort_unstable();
        let (first, end) = stored_range(&index, blocks.clone());
        assert_eq!(gets.first().map(|get| get.0), Some(first), "{blocks:?}");
        assert_eq!(gets.last().map(|get| get.1), Some(end), "{blocks:?}");
        assert!(
            gets.windows(2).all(|pair| pair[0].1 == pair[1].0),
            "the GETs cover blocks {blocks:?} once: {gets:?}"
        );
    }
    assert_eq!(
        INODES_EXAMINED.with(std::cell::Cell::get),
        views.len() * all,
        "each view examined each inode once"
    );
}

/// The view that loads with the segment's view in
/// [`check_inode_rows_load_steps`].
#[derive(Clone, Copy)]
enum SecondView {
    /// The segment's view loads alone.
    None,
    /// A view whose manifest has none of the rows.
    Empty,
    /// A view over the same segments, as a fork's views and the namespace
    /// that it was forked from read the same segments.
    SameSegments,
}

/// Checks that a load of many inodes' rows stops after the step that takes
/// its chosen blocks to its limit, and that the next load covers the rest.
#[tokio::test]
async fn an_inode_rows_load_stops_after_the_step_that_reaches_its_decoded_limit() {
    check_inode_rows_load_steps(SecondView::None).await;
}

/// Checks that a view that has none of the inodes' rows, as the target of a
/// merge has none of the inodes that the fork created, doesn't change where
/// a load stops: the load covers every inode that it examined, so two loads
/// that cover all the inodes examine each inode once in each view.
#[tokio::test]
async fn a_view_without_the_inodes_rows_doesnt_change_where_a_load_stops() {
    check_inode_rows_load_steps(SecondView::Empty).await;
}

/// Checks that when two views read the same segments, a block that both
/// choose counts once against the load's limit and is fetched once, so the
/// load stops where a load through one of the views stops and sends the
/// same GETs.
#[tokio::test]
async fn a_block_that_two_views_choose_counts_once_and_is_fetched_once() {
    check_inode_rows_load_steps(SecondView::SameSegments).await;
}

/// Checks that with a block cache that keeps nothing, a load of many inodes'
/// rows has a limit of zero, covers every inode, and sends no GET, so a
/// caller's lookups send what they would without the load.
#[tokio::test]
async fn an_inode_rows_load_with_a_cache_that_keeps_nothing_sends_no_get() {
    use crate::metadata::MetadataView;

    let temp = tempdir().expect("tempdir");
    let store = RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
    let (descriptor, _, inode_ids) = inode_rows_segment(&store).await;
    let cache = MetadataSegmentCache::unshared(0);
    let segments =
        scan::VerifiedMetadataSegments::from_runs(&store, &cache, every_family_runs(&descriptor));
    assert_eq!(segments.key_load_limit(), 0);
    let view = MetadataView::over_manifest_segments(&segments, CommitSeq(1));
    store.reset();
    assert_eq!(
        MetadataView::load_inode_rows(&[view], &inode_ids).await,
        inode_ids.len()
    );
    assert_eq!(store.take_gets(), Vec::new());
}

/// Checks the GETs of a cold scan of a whole segment small enough to fetch
/// whole: one GET of the whole object when the segment's data blocks decode
/// to at most half the default segment target, because that GET inserts
/// every data block into the block cache. A segment whose data blocks decode
/// to more costs the whole GET, for its index, and then a ranged GET for each
/// refill, of the blocks that fit the refill's stored and decoded caps.
#[tokio::test]
async fn a_scan_of_a_small_segment_over_the_decoded_limit_fetches_its_blocks_in_refills() {
    use crate::limits::{MAX_SCAN_DECODED_BYTES, MAX_SCAN_REFILL_BYTES};
    use crate::segment::index_block_load::{
        segment_object_bytes, MAX_WHOLE_SEGMENT_DECODED_BYTES, MAX_WHOLE_SEGMENT_LOAD_BYTES,
    };
    use loonfs_types::format::manifest::lookup_keys;

    for (count, published) in [(1_024, true), (4_096, false)] {
        let temp = tempdir().expect("tempdir");
        let store =
            RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
        let expected = crate::test_support::compressible_binding_rows(count);
        let (descriptor, index) = segment_with_block_target(&store, &expected, 64 * 1024).await;
        let decoded_bytes: u64 = index
            .iter()
            .map(|entry| u64::from(entry.block.decoded_bytes))
            .sum();
        assert!(segment_object_bytes(&descriptor) <= MAX_WHOLE_SEGMENT_LOAD_BYTES);
        assert_eq!(
            decoded_bytes <= MAX_WHOLE_SEGMENT_DECODED_BYTES,
            published,
            "{count} rows decode to {decoded_bytes} bytes"
        );
        // The ranges of the refills of a scan with one segment open, each of
        // at least one block and of the blocks after it within both caps.
        let mut refills = Vec::new();
        let mut start = 0;
        while !published && start < index.len() {
            let (mut stored, mut decoded) = (0, 0);
            let end = start
                + index[start..]
                    .iter()
                    .take_while(|entry| {
                        stored += u64::from(entry.block.stored_bytes);
                        decoded += entry.block.decoded_bytes as usize;
                        stored <= MAX_SCAN_REFILL_BYTES && decoded <= MAX_SCAN_DECODED_BYTES
                    })
                    .count()
                    .max(1);
            refills.push(Some(stored_range(&index, start..end)));
            start = end;
        }

        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let prefix = lookup_keys::direntry_parent_prefix(loonfs_types::InodeId(1));
        let upper = string_prefix_upper_bound(&prefix);
        store.reset();
        let page = scan::VerifiedMetadataSegments::from_runs(
            &store,
            &cache,
            one_segment_runs(descriptor.clone()),
        )
        .scan_range(
            FAMILY,
            &prefix,
            upper.as_deref(),
            usize::MAX,
            None,
            scan::BlocksPerRefill::KeyRange,
        )
        .await
        .expect("scan the segment");
        assert_eq!(page.len(), count);
        let gets: Vec<_> = store
            .take_gets()
            .into_iter()
            .map(|(_, range)| range)
            .collect();
        let mut wanted = vec![Some((0, segment_object_bytes(&descriptor)))];
        wanted.extend(refills);
        assert_eq!(gets, wanted, "{count} rows");
    }
}
