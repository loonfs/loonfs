//! Fetching, decoding, and cache publication for SST data blocks.
//!
//! A load resolves each block that it asks for against the per-view memo and
//! the block cache, and fetches the blocks that neither one has in contiguous
//! ranged GETs. It decodes every block that it fetches and inserts each one
//! into the memo and the block cache.

use super::block_memo::SessionBlockMemo;
use super::cache::SegmentBlockKind;
use super::cache::{DecodedMetadataSegmentBlock, MetadataSegmentCache, MetadataSegmentCacheKey};
use super::index_block_load::{
    load_section_bytes, section_bytes, segment_block_cache_key, segment_codec_error,
};
use super::segment_block_cache::LoadedSegmentBlock;
use crate::heap_bytes::data_block_heap_bytes;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::limits::{MAX_JOINED_READ_GAP_BYTES, MAX_SCAN_REFILL_BYTES};
use crate::manifest::error::ManifestLoadError;
use bytes::Bytes;
use futures::{stream, StreamExt, TryFutureExt, TryStreamExt};
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::MetadataSegmentRef;
use loonfs_types::format::segment_blocks::{
    decode_data_block, DecodedDataBlock, SegmentIndexEntry,
};
use std::sync::Arc;

/// Longest single ranged GET issued while bulk-reading a block span; longer
/// spans split into consecutive requests.
pub(super) const MAX_BULK_LOAD_BYTES: u64 = 4 * 1024 * 1024;

// The SSD tier's write queue fits the blocks of at least one bulk GET.
const _: () = assert!(MAX_BULK_LOAD_BYTES <= crate::limits::SSD_WRITE_QUEUE_BYTES as u64);

pub(crate) fn decoded_data_cache_block(block: DecodedDataBlock) -> DecodedMetadataSegmentBlock {
    DecodedMetadataSegmentBlock::Data {
        decoded_bytes: data_block_heap_bytes(&block),
        block: Arc::new(block),
    }
}

/// Loads the data blocks of `entries`, which are consecutive blocks of one
/// segment, in order.
///
/// The load resolves each block against the memo and the block cache, groups
/// the blocks that neither one has into spans of at most
/// `MAX_BULK_LOAD_BYTES`, and fetches each span in one ranged GET. It decodes
/// every block of a span and inserts each one into the memo and the block
/// cache. Concurrent loads of a span share one GET through the block cache's
/// single flight on the span's first block.
pub(crate) async fn load_segment_data_block_span<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    entries: &[SegmentIndexEntry],
) -> Result<Vec<Arc<DecodedDataBlock>>, ManifestLoadError> {
    let mut blocks = vec![None; entries.len()];
    load_cached_data_blocks(segment_cache, memo, descriptor, entries, &mut blocks).await;
    fetch_missing_data_blocks(store, segment_cache, memo, descriptor, entries, blocks).await
}

/// Loads a prefix of `entries` for one refill of a scan, in order, without
/// the memo. The first `range_blocks` entries are the blocks of the scan's
/// key range, and the entries after them are blocks to read ahead.
///
/// Every block that the refill returns counts toward `max_decoded_bytes`,
/// whether the block cache had it or the refill fetched it, and the bytes
/// that the refill fetches count toward `max_stored_bytes`. The first block
/// is always taken, whatever its size. A refill whose first block is in the
/// block cache returns cached blocks of its key range only, and ends at the
/// first block that the cache doesn't have, so every fetch starts a refill of
/// its own with the full caps, and a page whose blocks are cached sends no
/// GET. A refill whose first block isn't cached fetches it, and takes the
/// blocks after it, cached or not and past the key range too, up to the caps.
/// The refill looks each block up in the cache in order and stops at a cap,
/// so it reads no block past the cap from the cache's SSD tier.
pub(crate) async fn load_segment_data_block_refill<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    descriptor: &MetadataSegmentRef,
    entries: &[SegmentIndexEntry],
    range_blocks: usize,
    max_stored_bytes: u64,
    max_decoded_bytes: usize,
) -> Result<Vec<Arc<DecodedDataBlock>>, ManifestLoadError> {
    let mut blocks = Vec::with_capacity(entries.len());
    let (mut stored_bytes, mut decoded_bytes, mut fetches) = (0, 0, false);
    let mut probe_key = segment_block_cache_key(descriptor, SegmentBlockKind::Data, 0);
    for (position, entry) in entries.iter().enumerate() {
        let (block_stored, block_decoded) = (
            u64::from(entry.block.stored_bytes),
            entry.block.decoded_bytes as usize,
        );
        if position > 0 && decoded_bytes + block_decoded > max_decoded_bytes {
            break;
        }
        let cached = cached_data_block(segment_cache, &mut probe_key, entry).await;
        match (&cached, position) {
            (None, 0) => fetches = true,
            (None, _) if !fetches || stored_bytes + block_stored > max_stored_bytes => break,
            (Some(_), _) if !fetches && position >= range_blocks => break,
            _ => {}
        }
        if cached.is_none() {
            stored_bytes += block_stored;
        }
        decoded_bytes += block_decoded;
        blocks.push(cached);
    }
    let count = blocks.len();
    fetch_missing_data_blocks(
        store,
        segment_cache,
        None,
        descriptor,
        &entries[..count],
        blocks,
    )
    .await
}

/// Loads the data blocks that `segments` list into the block cache, without
/// the memo, and returns nothing: the lookups that follow find the blocks in
/// the cache.
///
/// Each item is a segment and the blocks to load from it, in offset order.
/// The load drops the blocks that the cache already has, and joins the rest
/// of each segment's blocks into ranged GETs (see [`joined_reads`]). The GETs
/// of every segment run together, with up to [`STORE_READS_IN_FLIGHT`] in
/// flight. Each GET goes through the block cache's single flight on its first
/// block, as a refill's GET does, and decodes and inserts its blocks as a
/// refill does. When a concurrent load holds that first block, the GET isn't
/// sent, and the lookups that read the GET's other blocks fetch the ones that
/// the concurrent load didn't insert. The bytes of the blocks between two
/// joined blocks are fetched and dropped, so they aren't decoded, checked, or
/// inserted.
pub(crate) async fn load_data_blocks_into_cache<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: &MetadataSegmentCache,
    segments: Vec<(&MetadataSegmentRef, Vec<SegmentIndexEntry>)>,
) -> Result<(), ManifestLoadError> {
    let mut reads = Vec::new();
    for (descriptor, entries) in segments {
        let mut probe_key = segment_block_cache_key(descriptor, SegmentBlockKind::Data, 0);
        let mut missing = Vec::with_capacity(entries.len());
        for entry in entries {
            if cached_data_block(Some(segment_cache), &mut probe_key, &entry)
                .await
                .is_none()
            {
                missing.push(entry);
            }
        }
        reads.extend(
            joined_reads(missing)
                .into_iter()
                .map(|blocks| (descriptor, blocks)),
        );
    }
    // The closure takes an index, not a read, because the compiler can't
    // prove that a caller's boxed future is `Send` when the closure's
    // argument has a lifetime.
    stream::iter(0..reads.len())
        .map(|index| {
            let (descriptor, blocks) = &reads[index];
            load_span(store, Some(segment_cache), None, descriptor, blocks).map_ok(drop)
        })
        .buffer_unordered(STORE_READS_IN_FLIGHT)
        .try_collect()
        .await
}

/// Groups `entries`, blocks of one segment in offset order, into the blocks
/// of each ranged GET. A block joins the GET before it when the stored bytes
/// between them are at most [`MAX_JOINED_READ_GAP_BYTES`] and the GET then
/// spans at most [`MAX_SCAN_REFILL_BYTES`] stored. A block larger than that
/// limit is fetched alone.
fn joined_reads(entries: Vec<SegmentIndexEntry>) -> Vec<Vec<SegmentIndexEntry>> {
    let mut reads: Vec<Vec<SegmentIndexEntry>> = Vec::new();
    for entry in entries {
        let joins = reads.last().is_some_and(|read| {
            let (first, last) = (&read[0].block, &read[read.len() - 1].block);
            let last_end = last.offset + u64::from(last.stored_bytes);
            let end = entry.block.offset + u64::from(entry.block.stored_bytes);
            entry.block.offset - last_end <= MAX_JOINED_READ_GAP_BYTES
                && end - first.offset <= MAX_SCAN_REFILL_BYTES
        });
        match reads.last_mut() {
            Some(read) if joins => read.push(entry),
            _ => reads.push(vec![entry]),
        }
    }
    reads
}

/// Returns the data block of `entry` when the block cache has it.
/// `probe_key` is the segment's data block key, reused across lookups.
async fn cached_data_block(
    segment_cache: Option<&MetadataSegmentCache>,
    probe_key: &mut MetadataSegmentCacheKey,
    entry: &SegmentIndexEntry,
) -> Option<Arc<DecodedDataBlock>> {
    probe_key.block_offset = entry.block.offset;
    match segment_cache?
        .blocks()
        .get_block(probe_key, &entry.block)
        .await
    {
        Some(DecodedMetadataSegmentBlock::Data { block, .. }) => Some(block),
        _ => None,
    }
}

/// Fetches every block of `entries` whose slot in `blocks` is empty, and
/// returns all of the blocks in order.
async fn fetch_missing_data_blocks<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    entries: &[SegmentIndexEntry],
    mut blocks: Vec<Option<Arc<DecodedDataBlock>>>,
) -> Result<Vec<Arc<DecodedDataBlock>>, ManifestLoadError> {
    // A load that loses the single flight on a span's first block finds the
    // span's other blocks in the block cache on the next pass, and fetches a
    // block that the cache evicted since the winner inserted it. Each pass
    // resolves at least the first block of every span.
    loop {
        let spans = missing_block_spans(entries, &blocks);
        if spans.is_empty() {
            break;
        }
        let span_loads: Vec<_> = spans
            .iter()
            .map(|&(start, end)| async move {
                let loaded =
                    load_span(store, segment_cache, memo, descriptor, &entries[start..end]).await?;
                Ok::<_, ManifestLoadError>((start, loaded))
            })
            .collect();
        let loaded: Vec<_> = stream::iter(span_loads)
            .buffer_unordered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await?;
        for (start, loaded) in loaded {
            for (slot, block) in blocks[start..].iter_mut().zip(loaded) {
                *slot = Some(block);
            }
        }
        load_cached_data_blocks(segment_cache, memo, descriptor, entries, &mut blocks).await;
    }
    Ok(blocks
        .into_iter()
        .map(|block| block.expect("every selected block should be resolved above"))
        .collect())
}

/// Decodes the data blocks of `entries` out of `object`, which is the whole
/// segment object, in order. Nothing is fetched, and nothing goes into a memo
/// or a block cache.
pub(crate) fn decode_data_blocks_from_object(
    descriptor: &MetadataSegmentRef,
    object: &Bytes,
    entries: &[SegmentIndexEntry],
) -> Result<Vec<Arc<DecodedDataBlock>>, ManifestLoadError> {
    let object_key = metadata_segment_object_key(descriptor);
    entries
        .iter()
        .map(|entry| {
            let stored = section_bytes(object, 0, &entry.block).ok_or_else(|| {
                segment_codec_error(&object_key, "data block outside the segment object bounds")
            })?;
            decode_data_block(&stored, &entry.block)
                .map(Arc::new)
                .map_err(|err| segment_codec_error(&object_key, err))
        })
        .collect()
}

/// Loads the blocks of `span`, which are in offset order, through the block
/// cache's single flight on the span's first block. Returns every block of
/// the span when this load fetched it, and the first block alone when a
/// concurrent load fetched it.
async fn load_span<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    span: &[SegmentIndexEntry],
) -> Result<Vec<Arc<DecodedDataBlock>>, ManifestLoadError> {
    let mut decoded = None;
    let fetch = load_and_publish_span(store, segment_cache, memo, descriptor, span, &mut decoded);
    let Some(cache) = segment_cache else {
        fetch.await?;
        return Ok(decoded.expect("a span load without a cache should decode the span"));
    };
    let first_key =
        segment_block_cache_key(descriptor, SegmentBlockKind::Data, span[0].block.offset);
    let first = cache
        .blocks()
        .get_or_load_block(
            &first_key,
            &span[0].block,
            Box::pin(async {
                Ok::<_, ManifestLoadError>(
                    fetch
                        .await?
                        .expect("a cached span should return its first block"),
                )
            }),
        )
        .await?;
    match decoded {
        Some(decoded) => Ok(decoded),
        None => Ok(vec![
            first.into_data(&metadata_segment_object_key(descriptor))?
        ]),
    }
}

/// Fills each empty slot of `blocks` whose block of `entries` the view's memo
/// or the block cache has, and leaves `None` for every block that has to be
/// fetched.
async fn load_cached_data_blocks(
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    entries: &[SegmentIndexEntry],
    blocks: &mut [Option<Arc<DecodedDataBlock>>],
) {
    // One probe key reused across the span: a fresh key per block would
    // build the segment object key once per block on every warm scan.
    let mut probe_key = segment_block_cache_key(descriptor, SegmentBlockKind::Data, 0);
    for (slot, entry) in blocks.iter_mut().zip(entries) {
        if slot.is_some() {
            continue;
        }
        let handle = entry.block;
        probe_key.block_offset = handle.offset;
        if let Some(DecodedMetadataSegmentBlock::Data { block, .. }) =
            memo.and_then(|memo| memo.get(&probe_key))
        {
            *slot = Some(block);
            continue;
        }
        if let Some(cache) = segment_cache {
            if let Some(DecodedMetadataSegmentBlock::Data {
                block,
                decoded_bytes,
            }) = cache.blocks().get_block(&probe_key, &handle).await
            {
                if let Some(memo) = memo {
                    // Keep shared hits too, so this view's later scans do not
                    // repeat shared-cache recency work.
                    memo.record(
                        &probe_key,
                        &DecodedMetadataSegmentBlock::Data {
                            block: Arc::clone(&block),
                            decoded_bytes,
                        },
                    );
                }
                *slot = Some(block);
            }
        }
    }
}

/// Groups the blocks that no cache had into spans, each of which one ranged
/// GET fetches.
fn missing_block_spans(
    entries: &[SegmentIndexEntry],
    blocks: &[Option<Arc<DecodedDataBlock>>],
) -> Vec<(usize, usize)> {
    let mut spans: Vec<(usize, usize)> = Vec::new();
    let mut cursor = 0;
    while cursor < entries.len() {
        if blocks[cursor].is_some() {
            cursor += 1;
            continue;
        }
        let start = cursor;
        let mut span_bytes = 0u64;
        while cursor < entries.len()
            && blocks[cursor].is_none()
            && span_bytes + u64::from(entries[cursor].block.stored_bytes) <= MAX_BULK_LOAD_BYTES
        {
            span_bytes += u64::from(entries[cursor].block.stored_bytes);
            cursor += 1;
        }
        // A single block larger than the fetch cap still fetches alone.
        if cursor == start {
            cursor += 1;
        }
        spans.push((start, cursor));
    }
    spans
}

/// Fetches the bytes from the first block of `span` to the end of its last
/// block with a single ranged GET, decodes every block of the span, keeps the
/// decodes in `winner_decodes`, and inserts each block into the per-view memo
/// and the block cache. The blocks of `span` are in offset order, and the
/// bytes of any block between them that `span` doesn't list are dropped.
/// Returns the first block's cache entry, with its stored bytes, for the
/// single-flight cell.
async fn load_and_publish_span<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    span: &[SegmentIndexEntry],
    winner_decodes: &mut Option<Vec<Arc<DecodedDataBlock>>>,
) -> Result<Option<LoadedSegmentBlock>, ManifestLoadError> {
    let first = &span[0].block;
    let last = &span[span.len() - 1].block;
    let span_len = last.offset + u64::from(last.stored_bytes) - first.offset;
    let object_key = metadata_segment_object_key(descriptor);
    let bytes = Bytes::from(load_section_bytes(store, &object_key, first.offset, span_len).await?);
    let mut first_block = None;
    let mut retained = Vec::with_capacity(span.len());
    for entry in span {
        let handle = entry.block;
        let begin = loonfs_types::usize_from_u64(handle.offset - first.offset);
        let stored = bytes.slice(begin..begin + handle.stored_bytes as usize);
        let decoded = Arc::new(
            decode_data_block(&stored, &handle)
                .map_err(|err| segment_codec_error(&object_key, err))?,
        );
        if memo.is_some() || segment_cache.is_some() {
            let cache_key =
                segment_block_cache_key(descriptor, SegmentBlockKind::Data, handle.offset);
            let cache_block = DecodedMetadataSegmentBlock::Data {
                decoded_bytes: data_block_heap_bytes(&decoded),
                block: Arc::clone(&decoded),
            };
            if let Some(memo) = memo {
                memo.record(&cache_key, &cache_block);
            }
            if let Some(cache) = segment_cache {
                // The first block is what the single-flight cell publishes;
                // inserting it here too keeps the whole span uniformly cached.
                cache
                    .blocks()
                    .insert_block(cache_key, cache_block.clone(), &stored);
            }
            if first_block.is_none() {
                first_block = Some(LoadedSegmentBlock {
                    block: cache_block,
                    stored,
                });
            }
        }
        retained.push(decoded);
    }
    *winner_decodes = Some(retained);
    Ok(first_block)
}
