//! Loading, decoding, and cache publication for segment index blocks,
//! filter blocks, and extent filters.
//!
//! Index and filter loads consult the per-view memo and the block cache
//! before they fetch from object storage.

use super::block_memo::SessionBlockMemo;
use super::cache::SegmentBlockKind;
use super::cache::{DecodedMetadataSegmentBlock, MetadataSegmentCache, MetadataSegmentCacheKey};
use super::data_block_load::decoded_data_cache_block;
use super::segment_block_cache::LoadedSegmentBlock;
use crate::heap_bytes::{
    filter_block_heap_bytes, index_block_heap_bytes, inline_extent_block_heap_bytes,
};
use crate::manifest::error::ManifestLoadError;
use bytes::Bytes;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::{ByteRange, ObjectStore};
use loonfs_types::format::hex::hex_decode_bytes;
use loonfs_types::format::manifest::{MetadataRowFamily, MetadataSegmentRef};
use loonfs_types::format::segment_blocks::{
    decode_data_block, decode_filter_block, decode_index_block, decode_inline_extent_block,
    locate_inline_extent_blocks, BlockHandle, DecodedDataBlock, SegmentFilter, SegmentIndexEntry,
};
use loonfs_types::Checksum;
use std::sync::Arc;

pub(crate) fn segment_block_cache_key(
    descriptor: &MetadataSegmentRef,
    block_kind: SegmentBlockKind,
    block_offset: u64,
) -> MetadataSegmentCacheKey {
    MetadataSegmentCacheKey {
        identity: metadata_segment_object_key(descriptor),
        block_kind,
        block_offset,
    }
}

/// Fetches exactly the byte range a handle names.
pub(super) async fn load_section_bytes<S: ObjectStore + ?Sized>(
    store: &S,
    object_key: &str,
    offset: u64,
    size_bytes: u64,
) -> Result<Vec<u8>, ManifestLoadError> {
    let end_exclusive = offset.checked_add(size_bytes).ok_or_else(|| {
        ManifestLoadError::SegmentDescriptorMismatch {
            object_key: object_key.to_owned(),
            message: "the named section runs past the address space".to_owned(),
        }
    })?;
    let Some(bytes) = store
        .get(
            object_key,
            Some(ByteRange {
                start_inclusive: offset,
                end_exclusive,
            }),
        )
        .await
        .map_err(|err| ManifestLoadError::ReadSegment {
            object_key: object_key.to_owned(),
            message: err.public_message().into_owned(),
            kind: err.kind(),
        })?
    else {
        return Err(ManifestLoadError::MissingSegment {
            object_key: object_key.to_owned(),
        });
    };
    if bytes.len() as u64 != size_bytes {
        return Err(ManifestLoadError::ReadSegment {
            object_key: object_key.to_owned(),
            message: format!(
                "ranged read returned {} bytes, expected {size_bytes}",
                bytes.len()
            ),
            kind: loonfs_objectstore::ObjectStoreErrorKind::Other,
        });
    }
    Ok(bytes.to_vec())
}

/// Checks the bytes of a whole segment object against the stored checksum
/// that its descriptor records.
fn verify_whole_segment(
    descriptor: &MetadataSegmentRef,
    object_key: &str,
    bytes: &[u8],
) -> Result<(), ManifestLoadError> {
    let expected = &descriptor.checksum;
    let actual = Checksum::compute(expected.algorithm(), bytes);
    if actual != *expected {
        return Err(ManifestLoadError::SegmentChecksumMismatch {
            object_key: object_key.to_owned(),
            expected: format!("{}:{}", expected.algorithm(), expected.value()),
            actual: format!("{}:{}", actual.algorithm(), actual.value()),
        });
    }
    Ok(())
}

pub(crate) fn segment_codec_error(
    object_key: &str,
    error: impl std::fmt::Display,
) -> ManifestLoadError {
    ManifestLoadError::SegmentCodec {
        object_key: object_key.to_owned(),
        message: error.to_string(),
    }
}

/// Checks a block's stored bytes against its handle and decodes them into
/// the block that the block cache keeps.
///
/// A block loaded from the store and a block read from local SSD are both
/// decoded here, so a block from disk passes the same check.
pub fn decode_stored_block(
    object_key: &str,
    kind: SegmentBlockKind,
    handle: &BlockHandle,
    stored: &[u8],
) -> Result<DecodedMetadataSegmentBlock, ManifestLoadError> {
    let codec_error = |error| segment_codec_error(object_key, error);
    match kind {
        SegmentBlockKind::Index => Ok(index_cache_block(
            decode_index_block(stored, handle).map_err(codec_error)?,
        )),
        SegmentBlockKind::Filter | SegmentBlockKind::ExtentFilter => Ok(filter_cache_block(
            decode_filter_block(stored, handle).map_err(codec_error)?,
        )),
        SegmentBlockKind::Data => Ok(decoded_data_cache_block(
            decode_data_block(stored, handle).map_err(codec_error)?,
        )),
        SegmentBlockKind::InlineExtent => {
            let bytes =
                Bytes::from(decode_inline_extent_block(stored, handle).map_err(codec_error)?);
            Ok(DecodedMetadataSegmentBlock::InlineExtent {
                decoded_bytes: inline_extent_block_heap_bytes(&bytes),
                bytes,
            })
        }
        SegmentBlockKind::Manifest => Err(segment_codec_error(
            object_key,
            "a manifest isn't a segment block",
        )),
    }
}

/// Largest segment object fetched whole on first touch, in stored bytes.
/// Below this, splitting the index and data reads into separate ranged GETs
/// costs more round-trips than the whole object costs bytes. A lookup's one
/// GET publishes every section to the memo and shared cache, and a
/// compaction decodes the input's data blocks from the same bytes. Sized to
/// catch delta-run segments (one or two data blocks) while leaving base
/// segments on the per-section path.
pub(crate) const MAX_WHOLE_SEGMENT_LOAD_BYTES: u64 = 256 * 1024;

/// A segment object's total stored length: the index block is the last
/// section, so it ends the object.
pub(crate) fn segment_object_bytes(descriptor: &MetadataSegmentRef) -> u64 {
    descriptor.index_block.offset + u64::from(descriptor.index_block.stored_bytes)
}

async fn load_and_publish_segment_sections<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    want: SegmentBlockKind,
) -> Result<LoadedSegmentBlock, ManifestLoadError> {
    let object_key = metadata_segment_object_key(descriptor);
    let object_bytes = segment_object_bytes(descriptor);
    let whole_object = object_bytes <= MAX_WHOLE_SEGMENT_LOAD_BYTES;
    let fetch_offset = match want {
        SegmentBlockKind::Data
        | SegmentBlockKind::ExtentFilter
        | SegmentBlockKind::InlineExtent
        | SegmentBlockKind::Manifest => {
            return Err(segment_codec_error(
                &object_key,
                "segment section fetch supports only filter and index blocks",
            ));
        }
        _ if whole_object => 0,
        SegmentBlockKind::Filter => descriptor.filter_block.offset,
        SegmentBlockKind::Index => descriptor.index_block.offset,
    };
    let bytes = Bytes::from(
        load_section_bytes(
            store,
            &object_key,
            fetch_offset,
            object_bytes - fetch_offset,
        )
        .await?,
    );
    if whole_object {
        verify_whole_segment(descriptor, &object_key, &bytes)?;
    }
    let sections = if whole_object {
        PublishedSections::Every
    } else {
        PublishedSections::IndexAndFilter
    };
    let (index_block, filter_block) = publish_segment_sections(
        segment_cache,
        memo,
        descriptor,
        &bytes,
        fetch_offset,
        sections,
    )?;
    let wanted = match want {
        SegmentBlockKind::Filter => filter_block,
        _ => index_block,
    };
    wanted.ok_or_else(|| {
        segment_codec_error(
            &object_key,
            "requested section outside the segment object bounds",
        )
    })
}

/// The kind of process that wrote a segment.
///
/// A fold and a compaction insert different blocks of the segments they write
/// into the segment cache, as [`insert_written_segment`] describes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SegmentWriter {
    /// A fold, which writes the rows of the writer's own WAL tail.
    Fold,
    /// A compaction, which rewrites rows that are already in segments.
    Compaction,
}

/// Inserts the blocks of a segment that this process wrote into
/// `segment_cache`, and returns an error if one of those blocks doesn't
/// decode or fails a reader's checks.
///
/// When it inserts inline extent blocks, it finds them from the index as a
/// reader does. A compaction output that's too large to fetch whole passes
/// the index check alone.
///
/// A fold inserts every block of its segments. A compaction inserts each
/// segment's index and filter blocks, and its extent filter when it has one,
/// and it inserts the segment's data blocks and inline extent blocks only
/// when the segment is small enough to fetch whole. The writer that just
/// folded is the process most likely to read the folded rows next, and its
/// next fold of an appended chain reads the chain's inline extent. No read
/// asked for the rows that a compaction rewrites, so a compaction inserts
/// only the blocks that the first fetch of the segment would insert. Each
/// inserted block is charged to the cache's budget and evicted like any
/// other block.
pub(super) fn insert_written_segment(
    segment_cache: &MetadataSegmentCache,
    descriptor: &MetadataSegmentRef,
    bytes: &Bytes,
    writer: SegmentWriter,
) -> Result<(), ManifestLoadError> {
    let every_block = match writer {
        SegmentWriter::Fold => true,
        SegmentWriter::Compaction => {
            segment_object_bytes(descriptor) <= MAX_WHOLE_SEGMENT_LOAD_BYTES
        }
    };
    let sections = if every_block {
        PublishedSections::Every
    } else {
        PublishedSections::IndexAndFilter
    };
    publish_segment_sections(Some(segment_cache), None, descriptor, bytes, 0, sections)?;
    if let Some(handle) = descriptor.extent_filter_block {
        let object_key = metadata_segment_object_key(descriptor);
        let start = usize::try_from(handle.offset)
            .ok()
            .filter(|start| start + handle.stored_bytes as usize <= bytes.len())
            .ok_or_else(|| {
                segment_codec_error(
                    &object_key,
                    "extent filter outside the segment object bounds",
                )
            })?;
        let stored = bytes.slice(start..start + handle.stored_bytes as usize);
        let block = decode_stored_block(
            &object_key,
            SegmentBlockKind::ExtentFilter,
            &handle,
            &stored,
        )?;
        publish_segment_block(
            Some(segment_cache),
            None,
            segment_block_cache_key(descriptor, SegmentBlockKind::ExtentFilter, handle.offset),
            &block,
            &stored,
        );
    }
    Ok(())
}

/// Which sections of a segment [`publish_segment_sections`] publishes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum PublishedSections {
    /// The index and filter blocks.
    IndexAndFilter,
    /// Every block of a segment whose whole object a read fetched or this
    /// process wrote. The handles of the inline extent blocks come from each
    /// data block's interval in the index.
    Every,
}

/// Decodes and publishes the index and filter sections in `bytes`, which
/// start at `fetch_offset` in the segment object, and the data sections and
/// inline extent blocks too when `sections` asks for every block, which
/// requires `bytes` to be the whole object. Returns the index and filter
/// blocks with their stored bytes, or `None` for a section outside `bytes`.
///
/// Every section decodes, and the index passes its check against the
/// descriptor, before any is published, so a damaged section fails the load
/// and leaves the memo and the block cache as they were. The memo never
/// records an inline extent block, so a session doesn't keep file bytes.
fn publish_segment_sections(
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    bytes: &Bytes,
    fetch_offset: u64,
    sections: PublishedSections,
) -> Result<(Option<LoadedSegmentBlock>, Option<LoadedSegmentBlock>), ManifestLoadError> {
    let object_key = metadata_segment_object_key(descriptor);
    let decode =
        |kind, handle: &BlockHandle| -> Result<Option<LoadedSegmentBlock>, ManifestLoadError> {
            let Some(stored) = section_bytes(bytes, fetch_offset, handle) else {
                return Ok(None);
            };
            let block = decode_stored_block(&object_key, kind, handle, &stored)?;
            Ok(Some(LoadedSegmentBlock { block, stored }))
        };

    let index_block = decode(SegmentBlockKind::Index, &descriptor.index_block)?;
    let index = index_block
        .as_ref()
        .map(|loaded| checked_segment_index(descriptor, loaded.block.clone()))
        .transpose()?;
    let filter_block = decode(SegmentBlockKind::Filter, &descriptor.filter_block)?;
    let mut data = Vec::new();
    let mut inline_extents = Vec::new();
    let mut located = Vec::new();
    if let (Some(entries), PublishedSections::Every) = (&index, sections) {
        for (position, entry) in entries.iter().enumerate() {
            let Some(data_block) = decode(SegmentBlockKind::Data, &entry.block)? else {
                return Err(segment_codec_error(
                    &object_key,
                    "data block outside the segment object bounds",
                ));
            };
            let block = data_block.block.clone().into_data(&object_key)?;
            located.extend(
                locate_segment_inline_extent_blocks(descriptor, entries, position, &block)?
                    .into_iter()
                    .flatten(),
            );
            data.push((entry.block.offset, data_block));
        }
    }
    // Without a cache, nothing keeps an inline extent block.
    if segment_cache.is_some() {
        for handle in &located {
            let Some(block) = decode(SegmentBlockKind::InlineExtent, handle)? else {
                return Err(segment_codec_error(
                    &object_key,
                    "inline extent block outside the segment object bounds",
                ));
            };
            inline_extents.push((handle.offset, block));
        }
    }
    let publish = |kind, offset, loaded: &LoadedSegmentBlock| {
        publish_segment_block(
            segment_cache,
            memo,
            segment_block_cache_key(descriptor, kind, offset),
            &loaded.block,
            &loaded.stored,
        );
    };
    if let Some(loaded) = &index_block {
        publish(
            SegmentBlockKind::Index,
            descriptor.index_block.offset,
            loaded,
        );
    }
    if let Some(loaded) = &filter_block {
        publish(
            SegmentBlockKind::Filter,
            descriptor.filter_block.offset,
            loaded,
        );
    }
    for (offset, loaded) in &data {
        publish(SegmentBlockKind::Data, *offset, loaded);
    }
    for (offset, loaded) in &inline_extents {
        publish_segment_block(
            segment_cache,
            None,
            segment_block_cache_key(descriptor, SegmentBlockKind::InlineExtent, *offset),
            &loaded.block,
            &loaded.stored,
        );
    }

    Ok((index_block, filter_block))
}

/// The stored bytes of the section that `handle` points at, out of `bytes`,
/// which start at `fetch_offset` in the segment object. Returns `None` when
/// the section isn't wholly inside `bytes`.
pub(super) fn section_bytes(
    bytes: &Bytes,
    fetch_offset: u64,
    handle: &BlockHandle,
) -> Option<Bytes> {
    let start = usize::try_from(handle.offset.checked_sub(fetch_offset)?).ok()?;
    let end = start.checked_add(handle.stored_bytes as usize)?;
    (end <= bytes.len()).then(|| bytes.slice(start..end))
}

fn filter_cache_block(filter: SegmentFilter) -> DecodedMetadataSegmentBlock {
    DecodedMetadataSegmentBlock::Filter {
        decoded_bytes: filter_block_heap_bytes(&filter),
        filter: Arc::new(filter),
    }
}

fn index_cache_block(entries: Vec<SegmentIndexEntry>) -> DecodedMetadataSegmentBlock {
    DecodedMetadataSegmentBlock::Index {
        decoded_bytes: index_block_heap_bytes(&entries),
        entries: Arc::new(entries),
    }
}

fn publish_segment_block(
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    cache_key: MetadataSegmentCacheKey,
    block: &DecodedMetadataSegmentBlock,
    stored: &[u8],
) {
    if let Some(memo) = memo {
        memo.record(&cache_key, block);
    }
    if let Some(cache) = segment_cache {
        cache
            .blocks()
            .insert_block(cache_key, block.clone(), stored);
    }
}

pub(crate) async fn load_segment_index<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: &SessionBlockMemo,
    descriptor: &MetadataSegmentRef,
) -> Result<Arc<Vec<SegmentIndexEntry>>, ManifestLoadError> {
    let handle = descriptor.index_block;
    let cache_key = segment_block_cache_key(descriptor, SegmentBlockKind::Index, handle.offset);
    if let Some(DecodedMetadataSegmentBlock::Index { entries, .. }) = memo.get(&cache_key) {
        return Ok(entries);
    }
    let fetch = load_and_publish_segment_sections(
        store,
        segment_cache,
        Some(memo),
        descriptor,
        SegmentBlockKind::Index,
    );
    let block = match segment_cache {
        Some(cache) => {
            cache
                .blocks()
                .get_or_load_block(&cache_key, &handle, Box::pin(fetch))
                .await?
        }
        None => fetch.await?.block,
    };
    let entries = checked_segment_index(descriptor, block.clone())?;
    memo.record(&cache_key, &block);
    Ok(entries)
}

/// Returns the entries of `block`, a decoded index block of `descriptor`,
/// after it checks them against the descriptor: the entries of a
/// `content_layouts` segment record where their rows' inline extent blocks
/// start, and the last of those offsets is at most the extent filter's
/// offset, and the entries of another family's segment record no such
/// offset.
///
/// Every index passes this check before the memo records it or a reader
/// uses it, whether a load decoded it or a cache returned it. An index that
/// a load fetches from the store also passes it before the load inserts the
/// index into the block cache. An index that the cache's SSD tier returns
/// enters the memory tier before this check, because the tier reads a block
/// by its key and handle alone, so a later hit runs the check again. The
/// index decoder has already checked that every entry or none records an
/// offset, and that the offsets start where the data blocks end and don't
/// decrease.
pub(crate) fn checked_segment_index(
    descriptor: &MetadataSegmentRef,
    block: DecodedMetadataSegmentBlock,
) -> Result<Arc<Vec<SegmentIndexEntry>>, ManifestLoadError> {
    let object_key = metadata_segment_object_key(descriptor);
    let entries = block.into_index(&object_key)?;
    let mismatch = |message: &str| ManifestLoadError::SegmentDescriptorMismatch {
        object_key: object_key.clone(),
        message: message.to_owned(),
    };
    let last_offset = entries.last().and_then(|entry| entry.inline_extents_offset);
    match (descriptor.family, last_offset) {
        (MetadataRowFamily::ContentLayouts, Some(last_offset)) => {
            let extent_filter = descriptor
                .extent_filter_block
                .ok_or_else(|| mismatch("a `content_layouts` segment has no extent filter"))?;
            if last_offset > extent_filter.offset {
                return Err(mismatch(
                    "the index's inline extent blocks start past the extent filter",
                ));
            }
        }
        (MetadataRowFamily::ContentLayouts, None) => {
            return Err(mismatch(
                "the index of a `content_layouts` segment doesn't record where its inline extent blocks start",
            ));
        }
        (_, Some(_)) => {
            return Err(mismatch(
                "the index of a segment that isn't a `content_layouts` segment records inline extent blocks",
            ));
        }
        (_, None) => {}
    }
    Ok(entries)
}

/// Checks the data block at `position` of `index`, a checked index of
/// `descriptor`, against its interval of inline extent blocks, and returns
/// the handle of each row's inline extent block, or nothing for a segment of
/// another family.
///
/// A scan's refill and the load of a whole segment both decode a layouts
/// data block with its index entry, and both call this function.
pub(crate) fn locate_segment_inline_extent_blocks(
    descriptor: &MetadataSegmentRef,
    index: &[SegmentIndexEntry],
    position: usize,
    block: &DecodedDataBlock,
) -> Result<Vec<Option<BlockHandle>>, ManifestLoadError> {
    if descriptor.family != MetadataRowFamily::ContentLayouts {
        return Ok(Vec::new());
    }
    let object_key = metadata_segment_object_key(descriptor);
    let missing = || ManifestLoadError::SegmentDescriptorMismatch {
        object_key: object_key.clone(),
        message:
            "a data block of a `content_layouts` segment has no interval of inline extent blocks"
                .to_owned(),
    };
    let start = index
        .get(position)
        .and_then(|entry| entry.inline_extents_offset)
        .ok_or_else(missing)?;
    let end = match index.get(position + 1) {
        Some(next) => next.inline_extents_offset.ok_or_else(missing)?,
        None => descriptor
            .extent_filter_block
            .map(|filter| filter.offset)
            .ok_or_else(missing)?,
    };
    locate_inline_extent_blocks(block, start, end)
        .map_err(|error| segment_codec_error(&object_key, error))
}

/// Loads the index of a compaction input segment, without the memo or the
/// block cache.
///
/// A segment object of at most [`MAX_WHOLE_SEGMENT_LOAD_BYTES`] is fetched
/// whole in one GET and returned with the index, so the compaction decodes
/// the segment's data blocks from the same bytes. A larger segment fetches
/// its index section alone and returns `None` for the object. Either way no
/// data block is decoded here, so the compaction accounts each block's
/// decoded bytes before the block's rows are decoded.
pub(crate) async fn load_segment_index_for_compaction<S: ObjectStore + ?Sized>(
    store: &S,
    descriptor: &MetadataSegmentRef,
) -> Result<(Arc<Vec<SegmentIndexEntry>>, Option<Bytes>), ManifestLoadError> {
    let handle = descriptor.index_block;
    let object_key = metadata_segment_object_key(descriptor);
    let object_bytes = segment_object_bytes(descriptor);
    let whole_object = object_bytes <= MAX_WHOLE_SEGMENT_LOAD_BYTES;
    let fetch_offset = if whole_object { 0 } else { handle.offset };
    let bytes = Bytes::from(
        load_section_bytes(
            store,
            &object_key,
            fetch_offset,
            object_bytes - fetch_offset,
        )
        .await?,
    );
    if whole_object {
        verify_whole_segment(descriptor, &object_key, &bytes)?;
    }
    let stored = section_bytes(&bytes, fetch_offset, &handle).ok_or_else(|| {
        segment_codec_error(&object_key, "index block outside the segment object bounds")
    })?;
    let index = checked_segment_index(
        descriptor,
        decode_stored_block(&object_key, SegmentBlockKind::Index, &handle, &stored)?,
    )?;
    Ok((index, whole_object.then_some(bytes)))
}

/// Loads a segment's bloom filter block: the cheap pre-index check a lookup
/// consults to skip the segment entirely. A copy inlined in the manifest
/// descriptor returns without any object fetch; otherwise one ranged GET
/// covers the filter together with the adjacent index block (and the whole
/// object when it is small), so an admitted lookup does not pay a second
/// round-trip for the index.
pub(crate) async fn load_segment_filter<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    memo: &SessionBlockMemo,
    descriptor: &MetadataSegmentRef,
) -> Result<Arc<SegmentFilter>, ManifestLoadError> {
    let handle = descriptor.filter_block;
    let cache_key = segment_block_cache_key(descriptor, SegmentBlockKind::Filter, handle.offset);
    if let Some(DecodedMetadataSegmentBlock::Filter { filter, .. }) = memo.get(&cache_key) {
        return Ok(filter);
    }
    if let Some(inline) = &descriptor.filter_inline {
        let object_key = metadata_segment_object_key(descriptor);
        let bytes = hex_decode_bytes(inline)
            .map_err(|err| segment_codec_error(&object_key, format!("inline filter: {err}")))?;
        // The handle names and verifies the durable filter block; decoding
        // the inline copy against it proves the two are byte-identical.
        let block = decode_stored_block(&object_key, SegmentBlockKind::Filter, &handle, &bytes)?;
        publish_segment_block(segment_cache, Some(memo), cache_key, &block, &bytes);
        return block.into_filter(&object_key);
    }
    let fetch = load_and_publish_segment_sections(
        store,
        segment_cache,
        Some(memo),
        descriptor,
        SegmentBlockKind::Filter,
    );
    let block = match segment_cache {
        Some(cache) => {
            cache
                .blocks()
                .get_or_load_block(&cache_key, &handle, Box::pin(fetch))
                .await?
        }
        None => fetch.await?.block,
    };
    memo.record(&cache_key, &block);
    block.into_filter(&metadata_segment_object_key(descriptor))
}

/// Loads the extent filter of a `content_layouts` segment through
/// `segment_cache`, with one ranged GET of exactly the filter's bytes when the
/// cache doesn't have it.
///
/// # Panics
///
/// Panics if `descriptor` has no extent filter, which manifest validation
/// prevents for a `content_layouts` segment.
pub(crate) async fn load_segment_extent_filter<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: &MetadataSegmentCache,
    descriptor: &MetadataSegmentRef,
) -> Result<Arc<SegmentFilter>, ManifestLoadError> {
    let handle = descriptor
        .extent_filter_block
        .expect("a validated content_layouts segment descriptor should name its extent filter");
    let cache_key =
        segment_block_cache_key(descriptor, SegmentBlockKind::ExtentFilter, handle.offset);
    let object_key = metadata_segment_object_key(descriptor);
    let fetch = async {
        let stored = Bytes::from(
            load_section_bytes(
                store,
                &object_key,
                handle.offset,
                u64::from(handle.stored_bytes),
            )
            .await?,
        );
        Ok(LoadedSegmentBlock {
            block: decode_stored_block(
                &object_key,
                SegmentBlockKind::ExtentFilter,
                &handle,
                &stored,
            )?,
            stored,
        })
    };
    segment_cache
        .blocks()
        .get_or_load_block(&cache_key, &handle, Box::pin(fetch))
        .await?
        .into_filter(&object_key)
}
