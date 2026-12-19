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
use crate::heap_bytes::{filter_block_heap_bytes, index_block_heap_bytes};
use crate::manifest::error::ManifestLoadError;
use bytes::Bytes;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::{ByteRange, ObjectStore};
use loonfs_types::format::hex::hex_decode_bytes;
use loonfs_types::format::manifest::MetadataSegmentRef;
use loonfs_types::format::segment_blocks::{
    decode_data_block, decode_filter_block, decode_index_block, BlockHandle, SegmentFilter,
    SegmentIndexEntry, DEFAULT_TARGET_SEGMENT_BYTES,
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

pub(super) fn segment_codec_error(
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
        SegmentBlockKind::Manifest => Err(segment_codec_error(
            object_key,
            "a manifest isn't a segment block",
        )),
    }
}

/// Largest segment object fetched whole on first touch, in stored bytes.
/// Below this, splitting the index and data reads into separate ranged GETs
/// costs more round-trips than the whole object costs bytes. A lookup's one
/// GET checks every section, publishes the index and filter to the memo and
/// shared cache, and publishes the data blocks too when they decode to at
/// most [`MAX_WHOLE_SEGMENT_DECODED_BYTES`]. A compaction decodes the input's
/// data blocks from the same bytes. Metadata rows compress several times over, so
/// a segment within this limit can have tens of data blocks (for example, 20
/// blocks of `direntry_bindings` rows in 92 KB stored).
pub(crate) const MAX_WHOLE_SEGMENT_LOAD_BYTES: u64 = 256 * 1024;

/// Largest sum of a segment's decoded data block bytes that a whole fetch
/// publishes, half the default segment target.
///
/// A segment that is more than half of a default-size segment isn't a small
/// segment, whatever it compresses to. The block cache charges decoded bytes,
/// so a read leaves the data blocks of such a segment to the per-block path,
/// which fetches the blocks that the read needs. A scan of the whole segment
/// then sends a ranged GET for each refill instead of none. For example, in
/// one compacted namespace of 100,000 files, the metadata segments within the
/// stored limit decoded to at most about 3.3 MB, and the full
/// `content_layouts` segments of compressible inline file bytes were about
/// 120 KB stored and 8.4 MB decoded.
pub(crate) const MAX_WHOLE_SEGMENT_DECODED_BYTES: u64 = DEFAULT_TARGET_SEGMENT_BYTES as u64 / 2;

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
        SegmentBlockKind::Data | SegmentBlockKind::ExtentFilter | SegmentBlockKind::Manifest => {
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
    let (index_block, filter_block) = publish_segment_sections(
        segment_cache,
        memo,
        descriptor,
        &bytes,
        fetch_offset,
        DataBlocks::WhenSmall,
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
/// decode.
///
/// A fold inserts every block of its segments. A compaction inserts each
/// segment's index and filter blocks, and its extent filter when it has one,
/// and it inserts the segment's data blocks only when a lookup's whole fetch
/// of the segment would publish them. The writer that just folded is the
/// process most likely to read the folded rows next. No read asked for the
/// rows that a compaction rewrites, so a compaction inserts only the blocks
/// that the first fetch of the segment would insert. Each inserted block is
/// charged to the cache's budget and evicted like any other block.
pub(super) fn insert_written_segment(
    segment_cache: &MetadataSegmentCache,
    descriptor: &MetadataSegmentRef,
    bytes: &Bytes,
    writer: SegmentWriter,
) -> Result<(), ManifestLoadError> {
    let data_blocks = match writer {
        SegmentWriter::Fold => DataBlocks::All,
        SegmentWriter::Compaction => DataBlocks::WhenSmall,
    };
    publish_segment_sections(Some(segment_cache), None, descriptor, bytes, 0, data_blocks)?;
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

/// The data blocks that [`publish_segment_sections`] checks and publishes
/// with a segment's index and filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DataBlocks {
    /// Every data block, which requires the bytes to be the whole object.
    All,
    /// The data blocks of a segment object of at most
    /// [`MAX_WHOLE_SEGMENT_LOAD_BYTES`] stored, which is fetched whole, so
    /// the bytes have its data blocks. Every one of them is checked, and they
    /// are published when their decoded bytes sum to at most
    /// [`MAX_WHOLE_SEGMENT_DECODED_BYTES`].
    WhenSmall,
}

impl DataBlocks {
    /// Whether the bytes of a segment object of `object_bytes` stored bytes
    /// include its data blocks, which are then each checked against their
    /// handles.
    fn checked(self, object_bytes: u64) -> bool {
        match self {
            Self::All => true,
            Self::WhenSmall => object_bytes <= MAX_WHOLE_SEGMENT_LOAD_BYTES,
        }
    }

    /// Whether the data blocks of a segment object of `object_bytes` stored
    /// bytes, whose index is `entries`, go into the memo and the block cache.
    fn published(self, object_bytes: u64, entries: &[SegmentIndexEntry]) -> bool {
        match self {
            Self::All => true,
            Self::WhenSmall => {
                self.checked(object_bytes)
                    && entries
                        .iter()
                        .map(|entry| u64::from(entry.block.decoded_bytes))
                        .sum::<u64>()
                        <= MAX_WHOLE_SEGMENT_DECODED_BYTES
            }
        }
    }
}

/// Decodes and publishes the index and filter sections in `bytes`, which
/// start at `fetch_offset` in the segment object, and the data sections too
/// as `data_blocks` says.
/// Returns the index and filter blocks with their stored bytes, or `None`
/// for a section outside `bytes`.
///
/// Every section in `bytes` that `data_blocks` checks decodes before any is
/// published, including the data blocks that aren't published, so a damaged
/// section fails the load and leaves the memo and the block cache as they
/// were.
fn publish_segment_sections(
    segment_cache: Option<&MetadataSegmentCache>,
    memo: Option<&SessionBlockMemo>,
    descriptor: &MetadataSegmentRef,
    bytes: &Bytes,
    fetch_offset: u64,
    data_blocks: DataBlocks,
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
    let filter_block = decode(SegmentBlockKind::Filter, &descriptor.filter_block)?;
    let mut data = Vec::new();
    if let Some(LoadedSegmentBlock {
        block: DecodedMetadataSegmentBlock::Index { entries, .. },
        ..
    }) = &index_block
    {
        let object_bytes = segment_object_bytes(descriptor);
        if data_blocks.checked(object_bytes) {
            let published = data_blocks.published(object_bytes, entries);
            for entry in entries.iter() {
                let Some(data_block) = decode(SegmentBlockKind::Data, &entry.block)? else {
                    return Err(segment_codec_error(
                        &object_key,
                        "data block outside the segment object bounds",
                    ));
                };
                // A block that isn't published is dropped once it decodes.
                if published {
                    data.push((entry.block.offset, data_block));
                }
            }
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
    memo.record(&cache_key, &block);
    block.into_index(&metadata_segment_object_key(descriptor))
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
    let index = decode_stored_block(&object_key, SegmentBlockKind::Index, &handle, &stored)?
        .into_index(&object_key)?;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::compressible_binding_rows;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_objectstore::PutMode;
    use loonfs_test_support::stores::RecordingStore;
    use loonfs_types::format::manifest::MetadataRowFamily;
    use loonfs_types::format::segment_blocks::SegmentBlocksBuilder;
    use loonfs_types::{MetadataSegmentId, NamespaceId};
    use std::assert_matches;
    use tempfile::tempdir;

    const FAMILY: MetadataRowFamily = MetadataRowFamily::DirentryBindings;

    /// Writes a segment of `count` compressible binding rows to `store`, and
    /// returns the segment's descriptor and index.
    async fn binding_segment<S: ObjectStore + ?Sized>(
        store: &S,
        count: usize,
    ) -> (MetadataSegmentRef, Vec<SegmentIndexEntry>) {
        let mut builder = SegmentBlocksBuilder::default();
        for row in compressible_binding_rows(count) {
            builder
                .push(
                    &row.row_key_for_family(FAMILY),
                    &row.filter_key_for_family(FAMILY),
                    &row,
                )
                .expect("binding rows in key order");
        }
        let descriptor = crate::test_support::namespace_store(
            store,
            &NamespaceId::parse("whole-reads").expect("namespace id"),
        )
        .write_manifest_segment(FAMILY, builder.build().expect("segment"))
        .await
        .expect("write the segment");
        let (index, _) = load_segment_index_for_compaction(store, &descriptor)
            .await
            .expect("load the index");
        (descriptor, index.to_vec())
    }

    fn decoded_bytes(index: &[SegmentIndexEntry]) -> u64 {
        index
            .iter()
            .map(|entry| u64::from(entry.block.decoded_bytes))
            .sum()
    }

    /// Checks that the decoded limit includes a segment whose data blocks
    /// decode to exactly the limit, and that a segment over the stored limit
    /// has no data block checked or published.
    #[test]
    fn whole_reads_publish_data_blocks_up_to_and_including_the_decoded_limit() {
        let entry = |decoded_bytes: u64| SegmentIndexEntry {
            last_row_key: String::new(),
            block: BlockHandle {
                offset: 0,
                stored_bytes: 0,
                decoded_bytes: u32::try_from(decoded_bytes).expect("a block size"),
                crc32c: 0,
            },
        };
        let half = MAX_WHOLE_SEGMENT_DECODED_BYTES / 2;
        let at_limit = [entry(half), entry(half)];
        let over_limit = [entry(half), entry(half + 1)];
        let small = DataBlocks::WhenSmall;
        assert!(small.published(MAX_WHOLE_SEGMENT_LOAD_BYTES, &at_limit));
        assert!(!small.published(MAX_WHOLE_SEGMENT_LOAD_BYTES, &over_limit));
        assert!(small.checked(MAX_WHOLE_SEGMENT_LOAD_BYTES));
        assert!(!small.checked(MAX_WHOLE_SEGMENT_LOAD_BYTES + 1));
        assert!(!small.published(MAX_WHOLE_SEGMENT_LOAD_BYTES + 1, &at_limit));
        assert!(DataBlocks::All.published(MAX_WHOLE_SEGMENT_LOAD_BYTES + 1, &over_limit));
    }

    /// Checks that an index load and a filter load of a segment small enough
    /// to fetch whole send one GET and record the index and filter in the
    /// memo and the block cache, and every data block in both when the data
    /// blocks decode to at most the decoded limit, and none in either when
    /// they decode to more.
    #[tokio::test]
    async fn a_whole_load_publishes_every_data_block_or_none_by_the_decoded_limit() {
        for (count, published) in [(1_024, true), (4_096, false)] {
            let temp = tempdir().expect("tempdir");
            let store =
                RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
            let (descriptor, index) = binding_segment(&store, count).await;
            assert!(segment_object_bytes(&descriptor) <= MAX_WHOLE_SEGMENT_LOAD_BYTES);
            assert_eq!(
                decoded_bytes(&index) <= MAX_WHOLE_SEGMENT_DECODED_BYTES,
                published,
                "{count} rows decode to {} bytes",
                decoded_bytes(&index)
            );
            assert!(descriptor.filter_inline.is_none(), "{count} rows");
            for want in [SegmentBlockKind::Index, SegmentBlockKind::Filter] {
                let cache = MetadataSegmentCache::unshared(usize::MAX);
                let memo = SessionBlockMemo::default();
                store.reset();
                match want {
                    SegmentBlockKind::Index => {
                        load_segment_index(&store, Some(&cache), &memo, &descriptor)
                            .await
                            .map(drop)
                    }
                    _ => load_segment_filter(&store, Some(&cache), &memo, &descriptor)
                        .await
                        .map(drop),
                }
                .expect("load the section");
                assert_eq!(
                    store.take_gets(),
                    vec![(
                        metadata_segment_object_key(&descriptor),
                        Some((0, segment_object_bytes(&descriptor)))
                    )],
                    "{count} rows, {want:?}: one whole GET"
                );
                for (kind, handle) in [
                    (SegmentBlockKind::Index, descriptor.index_block),
                    (SegmentBlockKind::Filter, descriptor.filter_block),
                ] {
                    let key = segment_block_cache_key(&descriptor, kind, handle.offset);
                    assert!(memo.get(&key).is_some(), "{count} rows, {want:?}, {kind:?}");
                    assert!(
                        cache.get(&key).is_some(),
                        "{count} rows, {want:?}, {kind:?}"
                    );
                }
                for entry in &index {
                    let key = segment_block_cache_key(
                        &descriptor,
                        SegmentBlockKind::Data,
                        entry.block.offset,
                    );
                    assert_eq!(
                        memo.get(&key).is_some(),
                        published,
                        "{count} rows, {want:?}: the memo"
                    );
                    assert_eq!(
                        cache.get(&key).is_some(),
                        published,
                        "{count} rows, {want:?}: the cache"
                    );
                }
            }
        }
    }

    /// Checks that a whole load of a segment whose data blocks decode to more
    /// than the decoded limit still checks every data block: when one block's
    /// bytes don't match the CRC32C in its handle, though the object matches
    /// its descriptor's checksum, a lookup's load and a compaction's insert
    /// both fail and publish nothing.
    #[tokio::test]
    async fn a_whole_load_over_the_decoded_limit_still_checks_every_data_block() {
        let temp = tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let (written, index) = binding_segment(&store, 4_096).await;
        assert!(decoded_bytes(&index) > MAX_WHOLE_SEGMENT_DECODED_BYTES);
        let mut bytes = store
            .get(&metadata_segment_object_key(&written), None)
            .await
            .expect("get the segment")
            .expect("the segment")
            .to_vec();
        let damaged = index[index.len() / 2].block;
        bytes[loonfs_types::usize_from_u64(damaged.offset)] ^= 0xff;
        let bytes = Bytes::from(bytes);
        // The damaged copy is another segment object, whose descriptor
        // records the checksum of the damaged bytes.
        let mut descriptor = written.clone();
        descriptor.segment_id = MetadataSegmentId::generate();
        descriptor.checksum = Checksum::compute(written.checksum.algorithm(), &bytes);
        store
            .put(
                &metadata_segment_object_key(&descriptor),
                bytes.clone(),
                PutMode::CreateIfAbsent,
            )
            .await
            .expect("put the damaged segment");

        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let memo = SessionBlockMemo::default();
        assert_matches!(
            load_segment_index(&store, Some(&cache), &memo, &descriptor).await,
            Err(ManifestLoadError::SegmentCodec { .. })
        );
        for writer in [SegmentWriter::Compaction, SegmentWriter::Fold] {
            assert_matches!(
                insert_written_segment(&cache, &descriptor, &bytes, writer),
                Err(ManifestLoadError::SegmentCodec { .. }),
                "{writer:?}"
            );
        }
        let index_key = segment_block_cache_key(
            &descriptor,
            SegmentBlockKind::Index,
            descriptor.index_block.offset,
        );
        assert!(memo.get(&index_key).is_none());
        assert_eq!(cache.stats().inserts, 0);
    }
}
