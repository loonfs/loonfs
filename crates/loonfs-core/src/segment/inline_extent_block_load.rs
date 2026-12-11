//! Loading the inline extent block of one layout row, through the block
//! cache.

use super::cache::{MetadataSegmentCache, SegmentBlockKind};
use super::index_block_load::{
    decode_stored_block, load_section_bytes, segment_block_cache_key, segment_codec_error,
};
use super::segment_block_cache::LoadedSegmentBlock;
use crate::manifest::error::ManifestLoadError;
use crate::phase::Phase;
use bytes::Bytes;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::MetadataSegmentRef;
use loonfs_types::format::segment_blocks::{BlockHandle, StoredInlineExtentBlock};
use tracing::Instrument;

/// Where the inline extent block of one layout row is: the segment that the
/// row came from, and the block's handle, whose offset the segment's index
/// gave and whose stored length, checksum, and decoded length the row gave.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct InlineExtentBlockLocation {
    /// The segment's descriptor, which identifies the namespace whose prefix
    /// the segment object is under.
    pub(crate) segment: MetadataSegmentRef,
    pub(crate) handle: BlockHandle,
}

/// Loads the inline extent block at `location` through `segment_cache`, and
/// returns the inline extent's bytes.
///
/// A block that the cache doesn't have is fetched with one ranged GET of
/// exactly its bytes, which runs in a `loonfs.phase` span of its own, and is
/// checked with the three checks of every section. A load doesn't go
/// through a session's memo, so no session keeps file bytes.
pub(crate) async fn load_inline_extent_block<S: ObjectStore + ?Sized>(
    store: &S,
    segment_cache: Option<&MetadataSegmentCache>,
    location: &InlineExtentBlockLocation,
) -> Result<Bytes, ManifestLoadError> {
    let InlineExtentBlockLocation { segment, handle } = location;
    let object_key = metadata_segment_object_key(segment);
    let fetch = async {
        let stored = Bytes::from(
            load_section_bytes(
                store,
                &object_key,
                handle.offset,
                u64::from(handle.stored_bytes),
            )
            .instrument(crate::phase_span!(
                Phase::LoadInlineExtentBlock,
                key_class = "metadata_segment"
            ))
            .await?,
        );
        Ok(LoadedSegmentBlock {
            block: decode_stored_block(
                &object_key,
                SegmentBlockKind::InlineExtent,
                handle,
                &stored,
            )?,
            stored,
        })
    };
    let block = match segment_cache {
        Some(cache) => {
            let cache_key =
                segment_block_cache_key(segment, SegmentBlockKind::InlineExtent, handle.offset);
            cache
                .blocks()
                .get_or_load_block(&cache_key, handle, Box::pin(fetch))
                .await?
        }
        None => fetch.await?.block,
    };
    block.into_inline_extent(&object_key)
}

/// Fetches the stored bytes of the inline extent blocks of `segment` from
/// `start` to `end` with one ranged GET, in a `loonfs.phase` span of its own,
/// for a compaction that copies the blocks.
pub(crate) async fn load_inline_extent_block_range<S: ObjectStore + ?Sized>(
    store: &S,
    segment: &MetadataSegmentRef,
    start: u64,
    end: u64,
) -> Result<Bytes, ManifestLoadError> {
    let object_key = metadata_segment_object_key(segment);
    Ok(Bytes::from(
        load_section_bytes(store, &object_key, start, end - start)
            .instrument(crate::phase_span!(
                Phase::LoadInlineExtentBlock,
                key_class = "metadata_segment"
            ))
            .await?,
    ))
}

/// Returns the inline extent block at `handle` in `range`, the stored bytes
/// of `segment` from offset `range_start`, after the block passes the three
/// checks of every section.
pub(crate) fn inline_extent_block_in_range(
    segment: &MetadataSegmentRef,
    range_start: u64,
    range: &Bytes,
    handle: &BlockHandle,
) -> Result<StoredInlineExtentBlock, ManifestLoadError> {
    let object_key = metadata_segment_object_key(segment);
    let stored = handle
        .offset
        .checked_sub(range_start)
        .and_then(|start| usize::try_from(start).ok())
        .and_then(|start| Some(start..start.checked_add(handle.stored_bytes as usize)?))
        .filter(|bytes| bytes.end <= range.len())
        .map(|bytes| range.slice(bytes))
        .ok_or_else(|| {
            segment_codec_error(
                &object_key,
                "inline extent block outside the segment object bounds",
            )
        })?;
    StoredInlineExtentBlock::verify(stored, handle)
        .map_err(|error| segment_codec_error(&object_key, error))
}

#[cfg(test)]
mod tests;
