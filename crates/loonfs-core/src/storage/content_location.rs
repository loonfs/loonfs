//! Resolves a reference through its layout and visible WAL pieces, and
//! reads the reference's bytes from objects, the layout row's inline extent,
//! and pieces.

use super::content::{
    content_object_key_for_ref, describe_checksum, DurableContentValidationError,
};
use crate::error::{CoreError, Result};
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::object_cache::ObjectCache;
use crate::segment::inline_extent_block_load::InlineExtentBlockLocation;
use crate::wal::ProjectedContent;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::{content_blob, content_blob_name, content_span, content_span_name};
use loonfs_objectstore::{ByteRange, ObjectStore};
use loonfs_types::format::manifest::ContentLayoutRecord;
use loonfs_types::{
    Checksum, ContentExtent, ContentId, ContentRef, ExtentObject, NamespaceId, PoolId,
};

/// The layout rows of a view, which a read or a write of a chain's next
/// extent reads.
#[async_trait::async_trait]
pub(crate) trait LayoutLookup: Sync {
    /// Returns the chain's greatest layout row in the view, with where its
    /// inline extent block is.
    async fn content_layout(&self, content_id: &ContentId) -> Result<Option<LocatedContentLayout>>;

    /// Returns the greatest layout row of `content_id` in the segments of
    /// the view's basis, leaving out the layouts of the WAL tail.
    async fn basis_content_layout(
        &self,
        content_id: &ContentId,
    ) -> Result<Option<ContentLayoutRecord>>;

    /// Loads the inline extent block at `location`, a location that
    /// [`Self::content_layout`] returned, and returns the inline extent's
    /// bytes.
    async fn load_inline_extent_block(&self, location: &InlineExtentBlockLocation)
        -> Result<Bytes>;
}

/// A chain's greatest layout row, with where its inline extent block is
/// when the row has an inline extent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LocatedContentLayout {
    pub(crate) record: ContentLayoutRecord,
    /// The location of the row's inline extent block, which only a row from
    /// a manifest segment has. A row from the WAL tail has no inline
    /// extent, because a commit's layout includes no file bytes.
    pub(crate) inline_extent: Option<InlineExtentBlockLocation>,
}

impl LocatedContentLayout {
    /// Returns a layout row of the WAL tail, which has no inline extent
    /// block.
    pub(crate) fn unlocated(record: ContentLayoutRecord) -> Self {
        Self {
            record,
            inline_extent: None,
        }
    }

    /// Returns the bytes of the row's inline extent, which `lookup` loads
    /// from the row's inline extent block, or no bytes when the row has no
    /// inline extent.
    ///
    /// # Panics
    ///
    /// Panics if the row has an inline extent and no location. The WAL
    /// decoder rejects a commit's layout with an inline extent, so a tail
    /// row has none, and a scan locates every segment row's block or fails.
    pub(crate) async fn read_inline_extent<L: LayoutLookup + ?Sized>(
        &self,
        lookup: &L,
    ) -> Result<Bytes> {
        if self.record.layout.inline_extent_bytes == 0 {
            return Ok(Bytes::new());
        }
        let location = self.inline_extent.as_ref().expect(
            "a layout row with an inline extent should come from a segment that located its block",
        );
        lookup.load_inline_extent_block(location).await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LocatedExtent {
    pub(crate) object_key: String,
    pub(crate) extent: ContentExtent,
}

/// Returns the key of the object that `extent` reads, under the prefix of
/// `pool_id`, the reading namespace's pool.
pub(crate) fn extent_object_key(pool_id: &PoolId, extent: &ContentExtent) -> String {
    chain_object_key(pool_id, &extent.content_id, &extent.object)
}

/// Returns the key of `object` under the key of the chain `content_id`, under
/// the prefix of `pool_id`.
pub(crate) fn chain_object_key(
    pool_id: &PoolId,
    content_id: &ContentId,
    object: &ExtentObject,
) -> String {
    match object {
        ExtentObject::Whole {} => content_blob(pool_id, content_id),
        ExtentObject::Span { object_id, .. } => content_span(pool_id, content_id, object_id),
    }
}

/// Returns the name of the object that `extent` reads: its key with the
/// pool's content prefix removed, the same under every pool.
pub(crate) fn extent_object_name(extent: &ContentExtent) -> String {
    match &extent.object {
        ExtentObject::Whole {} => content_blob_name(&extent.content_id),
        ExtentObject::Span { object_id, .. } => content_span_name(&extent.content_id, object_id),
    }
}

/// The part of a layout's inline extent that a location reads, from the
/// layout row that the location resolved.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LocatedInlineExtent {
    /// The offset where the inline extent starts, which is where the layout's
    /// extents end.
    start: u64,
    /// The bytes of the inline extent from `start` that the location reads,
    /// which share the layout row's buffer.
    bytes: Bytes,
}

/// Objects, inline extent bytes, and resident pieces needed to read a reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentLocation {
    object_key: String,
    pub(crate) extents: Vec<LocatedExtent>,
    /// The bytes that the location's cut, at the first piece's offset or at
    /// the reference's size, removes from the end of the last extent, which
    /// the layout row records for that extent.
    pub(crate) last_extent_cut_bytes: u64,
    /// The part of the layout's inline extent that the reference reads, after
    /// the extents, or `None` when the reference reads no inline extent.
    inline_extent: Option<LocatedInlineExtent>,
    pieces: Vec<Bytes>,
    /// The chain's creator, as the layout row that the extents came from
    /// records it, or `None` when the location read no layout row.
    pub(crate) creator_namespace_id: Option<NamespaceId>,
}

impl ContentLocation {
    /// Truncates the layout at the lowest tail offset, then takes the pieces.
    /// A nonzero folded prefix without a layout is corruption. Every key is
    /// under the prefix of `pool_id`, the reading namespace's pool.
    ///
    /// The layout row is the only metadata that the location reads, and the
    /// location reads the row's inline extent block only when the reference
    /// reads part of the inline extent. The location keeps the part of the
    /// block's bytes that the reference reads without copying it.
    pub(crate) async fn resolve<L: LayoutLookup>(
        lookup: &L,
        pool_id: &PoolId,
        content: Option<&ProjectedContent>,
        content_ref: &ContentRef,
    ) -> Result<Self> {
        let object_key = content_object_key_for_ref(pool_id, content_ref);
        let mut end = content_ref.size_bytes;
        let content = content.filter(|content| content.pieces[0].offset <= end);
        let mut pieces = Vec::new();
        if let Some(content) = content {
            let mut offset = content.pieces[0].offset;
            for piece in content.pieces.iter().take_while(|piece| piece.offset < end) {
                if piece.offset != offset {
                    return Err(CoreError::NamespaceCorrupt(format!(
                        "content `{}` has no resident bytes at offset {offset}",
                        content_ref.content_id
                    )));
                }
                let bytes = piece.bytes.slice(
                    ..loonfs_types::usize_from_u64((end - offset).min(piece.bytes.len() as u64)),
                );
                offset += bytes.len() as u64;
                pieces.push(bytes);
            }
            if offset != end {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "content `{}` has no resident bytes from offset {offset} to {end}",
                    content_ref.content_id
                )));
            }
            end = content.pieces[0].offset;
        }
        let mut extents = Vec::new();
        let mut inline_extent = None;
        let mut creator_namespace_id = None;
        let mut last_extent_cut_bytes = 0;
        if end > 0 {
            let located = lookup
                .content_layout(&content_ref.content_id)
                .await?
                .ok_or_else(|| {
                    CoreError::NamespaceCorrupt(format!(
                        "content `{}` has no layout for its first {end} bytes",
                        content_ref.content_id
                    ))
                })?;
            let row = &located.record;
            if row.size_bytes < end || row.validate().is_err() {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "content `{}` requires a layout covering {end} bytes",
                    content_ref.content_id
                )));
            }
            // The layout covers `end`, so when its extents end before `end`,
            // the bytes after them are the first bytes of its inline extent.
            let inline_extent_bytes = if row.layout.extents_bytes() < end {
                Some(located.read_inline_extent(lookup).await?)
            } else {
                None
            };
            let row = located.record;
            creator_namespace_id = Some(row.layout.creator_namespace_id);
            let mut remaining = end;
            for mut extent in row.layout.extents {
                if remaining == 0 {
                    break;
                }
                let object_key = extent_object_key(pool_id, &extent);
                let recorded_length = extent.length;
                extent.length = extent.length.min(remaining);
                last_extent_cut_bytes = recorded_length - extent.length;
                remaining -= extent.length;
                extents.push(LocatedExtent { object_key, extent });
            }
            if let Some(bytes) = inline_extent_bytes {
                inline_extent = Some(LocatedInlineExtent {
                    start: end - remaining,
                    bytes: bytes.slice(..loonfs_types::usize_from_u64(remaining)),
                });
            }
        } else if content_ref.size_bytes == 0 && content.is_none() {
            return Ok(Self::whole(pool_id, content_ref));
        }
        Ok(Self {
            object_key,
            extents,
            last_extent_cut_bytes,
            inline_extent,
            pieces,
            creator_namespace_id,
        })
    }

    /// Returns the location of a reference whose bytes are the whole object
    /// under the prefix of `pool_id`, such as an upload's. The reference's
    /// checksum is then the object's checksum.
    pub(crate) fn whole(pool_id: &PoolId, content_ref: &ContentRef) -> Self {
        let object_key = content_object_key_for_ref(pool_id, content_ref);
        Self {
            inline_extent: None,
            extents: vec![LocatedExtent {
                object_key: object_key.clone(),
                extent: ContentExtent {
                    content_id: content_ref.content_id.clone(),
                    object: ExtentObject::Whole {},
                    object_bytes: content_ref.size_bytes,
                    object_checksum: content_ref.checksum.clone(),
                    offset: 0,
                    length: content_ref.size_bytes,
                },
            }],
            last_extent_cut_bytes: 0,
            object_key,
            pieces: Vec::new(),
            creator_namespace_id: None,
        }
    }

    pub(crate) fn object_key(&self) -> &str {
        &self.object_key
    }
    pub(crate) fn has_pieces(&self) -> bool {
        !self.pieces.is_empty()
    }
    /// Returns whether the location reads part of the layout's inline extent.
    pub(crate) fn has_inline_extent(&self) -> bool {
        self.inline_extent.is_some()
    }
    /// Removes the part of the layout's inline extent that the location reads,
    /// and returns its bytes, or `None` when the location reads no inline
    /// extent.
    pub(crate) fn take_inline_extent(&mut self) -> Option<Bytes> {
        self.inline_extent
            .take()
            .map(|inline_extent| inline_extent.bytes)
    }
    /// Returns whether the location reads no folded bytes: no object and no
    /// inline extent.
    pub(crate) fn is_resident(&self) -> bool {
        self.extents.is_empty() && self.inline_extent.is_none()
    }
    pub(crate) fn extents_length(&self) -> u64 {
        self.extents.iter().map(|extent| extent.extent.length).sum()
    }
    pub(crate) fn pieces(&self) -> &[Bytes] {
        &self.pieces
    }

    /// The key of the object this location reads from that object's first
    /// byte, when the location reads one object, no inline extent, and no WAL
    /// pieces. A read of the whole reference then reads exactly the first
    /// bytes of that object.
    pub(crate) fn single_object_key(&self) -> Option<&str> {
        match self.extents.as_slice() {
            [located]
                if located.extent.offset == 0
                    && self.inline_extent.is_none()
                    && self.pieces.is_empty() =>
            {
                Some(&located.object_key)
            }
            _ => None,
        }
    }

    /// Reads `[start, end)` of the reference, from `object_cache` where it
    /// has the first bytes of an object and from the store otherwise.
    ///
    /// When those bytes are one whole object that one GET fetched, the read
    /// also returns their checksum, which it computed to check them against
    /// the object checksum, so a caller can compare that checksum with a
    /// reference instead of hashing the bytes again.
    pub(crate) async fn read_range<S: ObjectStore + ?Sized>(
        &self,
        store: &S,
        object_cache: Option<&ObjectCache>,
        start: u64,
        end: u64,
    ) -> std::result::Result<(Bytes, Option<Checksum>), DurableContentValidationError> {
        let mut requests = Vec::new();
        let mut offset = 0;
        for located in &self.extents {
            let extent_end = offset + located.extent.length;
            if offset < end && extent_end > start {
                let range = ByteRange {
                    start_inclusive: located.extent.offset + start.max(offset) - offset,
                    end_exclusive: located.extent.offset + end.min(extent_end) - offset,
                };
                // A read of a whole object is checked against the checksum
                // that the store keeps for the object.
                let object_checksum = reads_whole_object(&located.extent, &range)
                    .then(|| located.extent.object_checksum.clone());
                requests.push((located.object_key.clone(), range, object_checksum));
            }
            offset = extent_end;
        }
        // `buffered` keeps the parts in extent order, which is the byte order
        // of the requested range.
        let mut parts: Vec<(Bytes, Option<Checksum>)> = stream::iter(requests)
            .map(|(object_key, range, object_checksum)| async move {
                if let Some(cached) = object_cache
                    .and_then(|cache| cache.get_content(&object_key, range.end_exclusive))
                {
                    let part = cached.slice(
                        loonfs_types::usize_from_u64(range.start_inclusive)
                            ..loonfs_types::usize_from_u64(range.end_exclusive),
                    );
                    return Ok((part, None));
                }
                let expected = range.end_exclusive - range.start_inclusive;
                let bytes = store
                    .get(&object_key, Some(range))
                    .await
                    .map_err(|error| DurableContentValidationError::Store {
                        object_key: object_key.clone(),
                        message: error.public_message().into_owned(),
                        kind: error.kind(),
                    })?
                    .ok_or_else(|| DurableContentValidationError::MissingContentObject {
                        object_key: object_key.clone(),
                    })?;
                if bytes.len() as u64 != expected {
                    return Err(DurableContentValidationError::ContentLengthMismatch {
                        object_key,
                        expected,
                        actual: bytes.len() as u64,
                    });
                }
                let checksum = object_checksum
                    .map(|expected| verify_object_checksum(object_key, &expected, &bytes))
                    .transpose()?;
                Ok((bytes, checksum))
            })
            .buffered(STORE_READS_IN_FLIGHT)
            .try_collect()
            .await?;
        if let Some(inline_extent) = &self.inline_extent {
            let inline_end = inline_extent.start + inline_extent.bytes.len() as u64;
            let (first, last) = (start.max(inline_extent.start), end.min(inline_end));
            if first < last {
                parts.push((
                    inline_extent.bytes.slice(
                        loonfs_types::usize_from_u64(first - inline_extent.start)
                            ..loonfs_types::usize_from_u64(last - inline_extent.start),
                    ),
                    None,
                ));
            }
            offset = inline_end;
        }
        for piece in &self.pieces {
            let piece_end = offset + piece.len() as u64;
            if offset < end && piece_end > start {
                let first = loonfs_types::usize_from_u64(start.max(offset) - offset);
                let last = loonfs_types::usize_from_u64(end.min(piece_end) - offset);
                parts.push((piece.slice(first..last), None));
            }
            offset = piece_end;
        }
        Ok(match parts.len() {
            1 => parts.remove(0),
            _ => {
                let parts: Vec<Bytes> = parts.into_iter().map(|(part, _)| part).collect();
                (parts.concat().into(), None)
            }
        })
    }

    /// Reads and verifies the whole reference. When the reference is the
    /// first bytes of one object, `object_cache` keeps the verified bytes.
    ///
    /// A reference that is one whole object fetched in one GET is hashed
    /// once, by the object check, and that checksum is compared with the
    /// reference. Every other layout is hashed again as a whole.
    pub(crate) async fn read_bytes<S: ObjectStore + ?Sized>(
        &self,
        store: &S,
        object_cache: Option<&ObjectCache>,
        content_ref: &ContentRef,
    ) -> std::result::Result<Vec<u8>, DurableContentValidationError> {
        let (bytes, object_checksum) = self
            .read_range(store, object_cache, 0, content_ref.size_bytes)
            .await?;
        if bytes.len() as u64 != content_ref.size_bytes {
            return Err(DurableContentValidationError::ContentLengthMismatch {
                object_key: self.object_key.clone(),
                expected: content_ref.size_bytes,
                actual: bytes.len() as u64,
            });
        }
        let expected = &content_ref.checksum;
        let actual = object_checksum_for_reference(object_checksum, content_ref)
            .unwrap_or_else(|| Checksum::compute(expected.algorithm(), &bytes));
        if actual != *expected {
            return Err(DurableContentValidationError::ContentChecksumMismatch {
                object_key: self.object_key.clone(),
                expected: describe_checksum(expected),
                actual: describe_checksum(&actual),
            });
        }
        if let Some((object_cache, object_key)) = object_cache.zip(self.single_object_key()) {
            object_cache.insert_content(object_key, &bytes);
        }
        Ok(bytes.to_vec())
    }
}

/// Returns the checksum that a read's object check computed, when it can
/// stand for the check of the same bytes against `content_ref`: when it uses
/// the reference's algorithm. Otherwise the caller hashes the bytes.
pub(crate) fn object_checksum_for_reference(
    object_checksum: Option<Checksum>,
    content_ref: &ContentRef,
) -> Option<Checksum> {
    object_checksum.filter(|checksum| checksum.algorithm() == content_ref.checksum.algorithm())
}

/// Returns whether `range` of the object that `extent` lies in is the whole
/// object.
fn reads_whole_object(extent: &ContentExtent, range: &ByteRange) -> bool {
    range.start_inclusive == 0 && range.end_exclusive == extent.object_bytes
}

/// Checks the bytes of a whole content object against the stored checksum
/// that the extents listing the object record, and returns that checksum.
fn verify_object_checksum(
    object_key: String,
    expected: &Checksum,
    bytes: &[u8],
) -> std::result::Result<Checksum, DurableContentValidationError> {
    let actual = Checksum::compute(expected.algorithm(), bytes);
    if actual != *expected {
        return Err(DurableContentValidationError::ContentChecksumMismatch {
            object_key,
            expected: describe_checksum(expected),
            actual: describe_checksum(&actual),
        });
    }
    Ok(actual)
}
