//! Resolves a reference through its layout and visible WAL pieces, and
//! reads the reference's bytes from objects, bytes rows, and pieces.

use super::content::{
    content_object_key_for_ref, describe_checksum, DurableContentValidationError,
};
use crate::error::{CoreError, Result};
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::metadata::manifest_index;
use crate::object_cache::ObjectCache;
use crate::segment::VerifiedMetadataSegments;
use crate::wal::ProjectedContent;
use bytes::Bytes;
use futures::{stream, StreamExt, TryStreamExt};
use loonfs_objectstore::keys::{content_blob, content_blob_name, content_span, content_span_name};
use loonfs_objectstore::{ByteRange, ObjectStore};
use loonfs_types::format::manifest::{lookup_keys, ContentLayoutRecord};
use loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;
use loonfs_types::{
    Checksum, ContentExtent, ContentId, ContentRef, ExtentObject, NamespaceId, PoolId,
};

/// The layout rows and bytes rows of a view, which a write of a chain's next
/// extent reads.
#[async_trait::async_trait]
pub(crate) trait LayoutLookup: Sync {
    async fn content_layout(&self, content_id: &ContentId) -> Result<Option<ContentLayoutRecord>>;

    /// Returns the greatest layout row of `content_id` in the segments of
    /// the view's basis, leaving out the layouts of the WAL tail.
    async fn basis_content_layout(
        &self,
        content_id: &ContentId,
    ) -> Result<Option<ContentLayoutRecord>>;

    /// Loads the bytes rows that a read of `[start, end)` of `location`'s
    /// reference needs from the segments of the view's basis (see
    /// [`ContentLocation::load_rows`]).
    async fn load_rows(&self, location: &mut ContentLocation, start: u64, end: u64) -> Result<()>;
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

/// The part of a layout's rows extent that a location reads, and the bytes
/// that a read loaded from the chain's bytes rows.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LocatedRows {
    /// The chain whose bytes rows store the rows extent.
    content_id: ContentId,
    /// The offset where the rows extent starts, which is where the layout's
    /// extents end.
    start: u64,
    /// The offset after the last byte of the rows extent that the location
    /// reads.
    end: u64,
    /// The bytes that [`ContentLocation::load_rows`] loaded, or `None` before
    /// a read loads them.
    loaded: Option<LoadedRowBytes>,
}

/// Bytes of a rows extent from offset `start`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct LoadedRowBytes {
    start: u64,
    bytes: Bytes,
}

/// Objects, bytes rows, and resident pieces needed to read a reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ContentLocation {
    object_key: String,
    pub(crate) extents: Vec<LocatedExtent>,
    /// The bytes that the location's cut, at the first piece's offset or at
    /// the reference's size, removes from the end of the last extent, which
    /// the layout row records for that extent.
    pub(crate) last_extent_cut_bytes: u64,
    /// The part of the layout's rows extent that the reference reads, after
    /// the extents, or `None` when the reference reads no bytes rows.
    rows: Option<LocatedRows>,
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
    /// The location reads the layout row and no bytes rows, because the
    /// commit path resolves locations and reads no file bytes. A read loads
    /// the bytes rows of its range with [`Self::load_rows`].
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
        let mut rows = None;
        let mut creator_namespace_id = None;
        let mut last_extent_cut_bytes = 0;
        if end > 0 {
            let row = lookup
                .content_layout(&content_ref.content_id)
                .await?
                .ok_or_else(|| {
                    CoreError::NamespaceCorrupt(format!(
                        "content `{}` has no layout for its first {end} bytes",
                        content_ref.content_id
                    ))
                })?;
            if row.size_bytes < end || row.layout.validate(row.size_bytes).is_err() {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "content `{}` requires a layout covering {end} bytes",
                    content_ref.content_id
                )));
            }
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
            // The layout covers `end`, so the bytes after its extents are in
            // its rows extent.
            if remaining > 0 {
                rows = Some(LocatedRows {
                    content_id: content_ref.content_id.clone(),
                    start: end - remaining,
                    end,
                    loaded: None,
                });
            }
        } else if content_ref.size_bytes == 0 && content.is_none() {
            return Ok(Self::whole(pool_id, content_ref));
        }
        Ok(Self {
            object_key,
            extents,
            last_extent_cut_bytes,
            rows,
            pieces,
            creator_namespace_id,
        })
    }

    /// Loads, from `segments`, the bytes rows that a read of `[start, end)`
    /// of the reference needs. A range that ends before the rows extent, or
    /// starts after it, loads nothing.
    ///
    /// Bytes rows are only in the segments of the reader's basis, so the WAL
    /// tail isn't read. The scan starts at the row key of the offset where
    /// the layout's extents end, whatever `start` is, and reads the rows up
    /// to the smaller of `end` and the end of the rows extent. So a read of
    /// the last byte of a rows extent reads every row before it, which is at
    /// most `MAX_WAL_INLINE_CONTENT_BYTES` of rows. The scan never reads a
    /// row below the end of the extents.
    ///
    /// The first row must start where the extents end, each row must start
    /// where the previous row ends, and the rows must reach the end of the
    /// scan. A row that the scan meets and that starts inside the bytes
    /// already read is corruption. The last row can extend past the end of
    /// the scan, because the reference can be shorter than the layout.
    pub(crate) async fn load_rows<S: ObjectStore + ?Sized>(
        &mut self,
        segments: &VerifiedMetadataSegments<'_, S>,
        start: u64,
        end: u64,
    ) -> Result<()> {
        let Some(rows) = &mut self.rows else {
            return Ok(());
        };
        let (first, last) = (start.max(rows.start), end.min(rows.end));
        if first >= last {
            return Ok(());
        }
        let content_id = &rows.content_id;
        let corrupt = |message: String| {
            CoreError::NamespaceCorrupt(format!("content `{content_id}` {message}"))
        };
        let mut next = rows.start;
        let mut lower_bound = lookup_keys::chain_bytes_row_key(content_id, next);
        let mut parts = Vec::new();
        // Each page moves `lower_bound` past its last key, and the scan's
        // keys are the offsets from `rows.start` to `last`, which are at most
        // `MAX_WAL_INLINE_CONTENT_BYTES` apart. A page of the needed rows of
        // a valid layout is at most that many bytes and one row.
        while next < last {
            let page = manifest_index::chain_bytes_page(
                segments,
                content_id,
                &lower_bound,
                last,
                MAX_WAL_INLINE_CONTENT_BYTES,
            )
            .await?;
            let Some((last_key, _)) = page.last() else {
                return Err(corrupt(format!("has no bytes row at offset {next}")));
            };
            lower_bound = lookup_keys::after_row_key(last_key);
            for (_, row) in page {
                if row.offset > next {
                    return Err(corrupt(format!("has no bytes row at offset {next}")));
                }
                if row.offset < next {
                    return Err(corrupt(format!(
                        "has a bytes row at offset {} inside the row that ends at offset {next}",
                        row.offset
                    )));
                }
                // The page checked that the row's end doesn't overflow.
                let row_end = next + row.bytes.len() as u64;
                if row_end > first {
                    let bytes = Bytes::from(row.bytes);
                    parts.push(bytes.slice(
                        loonfs_types::usize_from_u64(first.max(next) - next)
                            ..loonfs_types::usize_from_u64(last.min(row_end) - next),
                    ));
                }
                next = row_end;
            }
        }
        rows.loaded = Some(LoadedRowBytes {
            start: first,
            bytes: match parts.len() {
                1 => parts.remove(0),
                _ => parts.concat().into(),
            },
        });
        Ok(())
    }

    /// Returns a location that reads `[start, end)` of the chain
    /// `content_id` from its bytes rows alone, with no layout row behind it,
    /// so that a test can read rows at offsets that no file reaches.
    #[cfg(test)]
    pub(crate) fn rows_only(content_id: ContentId, start: u64, end: u64) -> Self {
        Self {
            object_key: String::new(),
            extents: Vec::new(),
            last_extent_cut_bytes: 0,
            rows: Some(LocatedRows {
                content_id,
                start,
                end,
                loaded: None,
            }),
            pieces: Vec::new(),
            creator_namespace_id: None,
        }
    }

    /// Returns the location of a reference whose bytes are the whole object
    /// under the prefix of `pool_id`, such as an upload's. The reference's
    /// checksum is then the object's checksum.
    pub(crate) fn whole(pool_id: &PoolId, content_ref: &ContentRef) -> Self {
        let object_key = content_object_key_for_ref(pool_id, content_ref);
        Self {
            rows: None,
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
    /// Returns whether the location reads part of the layout's rows extent.
    pub(crate) fn has_rows(&self) -> bool {
        self.rows.is_some()
    }
    /// Removes the part of the layout's rows extent that the location reads,
    /// and returns its bytes, which [`Self::load_rows`] loaded in full, or
    /// `None` when the location reads no bytes rows.
    pub(crate) fn take_rows(&mut self) -> Option<Bytes> {
        self.rows
            .take()
            .map(|rows| rows.loaded_bytes(rows.start, rows.end))
    }
    /// Returns whether the location reads no folded bytes: no object and no
    /// bytes row.
    pub(crate) fn is_resident(&self) -> bool {
        self.extents.is_empty() && self.rows.is_none()
    }
    pub(crate) fn extents_length(&self) -> u64 {
        self.extents.iter().map(|extent| extent.extent.length).sum()
    }
    pub(crate) fn pieces(&self) -> &[Bytes] {
        &self.pieces
    }

    /// The key of the object this location reads from that object's first
    /// byte, when the location reads one object, no bytes rows, and no WAL
    /// pieces. A read of the whole reference then reads exactly the first
    /// bytes of that object.
    pub(crate) fn single_object_key(&self) -> Option<&str> {
        match self.extents.as_slice() {
            [located]
                if located.extent.offset == 0 && self.rows.is_none() && self.pieces.is_empty() =>
            {
                Some(&located.object_key)
            }
            _ => None,
        }
    }

    /// Reads `[start, end)` of the reference, from `object_cache` where it
    /// has the first bytes of an object and from the store otherwise. The
    /// caller loads the bytes rows of the range with [`Self::load_rows`]
    /// first.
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
        if let Some(rows) = &self.rows {
            let (first, last) = (start.max(rows.start), end.min(rows.end));
            if first < last {
                parts.push((rows.loaded_bytes(first, last), None));
            }
            offset = rows.end;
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

impl LocatedRows {
    /// Returns the loaded bytes from offset `first` to offset `last`.
    fn loaded_bytes(&self, first: u64, last: u64) -> Bytes {
        let loaded = self
            .loaded
            .as_ref()
            .expect("a read loads the bytes rows of its range before it reads them");
        let loaded_end = loaded.start + loaded.bytes.len() as u64;
        assert!(
            loaded.start <= first && last <= loaded_end,
            "a read loads the bytes rows of its range before it reads them"
        );
        loaded.bytes.slice(
            loonfs_types::usize_from_u64(first - loaded.start)
                ..loonfs_types::usize_from_u64(last - loaded.start),
        )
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
