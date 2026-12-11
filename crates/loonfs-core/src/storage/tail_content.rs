//! Writes WAL pieces as immutable extents or into a layout row's inline
//! extent, and combines a chain's extents.

use super::content::{
    content_object_key_for_ref, describe_checksum, DurableContentValidationError,
};
use super::content_location::{chain_object_key, ContentLocation, LayoutLookup, LocatedExtent};
use crate::error::{CoreError, Result};
use crate::limits::MAX_LAYOUT_EXTENTS;
use crate::namespace::state::NamespaceReadState;
use crate::segment::build::SegmentRowWrite;
use crate::wal::ProjectedContent;
use crate::Permits;
use bytes::Bytes;
use loonfs_objectstore::{required_checksum, AssemblySource, ObjectStore, ObjectStoreError};
use loonfs_types::format::manifest::{ContentLayoutRecord, MetadataRow};
use loonfs_types::format::segment_blocks::StoredInlineExtentBlock;
use loonfs_types::{
    Checksum, ChecksumAlgorithm, ChecksumDigest, ContentExtent, ContentId, ContentLayout,
    ContentRef, ExtentObject, NamespaceId, PoolId, SpanObjectId,
};

/// Checks whole values before any chain writes its content. `pool_id`
/// identifies the prefix that an error's object key is under.
pub(crate) fn assemble_tail_content(
    pool_id: &PoolId,
    content: &ProjectedContent,
) -> Result<Vec<Bytes>> {
    let newest = &content.content_ref;
    let corrupt = || {
        CoreError::NamespaceCorrupt(format!(
            "content `{}` has unfolded pieces that do not reach its newest reference",
            newest.content_id
        ))
    };
    let mut end = content.pieces[0].offset;
    for piece in &content.pieces {
        if piece.offset != end {
            return Err(corrupt());
        }
        end = piece.end();
    }
    if end != newest.size_bytes {
        return Err(corrupt());
    }
    let pieces: Vec<_> = content
        .pieces
        .iter()
        .map(|piece| piece.bytes.clone())
        .collect();
    if content.pieces[0].offset == 0 {
        let object_key = content_object_key_for_ref(pool_id, newest);
        let actual = checksum_pieces(&pieces, newest.checksum.algorithm());
        if actual != newest.checksum {
            return Err(DurableContentValidationError::ContentChecksumMismatch {
                object_key,
                expected: describe_checksum(&newest.checksum),
                actual: describe_checksum(&actual),
            }
            .into());
        }
    }
    Ok(pieces)
}

/// Where content writes go: the store that contains the content objects, the
/// permits that bound how many writes run at once, the pool whose prefix
/// stores the objects, and the namespace whose operation writes them.
pub(crate) struct ContentWrites<'a, S: ?Sized> {
    pub(crate) store: &'a S,
    pub(crate) permits: &'a Permits,
    pub(crate) pool_id: &'a PoolId,
    /// The namespace whose fold or validation writes the extents. A layout
    /// that the writes produce records the chain's creator, which is this
    /// namespace only for a chain that it created (see [`write_tail_content`]).
    pub(crate) namespace_id: &'a NamespaceId,
}

impl<'a, S: ?Sized> ContentWrites<'a, S> {
    /// Returns where the content writes of the namespace whose head is
    /// `head` go: its pool's prefix in `store`.
    pub(crate) fn new(store: &'a S, permits: &'a Permits, head: &'a NamespaceReadState) -> Self {
        Self {
            store,
            permits,
            pool_id: &head.pool_id,
            namespace_id: &head.namespace_id,
        }
    }
}

impl<S: ?Sized> Clone for ContentWrites<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: ?Sized> Copy for ContentWrites<'_, S> {}

/// Which of a chain's extents a write of the chain's tail may merge with the
/// tail's pieces.
///
/// `Nothing` merges no extent, `OwnExtents` lets the write merge the extents
/// that store the chain's own bytes, and `OwnAndSharedBaseExtents` also lets
/// it merge a shared base extent that takes the whole of its object. Only the
/// fold combines shared base extents, because validation, merges, and append
/// planning must not copy a chain's inherited bytes on a request path. A
/// direct download combines no extent, because no layout lists its object,
/// so a merge would copy the same extents again at every download.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CombinePolicy {
    Nothing,
    OwnExtents,
    OwnAndSharedBaseExtents,
}

/// Returns the layout of the first `content_ref.size_bytes` bytes of a chain
/// in the view that `lookup` and `content` describe, which has no inline
/// extent.
///
/// A layout in a commit never has an inline extent, because a commit's layout
/// carries no bytes (format spec, "Revision delta layouts"), so the function
/// writes the bytes that no object stores to one new span object of the
/// chain:
///
/// - When the reference ends in the layout row's inline extent and needs no
///   pending piece, the object stores the inline extent's bytes, cut to the
///   reference.
/// - When the reference needs pending pieces, the object stores the bytes of
///   the chain's inline extent, if it has one, followed by every pending
///   piece of the chain, including pieces past the reference's end. The
///   layout's last extent then takes only the bytes that the reference needs.
///
/// `policy` says which of the chain's extents the write may merge into the
/// new object. Under [`CombinePolicy::OwnExtents`], in the chain's creator,
/// the doubling rule and the extent cap can merge the layout's newest own
/// extents that take their whole objects into the new object, which then
/// replaces them in the layout. Under [`CombinePolicy::Nothing`] the layout
/// lists the new object after the chain's other extents, and the function
/// writes nothing when an own extent of the chain's layout row already
/// stores every pending byte that the reference needs. When the reference
/// needs neither, the layout is the chain's extents, cut to the reference.
///
/// The layout records the chain's creator: the creator that the chain's
/// layout row records, or, for a chain without a layout row, the namespace
/// whose WAL object started it (see [`write_tail_content`]).
pub(crate) async fn materialize_content_layout<S: ObjectStore + ?Sized, L: LayoutLookup>(
    content_writes: ContentWrites<'_, S>,
    lookup: &L,
    content: Option<&ProjectedContent>,
    content_ref: &ContentRef,
    policy: CombinePolicy,
) -> Result<ContentLayout> {
    let location =
        ContentLocation::resolve(lookup, content_writes.pool_id, content, content_ref).await?;
    let mut layout =
        if location.has_pieces() || (content_ref.size_bytes == 0 && location.is_resident()) {
            let content = content.expect("resident pieces should name a projected chain");
            write_tail_content(
                content_writes,
                lookup,
                content,
                assemble_tail_content(content_writes.pool_id, content)?,
                policy,
            )
            .await?
            .layout
        } else if location.has_inline_extent() {
            write_extent(
                content_writes,
                location,
                ExtentWrite::InlineExtent { content_ref },
                policy,
            )
            .await?
        } else {
            let creator_namespace_id = match location.creator_namespace_id {
                Some(creator_namespace_id) => creator_namespace_id,
                // A location of an empty chain reads no layout row.
                None => lookup
                    .content_layout(&content_ref.content_id)
                    .await?
                    .map_or_else(
                        || content_writes.namespace_id.clone(),
                        |located| located.record.layout.creator_namespace_id,
                    ),
            };
            ContentLayout {
                creator_namespace_id,
                inline_extent_bytes: 0,
                extents: location
                    .extents
                    .into_iter()
                    .map(|located| located.extent)
                    .collect(),
            }
        };
    cut_layout(&mut layout, content_ref.size_bytes);
    Ok(layout)
}

/// Shortens `layout` to its first `size_bytes` bytes, keeping its creator.
///
/// The inline extent is the end of the layout, so a cut shortens it first, and
/// shortens the extents only when the cut is below the inline extent's start.
/// `size_bytes` is 0 only for a layout of one empty whole extent, because a
/// chain with a 0-byte reference has no other bytes, and the cut keeps that
/// layout unchanged.
pub(crate) fn cut_layout(layout: &mut ContentLayout, size_bytes: u64) {
    layout.inline_extent_bytes = layout
        .inline_extent_bytes
        .min(size_bytes.saturating_sub(layout.extents_bytes()));
    let mut remaining = size_bytes;
    layout.extents.retain_mut(|extent| {
        if remaining == 0 && size_bytes != 0 {
            return false;
        }
        extent.length = extent.length.min(remaining);
        remaining -= extent.length;
        true
    });
}

/// Returns the layout row that a fold writes for the chain of `content`,
/// whose tail pieces `assemble_tail_content` returned as `pieces`, after it
/// writes the chain's object if the chain needs one, or `None` when a layout
/// in the fold's view already covers the tail's pieces, so the tail's layout
/// row goes into the fold's run as it is (format spec, "Publishing a
/// manifest").
///
/// The fold takes the chain's greatest layout in its view, which `lookup`
/// reads. Each commit of inline bytes starts a new chain, so a chain whose
/// tail pieces start at offset 0 has no layout in the basis, and the fold
/// reports corruption when the basis has one, even when a longer layout
/// from a commit in the tail is the greatest. The fold writes a content
/// object under the fold's policy (see [`write_tail_content`]) in two cases:
///
/// - The chain's bytes past the greatest layout's end, together with the
///   layout's inline extent, are more than `max_inline_extent_bytes` (the folding
///   runtime's inline threshold).
/// - The fold runs in the chain's creator, and the layout's extents already
///   break the extent cap that the object's write enforces, so the write
///   combines them.
///
/// Otherwise the fold writes a layout row with the greatest layout's object
/// extents and an inline extent of the greatest layout row's inline extent
/// followed by the bytes past the greatest layout's end, and sends no
/// content request. The fold reads no row but the greatest layout row, and
/// that row's inline extent block, which stores the earlier bytes of the
/// inline extent, and it compresses the new inline extent into the block
/// that the row's write includes. A zero-byte chain gets a layout of one
/// empty whole extent, and no object, because no reader fetches an empty
/// object.
pub(crate) async fn fold_chain_content<S: ObjectStore + ?Sized, L: LayoutLookup>(
    content_writes: ContentWrites<'_, S>,
    lookup: &L,
    content: &ProjectedContent,
    pieces: Vec<Bytes>,
    max_inline_extent_bytes: u64,
) -> Result<Option<SegmentRowWrite>> {
    let newest = &content.content_ref;
    let pieces_start = content.pieces[0].offset;
    let greatest = lookup.content_layout(&newest.content_id).await?;
    let basis = if pieces_start == 0 && greatest.is_some() {
        lookup.basis_content_layout(&newest.content_id).await?
    } else {
        None
    };
    if let Some(row) = basis {
        return Err(CoreError::NamespaceCorrupt(format!(
            "content `{}` has a piece at offset 0 in the WAL tail and a layout row at \
             sequence {} in the fold's basis, but each commit of inline bytes starts a new chain",
            newest.content_id, row.committed_seq
        )));
    }
    if newest.size_bytes == 0 && greatest.is_none() {
        return Ok(Some(SegmentRowWrite::new(MetadataRow::ContentLayout(
            ContentLayoutRecord {
                content_id: newest.content_id.clone(),
                committed_seq: content.committed_seq,
                size_bytes: 0,
                layout: ContentLayout {
                    creator_namespace_id: content.creator_namespace_id.clone(),
                    inline_extent_bytes: 0,
                    extents: vec![ContentExtent {
                        content_id: newest.content_id.clone(),
                        object: ExtentObject::Whole {},
                        object_bytes: 0,
                        object_checksum: Checksum::compute(
                            content_writes.store.checksum_algorithm(),
                            &[],
                        ),
                        offset: 0,
                        length: 0,
                    }],
                },
                inline_extent_block: None,
            },
        ))));
    }
    let layout_end = greatest.as_ref().map_or(0, |row| row.record.size_bytes);
    if layout_end < pieces_start
        || greatest
            .as_ref()
            .is_some_and(|row| row.record.validate().is_err())
    {
        return Err(CoreError::NamespaceCorrupt(format!(
            "content `{}` requires a layout covering {pieces_start} bytes",
            newest.content_id
        )));
    }
    let new_bytes = newest.size_bytes.saturating_sub(layout_end);
    if new_bytes == 0 {
        return Ok(None);
    }
    let inline_extent_bytes = greatest
        .as_ref()
        .map_or(0, |row| row.record.layout.inline_extent_bytes)
        + new_bytes;
    let (creator_namespace_id, extents) = match &greatest {
        Some(row) => (
            row.record.layout.creator_namespace_id.clone(),
            row.record.layout.extents.clone(),
        ),
        None => (content.creator_namespace_id.clone(), Vec::new()),
    };
    if inline_extent_bytes > max_inline_extent_bytes
        || (creator_namespace_id == *content_writes.namespace_id
            && breaks_extent_cap(combinable_run(&extents, takes_whole_object)))
    {
        let layout = write_tail_content(
            content_writes,
            lookup,
            content,
            pieces,
            CombinePolicy::OwnAndSharedBaseExtents,
        )
        .await?;
        return Ok(Some(SegmentRowWrite::new(MetadataRow::ContentLayout(
            layout,
        ))));
    }
    let inline_extent = match &greatest {
        Some(row) => row.read_inline_extent(lookup).await?,
        None => Bytes::new(),
    };
    // A zero-byte chain is never appended to, so a layout with new bytes
    // after it has at least one byte and no empty extent. The new inline
    // extent is the old one followed by the new bytes.
    let mut skip = layout_end - pieces_start;
    let mut bytes = Vec::with_capacity(loonfs_types::usize_from_u64(inline_extent_bytes));
    bytes.extend_from_slice(&inline_extent);
    for piece in &pieces {
        let skipped = loonfs_types::usize_from_u64(skip.min(piece.len() as u64));
        skip -= skipped as u64;
        bytes.extend_from_slice(&piece[skipped..]);
    }
    let block = StoredInlineExtentBlock::compress(&bytes)
        .expect("an inline extent of at most the inline threshold should compress");
    Ok(Some(SegmentRowWrite::with_inline_extent_block(
        ContentLayoutRecord {
            content_id: newest.content_id.clone(),
            committed_seq: content.committed_seq,
            size_bytes: newest.size_bytes,
            layout: ContentLayout {
                creator_namespace_id,
                extents,
                inline_extent_bytes,
            },
            inline_extent_block: None,
        },
        block,
    )))
}

/// Writes a chain's tail pieces as its next extent under the pool's prefix,
/// after the bytes of the chain's inline extent if its layout has one, and
/// returns the chain's new layout row, which has no inline extent.
///
/// The extent is a new span object under a fresh ID (format spec, "File
/// contents and ownership"), so two writes of the same pieces, such as a
/// validation's and a later fold's, store two objects, and each layout lists
/// its own. An object at the new key is corruption, because no other write
/// generates the same ID. (The store accepts an object with the same stored
/// checksum, which only this write's own retry of the put can have written.)
///
/// The row records the chain's creator: the creator that the chain's layout
/// row records, or, for a chain that started in the tail, the namespace whose
/// WAL object started it. When `content_writes.namespace_id` didn't create the
/// chain, the pieces are written as one extent that is never combined with
/// the chain's existing extents (format spec, "Publishing a manifest").
/// Otherwise `policy` says which of the chain's extents the write may merge.
/// The inline extent's bytes come from the layout row that `lookup` returns.
pub(crate) async fn write_tail_content<S: ObjectStore + ?Sized, L: LayoutLookup>(
    content_writes: ContentWrites<'_, S>,
    lookup: &L,
    content: &ProjectedContent,
    pieces: Vec<Bytes>,
    policy: CombinePolicy,
) -> Result<ContentLayoutRecord> {
    let newest = &content.content_ref;
    let location =
        ContentLocation::resolve(lookup, content_writes.pool_id, Some(content), newest).await?;
    let layout = write_extent(
        content_writes,
        location,
        ExtentWrite::Tail { content, pieces },
        policy,
    )
    .await?;
    Ok(ContentLayoutRecord {
        content_id: newest.content_id.clone(),
        committed_seq: content.committed_seq,
        size_bytes: newest.size_bytes,
        layout,
        inline_extent_block: None,
    })
}

/// The bytes after a chain's object extents that one write puts in the
/// chain's next extent.
enum ExtentWrite<'a> {
    /// The bytes of the inline extent, if the location reads one, followed by
    /// `pieces`, the chain's pending pieces up to its newest reference.
    Tail {
        content: &'a ProjectedContent,
        pieces: Vec<Bytes>,
    },
    /// The bytes of the inline extent that the location of `content_ref`
    /// reads.
    InlineExtent { content_ref: &'a ContentRef },
}

impl ExtentWrite<'_> {
    /// Returns the reference whose bytes the written layout covers.
    fn content_ref(&self) -> &ContentRef {
        match self {
            Self::Tail { content, .. } => &content.content_ref,
            Self::InlineExtent { content_ref } => content_ref,
        }
    }
}

/// Writes the chain's next extent that `write` describes after the extents of
/// `location`, and returns the chain's new layout, which has no inline extent.
async fn write_extent<S: ObjectStore + ?Sized>(
    content_writes: ContentWrites<'_, S>,
    location: ContentLocation,
    write: ExtentWrite<'_>,
    policy: CombinePolicy,
) -> Result<ContentLayout> {
    let content_id = write.content_ref().content_id.clone();
    let pool_id = content_writes.pool_id;
    let TailExtentPlan {
        creator_namespace_id,
        mut extents,
        retained,
        object,
        length,
        candidate,
    } = tail_extent_plan(content_writes, location, write, policy)?;
    // A write that merges no extent and has no bytes to add, such as a
    // download whose pieces an own extent already stores, keeps the layout's
    // extents and writes nothing.
    if length == 0 && retained == extents.len() && matches!(object, ExtentObject::Span { .. }) {
        return Ok(ContentLayout {
            creator_namespace_id,
            inline_extent_bytes: 0,
            extents: extents.into_iter().map(|located| located.extent).collect(),
        });
    }
    let object_key = chain_object_key(pool_id, &content_id, &object);
    let _permit = content_writes.permits.acquire().await;
    let (sources, expected) = assembly_sources(
        content_writes.store,
        &object_key,
        &extents[retained..],
        &candidate,
    )
    .await?;
    let written = match content_writes
        .store
        .assemble(&object_key, &sources, candidate, &expected)
        .await
    {
        Ok(written) => written,
        Err(error) => {
            tracing::error!(
                namespace_id = %content_writes.namespace_id,
                object_key = %object_key,
                error = %error,
                "content write failed"
            );
            return Err(content_write_error(&object_key, error));
        }
    };
    // The extent records the checksum that the store keeps for the new
    // object, which the assembly checked against the combined checksum of its
    // sources and tail, so no byte is hashed again.
    let object_checksum = required_checksum(&object_key, written.checksum)
        .map_err(|error| CoreError::store(&object_key, &error))?;
    extents.truncate(retained);
    let mut extents: Vec<_> = extents.into_iter().map(|located| located.extent).collect();
    extents.push(ContentExtent {
        content_id,
        object,
        object_bytes: length,
        object_checksum,
        offset: 0,
        length,
    });
    Ok(ContentLayout {
        creator_namespace_id,
        inline_extent_bytes: 0,
        extents,
    })
}

/// Returns the error for a failed write of the content object `object_key`.
fn content_write_error(object_key: &str, error: ObjectStoreError) -> CoreError {
    match error {
        ObjectStoreError::Transport { message, .. } => CoreError::store(
            object_key,
            &ObjectStoreError::retryable_transport(object_key, message),
        ),
        ObjectStoreError::ChecksumMismatch {
            object_key: mismatched,
        } => CoreError::NamespaceCorrupt(format!(
            "content object `{mismatched}` does not match its stored checksum"
        )),
        error => CoreError::store(object_key, &error),
    }
}

/// Returns whether `extent` stores bytes of the chain `chain_content_id`
/// itself, rather than bytes of a shared base chain whose extents a new chain
/// lists first.
pub(crate) fn is_own_extent(extent: &ContentExtent, chain_content_id: &ContentId) -> bool {
    extent.content_id == *chain_content_id
}

/// What one write of a chain's tail assembles: the chain's creator, the
/// chain's extents, how many of them the new layout keeps, the object that the
/// write creates and the length of the extent that lists it after them, and the
/// bytes that the new extent ends with.
struct TailExtentPlan {
    creator_namespace_id: NamespaceId,
    extents: Vec<LocatedExtent>,
    retained: usize,
    object: ExtentObject,
    length: u64,
    candidate: Vec<Bytes>,
}

fn tail_extent_plan<S: ?Sized>(
    content_writes: ContentWrites<'_, S>,
    mut location: ContentLocation,
    write: ExtentWrite<'_>,
    policy: CombinePolicy,
) -> Result<TailExtentPlan> {
    let newest = write.content_ref().clone();
    if newest.size_bytes == 0 {
        location.extents.clear();
    }
    let tail_creator_namespace_id = match &write {
        ExtentWrite::Tail { content, .. } => Some(&content.creator_namespace_id),
        ExtentWrite::InlineExtent { .. } => None,
    };
    let creator_namespace_id = location
        .creator_namespace_id
        .take()
        .or_else(|| tail_creator_namespace_id.cloned())
        .expect("a location that reads an inline extent reads the chain's layout row");
    // A namespace that didn't create the chain never combines the chain's
    // extents, so it never copies the creator's bytes into an object that
    // only its own layout lists.
    let created_here = creator_namespace_id == *content_writes.namespace_id;
    let own = |extent: &ContentExtent| created_here && is_own_extent(extent, &newest.content_id);
    let start = location.extents_length();
    // An inline extent is never combined as an existing extent. Its bytes start
    // the candidate.
    let inline_extent = location.take_inline_extent();
    let pieces_start = start + inline_extent.as_ref().map_or(0, |bytes| bytes.len() as u64);
    let mut candidate: Vec<Bytes> = inline_extent.into_iter().collect();
    if let ExtentWrite::Tail { content, pieces } = write {
        if content.pieces[0].offset == pieces_start {
            candidate.extend(pieces);
        } else {
            candidate.extend_from_slice(location.pieces());
        }
        // Validation can write pieces that are still in the WAL tail to an
        // object, and the location cuts the layout row at the first piece's
        // offset. The last own extent then takes back the bytes that the
        // layout row records for it, which are the pieces' bytes, and the
        // candidate skips them. The extent never takes more than the layout
        // row records, because the object's later bytes need not be the
        // chain's: a layout row can itself cut the extent, and the creator
        // can then append other bytes.
        if let Some(last) = location.extents.last_mut().filter(|last| own(&last.extent)) {
            let mut skip = location.last_extent_cut_bytes;
            if skip > newest.size_bytes - start {
                return Err(CoreError::NamespaceCorrupt(format!(
                    "content object `{}` extends past its newest reference",
                    last.object_key
                )));
            }
            last.extent.length += skip;
            candidate = candidate
                .into_iter()
                .filter_map(|piece| {
                    let skipped = loonfs_types::usize_from_u64(skip.min(piece.len() as u64));
                    skip -= skipped as u64;
                    (skipped < piece.len()).then(|| piece.slice(skipped..))
                })
                .collect();
        }
    }
    let extents = location.extents;
    // An assembly copies whole objects, so an extent that takes part of its
    // object can't be merged.
    let combinable = |extent: &ContentExtent| {
        takes_whole_object(extent)
            && (own(extent) || (created_here && policy == CombinePolicy::OwnAndSharedBaseExtents))
    };
    let tail_length = candidate.iter().map(|piece| piece.len() as u64).sum();
    let CombinePlan {
        retained,
        candidate_length,
    } = if policy == CombinePolicy::Nothing {
        CombinePlan {
            retained: extents.len(),
            candidate_length: tail_length,
        }
    } else {
        combine_plan(&extents, tail_length, own, combinable)
    };
    // A layout of zero bytes is one whole extent of length zero. Every other
    // write is a new span object with an ID of its own, so no other write,
    // in this namespace or another member of the pool, writes its key.
    let object = if newest.size_bytes == 0 {
        ExtentObject::Whole {}
    } else {
        ExtentObject::Span {
            object_id: SpanObjectId::generate(),
        }
    };
    Ok(TailExtentPlan {
        creator_namespace_id,
        extents,
        retained,
        object,
        length: candidate_length,
        candidate,
    })
}

/// Returns whether `extent` takes every byte of its object.
fn takes_whole_object(extent: &ContentExtent) -> bool {
    extent.offset == 0 && extent.length == extent.object_bytes
}

fn checksum_pieces(pieces: &[Bytes], algorithm: ChecksumAlgorithm) -> Checksum {
    let mut checksum = ChecksumDigest::new(algorithm);
    for piece in pieces {
        checksum.update(piece);
    }
    checksum.finish()
}

/// How a write combines the chain's newest extents with the tail's pieces.
///
/// `retained` counts the leading extents that the write keeps, and
/// `candidate_length` is the length of the extent that combines the rest.
struct CombinePlan {
    retained: usize,
    candidate_length: u64,
}

/// Returns which of `extents` a write keeps, and how long the extent is that
/// combines the newest combinable extents with `tail_length` bytes of tail
/// pieces.
///
/// `combinable` returns whether the write may merge an extent, and `own`
/// returns whether an extent stores the chain's own bytes. Two rules choose
/// the extents to merge (format spec, "Publishing a manifest"):
///
/// - The doubling rule merges the newest extent into the candidate while that
///   extent is combinable and at most twice the candidate's length.
/// - When more than [`MAX_LAYOUT_EXTENTS`] combinable extents after the last
///   extent that the write can't combine would remain, the cap keeps the
///   longest prefix of those extents, of fewer than [`MAX_LAYOUT_EXTENTS`],
///   in which each extent is at least as long as every extent after it and
///   the candidate together, and merges the rest.
fn combine_plan(
    extents: &[LocatedExtent],
    tail_length: u64,
    own: impl Fn(&ContentExtent) -> bool,
    combinable: impl Fn(&ContentExtent) -> bool,
) -> CombinePlan {
    let length = |located: &LocatedExtent| located.extent.length;
    let mut retained = extents.len();
    let mut candidate_length = tail_length;
    if tail_length == 0 {
        if let Some(last) = extents.last().filter(|last| own(&last.extent)) {
            retained -= 1;
            candidate_length = last.extent.length;
        }
    }
    for located in extents[..retained].iter().rev() {
        let extent = &located.extent;
        if !combinable(extent) || extent.length > 2 * candidate_length {
            break;
        }
        candidate_length += extent.length;
        retained -= 1;
    }
    // No write can merge an extent before the last one that it can't
    // combine, so the cap counts only the extents after that one.
    let run_start =
        retained - combinable_run(&extents[..retained], |located| combinable(&located.extent));
    if breaks_extent_cap(retained - run_start) {
        let mut after =
            extents[run_start..retained].iter().map(length).sum::<u64>() + candidate_length;
        let mut kept = run_start;
        // The prefix leaves room for the candidate under the cap.
        for located in extents[run_start..retained]
            .iter()
            .take(MAX_LAYOUT_EXTENTS - 1)
        {
            after -= located.extent.length;
            if located.extent.length < after {
                break;
            }
            kept += 1;
        }
        retained = kept;
        candidate_length = tail_length + extents[retained..].iter().map(length).sum::<u64>();
    }
    CombinePlan {
        retained,
        candidate_length,
    }
}

/// Returns how many of the last of `extents` `combinable` accepts, after the
/// last extent that it refuses.
fn combinable_run<T>(extents: &[T], combinable: impl Fn(&T) -> bool) -> usize {
    extents
        .iter()
        .rev()
        .take_while(|extent| combinable(extent))
        .count()
}

/// Returns whether a layout whose `combinable` last extents a write could
/// merge, and the extent that the write adds, passes [`MAX_LAYOUT_EXTENTS`].
fn breaks_extent_cap(combinable: usize) -> bool {
    combinable + 1 > MAX_LAYOUT_EXTENTS
}

async fn assembly_sources<S: ObjectStore + ?Sized>(
    store: &S,
    key: &str,
    extents: &[LocatedExtent],
    tail: &[Bytes],
) -> Result<(Vec<AssemblySource>, Checksum)> {
    let mut sources = Vec::with_capacity(extents.len());
    let mut expected = Checksum::compute(store.checksum_algorithm(), &[]);
    for located in extents {
        let source_key = &located.object_key;
        let corrupt = || {
            CoreError::NamespaceCorrupt(format!(
                "content object `{source_key}` does not hold its complete extent"
            ))
        };
        let stored = store
            .head(source_key)
            .await
            .map_err(|error| CoreError::store(source_key, &error))?
            .ok_or_else(corrupt)?;
        if located.extent.offset != 0 || stored.size_bytes != located.extent.length {
            return Err(corrupt());
        }
        let checksum = stored
            .checksum
            .clone()
            .filter(|checksum| checksum.algorithm() == store.checksum_algorithm())
            .ok_or_else(corrupt)?;
        if checksum != located.extent.object_checksum {
            return Err(CoreError::NamespaceCorrupt(format!(
                "content object `{source_key}` is stored with checksum `{}:{}`, not the `{}:{}` that its extent records",
                checksum.algorithm(),
                checksum.value(),
                located.extent.object_checksum.algorithm(),
                located.extent.object_checksum.value()
            )));
        }
        expected = expected
            .crc_combine(&checksum, stored.size_bytes)
            .ok_or_else(corrupt)?;
        sources.push(AssemblySource {
            key: source_key.clone(),
            range: None,
            checksum,
            metadata: stored,
        });
    }
    let expected = expected
        .crc_combine(
            &checksum_pieces(tail, expected.algorithm()),
            tail.iter().map(|piece| piece.len() as u64).sum(),
        )
        .ok_or_else(|| {
            CoreError::NamespaceCorrupt(format!("content object `{key}` has no combinable CRC"))
        })?;
    Ok((sources, expected))
}

#[cfg(test)]
mod tests;
