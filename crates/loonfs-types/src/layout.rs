//! Ordered immutable objects that store a content chain.

use crate::wal::MAX_WAL_INLINE_CONTENT_BYTES;
use crate::{u64_from_usize, Checksum, ContentId, NamespaceId, SpanObjectId};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Selects an object under a chain's own key.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtentObject {
    /// The object at the chain's own key.
    ///
    /// The braces make serde reject a stray field, which a unit variant would
    /// accept and discard.
    Whole {},
    /// A span object, whose key is the chain's key followed by the object's
    /// own random ID.
    Span {
        /// The object's random ID, which the end of its key spells.
        object_id: SpanObjectId,
    },
}

/// One run of chain bytes stored in an immutable object under the pool's
/// prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentExtent {
    /// Chain whose key contains the object.
    pub content_id: ContentId,
    /// Object under the chain's key.
    pub object: ExtentObject,
    /// Length of the object in bytes.
    pub object_bytes: u64,
    /// The full-object checksum that the store keeps for the object, in the
    /// store's algorithm. Every extent that points into one object records
    /// the same value, so a read of the whole object can be checked against
    /// it. See [metadata rows](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
    pub object_checksum: Checksum,
    /// Offset of the first byte in the object.
    pub offset: u64,
    /// Number of bytes taken from the object.
    pub length: u64,
}

/// Objects in order from the first byte of a chain, the bytes after them
/// that are in the chain's bytes rows, and the namespace that created the
/// chain.
///
/// See [metadata rows](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a6-metadata-rows-and-row-keys).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContentLayout {
    /// The namespace whose commit started the chain, which is the only
    /// namespace that extends the chain in place. Every layout of one chain
    /// records the same creator.
    pub creator_namespace_id: NamespaceId,
    /// Consecutive runs of chain bytes stored in objects.
    pub extents: Vec<ContentExtent>,
    /// The number of bytes at the end of the layout, after the extents, that
    /// are in the chain's own bytes rows at the same offsets in the chain.
    /// It's 0 when the extents cover the whole layout.
    pub rows_bytes: u64,
}

/// A layout that cannot describe the expected chain size.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("invalid content layout: {reason}")]
#[non_exhaustive]
pub struct ContentLayoutError {
    /// Format rule violated by the layout.
    pub reason: &'static str,
}

impl ContentLayout {
    /// Returns the total length of the layout: the extents' lengths plus
    /// `rows_bytes`.
    pub fn size_bytes(&self) -> u64 {
        self.extents_bytes().saturating_add(self.rows_bytes)
    }

    /// Returns the total length of the extents, which is the chain offset
    /// where the bytes in rows start.
    pub fn extents_bytes(&self) -> u64 {
        // A decoded layout that `validate` hasn't checked yet can overflow.
        // The sum saturates there, so that `validate` rejects the layout.
        self.extents
            .iter()
            .fold(0, |length, extent| length.saturating_add(extent.length))
    }

    /// Checks coverage, object bounds, and the bound on `rows_bytes`. The
    /// creator and each content ID are valid by construction, because their
    /// types parse every value.
    pub fn validate(&self, size_bytes: u64) -> Result<(), ContentLayoutError> {
        let invalid = |reason| ContentLayoutError { reason };
        if self.rows_bytes > u64_from_usize(MAX_WAL_INLINE_CONTENT_BYTES) {
            return Err(invalid(
                "`rows_bytes` exceeds `MAX_WAL_INLINE_CONTENT_BYTES`",
            ));
        }
        if size_bytes == 0
            && (self.rows_bytes != 0
                || !matches!(
                    self.extents.as_slice(),
                    [ContentExtent {
                        object: ExtentObject::Whole {},
                        object_bytes: 0,
                        offset: 0,
                        length: 0,
                        ..
                    }]
                ))
        {
            return Err(invalid(
                "zero bytes require one empty whole object, taken from offset 0, and no rows",
            ));
        }
        let mut length = self.rows_bytes;
        for extent in &self.extents {
            if size_bytes > 0 && extent.length == 0 {
                return Err(invalid("extent lengths must be positive"));
            }
            let object_end = extent
                .offset
                .checked_add(extent.length)
                .ok_or_else(|| invalid("extent object range overflows"))?;
            if object_end > extent.object_bytes {
                return Err(invalid("extent range must fit within its object"));
            }
            length = length
                .checked_add(extent.length)
                .ok_or_else(|| invalid("layout length overflows"))?;
        }
        if length != size_bytes {
            return Err(invalid(
                "extent lengths plus `rows_bytes` must equal the chain size",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn span_object() -> ExtentObject {
        ExtentObject::Span {
            object_id: SpanObjectId::generate(),
        }
    }

    #[test]
    fn layouts_cover_the_chain_and_validate_empty_whole_and_span_extents() {
        let whole = ContentExtent {
            content_id: ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff").expect("content"),
            object: ExtentObject::Whole {},
            object_bytes: 10,
            object_checksum: Checksum::crc64nvme(b"0123456789"),
            offset: 0,
            length: 10,
        };
        let span = ContentExtent {
            object: span_object(),
            object_bytes: 5,
            length: 5,
            ..whole.clone()
        };
        let creator = NamespaceId::parse("creator").expect("namespace");
        let layout = ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![whole.clone(), span.clone()],
        };
        assert_eq!(layout.size_bytes(), 15);
        assert!(layout.validate(15).is_ok());
        layout
            .validate(14)
            .expect_err("a size below the layout length should be rejected");
        layout
            .validate(16)
            .expect_err("a size above the layout length should be rejected");
        ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![],
        }
        .validate(0)
        .expect_err("an empty layout should be rejected");
        assert!(ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![ContentExtent {
                object_bytes: 0,
                length: 0,
                ..whole.clone()
            }]
        }
        .validate(0)
        .is_ok());
        ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![ContentExtent {
                object_bytes: 9,
                offset: 5,
                length: 0,
                ..whole.clone()
            }],
        }
        .validate(0)
        .expect_err("a zero-byte layout should list an empty whole object from offset 0");
        for (object, object_bytes, length, size_bytes) in [
            (span_object(), 0, 0, 0),
            (span_object(), 5, 6, 6),
            (ExtentObject::Whole {}, 5, 6, 6),
            (ExtentObject::Whole {}, 0, 0, 1),
        ] {
            ContentLayout {
                creator_namespace_id: creator.clone(),
                rows_bytes: 0,
                extents: vec![ContentExtent {
                    object,
                    object_bytes,
                    length,
                    ..whole.clone()
                }],
            }
            .validate(size_bytes)
            .expect_err("an extent whose length does not fit its object should be rejected");
        }
        assert!(ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![ContentExtent {
                length: 3,
                ..span.clone()
            }]
        }
        .validate(3)
        .is_ok());
        ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![ContentExtent {
                offset: 4,
                length: 2,
                ..span.clone()
            }],
        }
        .validate(2)
        .expect_err("a first extent that does not start at offset 0 should be rejected");
        assert!(ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![ContentExtent {
                offset: 1,
                length: 2,
                ..span
            }]
        }
        .validate(2)
        .is_ok());
        ContentLayout {
            creator_namespace_id: creator.clone(),
            rows_bytes: 0,
            extents: vec![
                ContentExtent {
                    object_bytes: u64::MAX,
                    length: u64::MAX,
                    ..whole.clone()
                },
                whole,
            ],
        }
        .validate(9)
        .expect_err("an overflowing layout should be rejected");
    }

    #[test]
    fn a_layout_can_end_in_rows_up_to_the_inline_piece_bound() {
        let whole = ContentExtent {
            content_id: ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff").expect("content"),
            object: ExtentObject::Whole {},
            object_bytes: 10,
            object_checksum: Checksum::crc64nvme(b"0123456789"),
            offset: 0,
            length: 10,
        };
        let layout = |extents: Vec<ContentExtent>, rows_bytes| ContentLayout {
            creator_namespace_id: NamespaceId::parse("creator").expect("namespace"),
            extents,
            rows_bytes,
        };
        let max_rows_bytes = u64_from_usize(MAX_WAL_INLINE_CONTENT_BYTES);

        let rows_alone = layout(vec![], 900);
        assert_eq!(rows_alone.extents_bytes(), 0);
        assert_eq!(rows_alone.size_bytes(), 900);
        rows_alone.validate(900).expect("a layout of rows alone");

        let extents_then_rows = layout(vec![whole.clone()], 2_048);
        assert_eq!(extents_then_rows.extents_bytes(), 10);
        assert_eq!(extents_then_rows.size_bytes(), 2_058);
        extents_then_rows
            .validate(2_058)
            .expect("an object extent followed by rows");
        layout(vec![], max_rows_bytes)
            .validate(max_rows_bytes)
            .expect("rows at the bound");

        for (layout, size_bytes, reason) in [
            (
                layout(vec![], max_rows_bytes + 1),
                max_rows_bytes + 1,
                "rows over the bound",
            ),
            (
                layout(
                    vec![ContentExtent {
                        object_bytes: 0,
                        length: 0,
                        ..whole.clone()
                    }],
                    5,
                ),
                0,
                "a zero-byte layout with rows",
            ),
            (layout(vec![], 5), 0, "a zero-byte layout of rows alone"),
            (
                layout(vec![whole.clone()], 5),
                14,
                "a size below the extents plus rows",
            ),
            (
                layout(vec![whole], 5),
                16,
                "a size above the extents plus rows",
            ),
        ] {
            std::assert_matches!(
                layout.validate(size_bytes),
                Err(ContentLayoutError { .. }),
                "{reason} should be rejected"
            );
        }
    }

    /// Checks that an extent of `u64::MAX` bytes and one byte in rows fails
    /// as an overflow, even though `size_bytes` saturates to `u64::MAX`.
    #[test]
    fn a_layout_whose_extents_and_rows_overflow_is_rejected_as_an_overflow() {
        let layout = ContentLayout {
            creator_namespace_id: NamespaceId::parse("creator").expect("namespace"),
            extents: vec![ContentExtent {
                content_id: ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff").expect("content"),
                object: ExtentObject::Whole {},
                object_bytes: u64::MAX,
                object_checksum: Checksum::crc64nvme(b""),
                offset: 0,
                length: u64::MAX,
            }],
            rows_bytes: 1,
        };
        assert_eq!(layout.size_bytes(), u64::MAX);
        assert_eq!(
            layout.validate(u64::MAX).expect_err("overflow").reason,
            "layout length overflows"
        );
    }
}
