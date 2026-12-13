//! Manifest load errors, classified as corruption versus store trouble.

use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::{ErrorCode, ManifestNo, NamespaceId};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ManifestLoadError {
    #[error("missing namespace manifest `{object_key}`")]
    MissingManifest { object_key: String },
    #[error("failed to read namespace manifest `{object_key}`: {message}")]
    ReadManifest {
        object_key: String,
        message: String,
        kind: loonfs_objectstore::ObjectStoreErrorKind,
    },
    #[error("namespace manifest codec error for `{object_key}`: {message}")]
    ManifestCodec { object_key: String, message: String },
    #[error(
        "namespace manifest namespace mismatch for `{object_key}`: expected `{expected}`, actual `{actual}`"
    )]
    ManifestNamespaceMismatch {
        object_key: String,
        expected: NamespaceId,
        actual: NamespaceId,
    },
    #[error(
        "namespace manifest number mismatch for `{object_key}`: expected `{expected}`, actual `{actual}`"
    )]
    ManifestNoMismatch {
        object_key: String,
        expected: ManifestNo,
        actual: ManifestNo,
    },
    #[error(
        "{reference_name} records manifest `{manifest_no}` field `{field}` as `{referenced}`, but the manifest carries `{actual}`"
    )]
    ManifestReferenceMismatch {
        reference_name: String,
        manifest_no: ManifestNo,
        field: &'static str,
        referenced: String,
        actual: String,
    },
    #[error("namespace manifest `{object_key}` is missing row family `{family:?}`")]
    MissingRowFamily {
        object_key: String,
        family: MetadataRowFamily,
    },
    #[error("namespace manifest `{object_key}` repeats row family `{family:?}`")]
    DuplicateRowFamily {
        object_key: String,
        family: MetadataRowFamily,
    },
    #[error("namespace manifest `{object_key}` has invalid runs: {message}")]
    RunManifestMismatch { object_key: String, message: String },
    #[error("missing metadata segment `{object_key}`")]
    MissingSegment { object_key: String },
    #[error("failed to read metadata segment `{object_key}`: {message}")]
    ReadSegment {
        object_key: String,
        message: String,
        kind: loonfs_objectstore::ObjectStoreErrorKind,
    },
    #[error("metadata segment codec error for `{object_key}`: {message}")]
    SegmentCodec { object_key: String, message: String },
    #[error("metadata segment descriptor mismatch for `{object_key}`: {message}")]
    SegmentDescriptorMismatch { object_key: String, message: String },
    #[error(
        "metadata segment checksum mismatch for `{object_key}`: expected `{expected}`, actual `{actual}`"
    )]
    SegmentChecksumMismatch {
        object_key: String,
        expected: String,
        actual: String,
    },
    #[error(
        "metadata row kind mismatch for `{object_key}` family `{family:?}`: found `{row_kind}`"
    )]
    SegmentRowKindMismatch {
        object_key: String,
        family: MetadataRowFamily,
        row_kind: String,
    },
    #[error(
        "namespace manifest `{object_key}` has duplicate revision rows in `{family:?}` for key `{row_key}`"
    )]
    DuplicateRevisionRow {
        object_key: String,
        family: MetadataRowFamily,
        row_key: String,
    },
}

impl ManifestLoadError {
    pub fn code(&self) -> ErrorCode {
        match self {
            Self::ReadManifest { kind, .. } | Self::ReadSegment { kind, .. } => {
                crate::error::classify_store_failure(*kind)
            }
            Self::MissingManifest { .. }
            | Self::ManifestCodec { .. }
            | Self::ManifestNamespaceMismatch { .. }
            | Self::ManifestNoMismatch { .. }
            | Self::ManifestReferenceMismatch { .. }
            | Self::MissingRowFamily { .. }
            | Self::DuplicateRowFamily { .. }
            | Self::RunManifestMismatch { .. }
            | Self::MissingSegment { .. }
            | Self::SegmentCodec { .. }
            | Self::SegmentDescriptorMismatch { .. }
            | Self::SegmentChecksumMismatch { .. }
            | Self::SegmentRowKindMismatch { .. }
            | Self::DuplicateRevisionRow { .. } => ErrorCode::NamespaceCorrupt,
        }
    }
}
