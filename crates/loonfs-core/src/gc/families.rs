//! The object families under a namespace's prefix that the namespace's
//! collection sweeps one key at a time.

use super::deletes::Counter;
use loonfs_objectstore::keys::{
    build_result_prefix, extensions_prefix, metadata_manifest_prefix, metadata_segment_prefix,
    wal_prefix,
};
use loonfs_objectstore::layout::{
    build_id_of, extension_segment_id_of, manifest_no_of, metadata_segment_id_of, wal_no_of,
};
use loonfs_objectstore::ListedObject;
use loonfs_types::format::wal::MAX_FENCE_BYTES;
use loonfs_types::{GcResponse, NamespaceId};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum CandidateFamily {
    Manifests,
    WalObjects,
    MetadataSegments,
    /// The segments of every extension, which the extensions prefix lists.
    ExtensionSegments,
    /// The build results, which no root protects, so a collection deletes
    /// each of them by its age. A key is a result's only when its name is a
    /// build ID.
    BuildResults,
}

impl CandidateFamily {
    pub(super) const ALL: [Self; 5] = [
        Self::Manifests,
        Self::WalObjects,
        Self::MetadataSegments,
        Self::ExtensionSegments,
        Self::BuildResults,
    ];

    /// Reports whether `key` is a key of this family, which it is only when
    /// it has the family's key shape and its number or ID is valid. A
    /// collection leaves every other key alone.
    pub(super) fn recognizes(self, key: &str) -> bool {
        match self {
            Self::Manifests => manifest_no_of(key).is_some(),
            Self::WalObjects => wal_no_of(key).is_some(),
            Self::MetadataSegments => metadata_segment_id_of(key).is_some(),
            Self::ExtensionSegments => extension_segment_id_of(key).is_some(),
            Self::BuildResults => build_id_of(key).is_some(),
        }
    }

    /// Reports whether a listed object of this family is a fence, which no
    /// collection deletes. A WAL object stored in [`MAX_FENCE_BYTES`] or
    /// fewer is a fence, because the encoder pads every commit object above that
    /// size.
    pub(super) fn is_fence(self, entry: &ListedObject) -> bool {
        self == Self::WalObjects && entry.size_bytes <= MAX_FENCE_BYTES as u64
    }

    /// Returns the report counter of the family's deleted objects.
    pub(super) fn deleted_counter(self) -> Counter<GcResponse> {
        match self {
            Self::Manifests => |report| &mut report.deleted.manifests,
            Self::WalObjects => |report| &mut report.deleted.wal_objects,
            Self::MetadataSegments => |report| &mut report.deleted.metadata_segments,
            Self::ExtensionSegments => |report| &mut report.deleted.extension_segments,
            Self::BuildResults => |report| &mut report.deleted.build_results,
        }
    }

    pub(super) fn prefix(self, namespace_id: &NamespaceId) -> String {
        match self {
            Self::Manifests => metadata_manifest_prefix(namespace_id),
            Self::WalObjects => wal_prefix(namespace_id),
            Self::MetadataSegments => metadata_segment_prefix(namespace_id),
            Self::ExtensionSegments => extensions_prefix(namespace_id),
            Self::BuildResults => build_result_prefix(namespace_id),
        }
    }
}
