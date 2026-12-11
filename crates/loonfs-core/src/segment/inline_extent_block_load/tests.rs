//! Checks of a segment's index against the segment's descriptor, which
//! every index passes before the memo records it or a reader uses it.

use super::super::block_memo::SessionBlockMemo;
use super::super::cache::{MetadataSegmentCache, SegmentBlockKind};
use super::super::index_block_load::{load_segment_index, segment_block_cache_key};
use crate::manifest::error::ManifestLoadError;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_types::format::manifest::{
    ContentLayoutRecord, InodeRecord, MetadataRow, MetadataRowFamily, MetadataSegmentRef,
};
use loonfs_types::format::segment_blocks::SegmentBlocksBuilder;
use loonfs_types::{
    ActorId, Checksum, CommitId, CommitSeq, ContentExtent, ContentId, ContentLayout, ExtentObject,
    InodeId, InodeKind, NamespaceId,
};
use std::assert_matches;
use tempfile::tempdir;

fn layout_row(namespace_id: &NamespaceId) -> MetadataRow {
    let content_id = ContentId::generate();
    MetadataRow::ContentLayout(ContentLayoutRecord {
        content_id: content_id.clone(),
        committed_seq: CommitSeq(1),
        size_bytes: 4,
        layout: ContentLayout {
            creator_namespace_id: namespace_id.clone(),
            inline_extent_bytes: 0,
            extents: vec![ContentExtent {
                content_id,
                object: ExtentObject::Whole {},
                object_bytes: 4,
                object_checksum: Checksum::crc64nvme(b"four"),
                offset: 0,
                length: 4,
            }],
        },
        inline_extent_block: None,
    })
}

fn inode_row() -> MetadataRow {
    MetadataRow::Inode(InodeRecord {
        inode_id: InodeId(2),
        inode_kind: InodeKind::File,
        committed_seq: CommitSeq(1),
        commit_id: CommitId::generate(),
        committed_by: ActorId::loonfs(),
        committed_at_ms: 1_000,
    })
}

/// Writes a segment of `family` whose one row is `row`, built by `builder`,
/// and returns its descriptor.
async fn write_segment(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    family: MetadataRowFamily,
    mut builder: SegmentBlocksBuilder,
    row: &MetadataRow,
) -> MetadataSegmentRef {
    let key = row.row_key_for_family(family);
    builder
        .push(&key, &row.filter_key_for_family(family), row)
        .expect("push the row");
    crate::test_support::namespace_store(store, namespace_id)
        .write_manifest_segment(family, builder.build().expect("build the segment"))
        .await
        .expect("write the segment")
}

/// Checks that the index of a `content_layouts` segment that doesn't record
/// where its inline extent blocks start, and the index of another family's
/// segment that does, fail the load, and that the load, which fetched the
/// small segment whole, leaves nothing in the memo or the block cache. A
/// `content_layouts` segment whose index records the offsets loads, and the
/// load keeps its blocks.
#[tokio::test]
async fn an_index_that_disagrees_with_its_segments_family_is_not_kept() {
    let directory = tempdir().expect("tempdir");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("index-checks").expect("namespace id");
    let layouts = MetadataRowFamily::ContentLayouts;
    let cases = [
        (
            "a layouts segment without offsets",
            layouts,
            SegmentBlocksBuilder::default().with_extent_filter(),
            layout_row(&namespace_id),
            false,
        ),
        (
            "an inodes segment with offsets",
            MetadataRowFamily::Inodes,
            SegmentBlocksBuilder::default().with_inline_extent_blocks(),
            inode_row(),
            false,
        ),
        (
            "a layouts segment with offsets",
            layouts,
            SegmentBlocksBuilder::default()
                .with_inline_extent_blocks()
                .with_extent_filter(),
            layout_row(&namespace_id),
            true,
        ),
    ];
    for (case, family, builder, row, loads) in cases {
        let descriptor = write_segment(&store, &namespace_id, family, builder, &row).await;
        let cache = MetadataSegmentCache::unshared(usize::MAX);
        let memo = SessionBlockMemo::default();
        let loaded = load_segment_index(&store, Some(&cache), &memo, &descriptor).await;
        let index_key = segment_block_cache_key(
            &descriptor,
            SegmentBlockKind::Index,
            descriptor.index_block.offset,
        );
        if loads {
            loaded.expect(case);
            assert!(cache.stats().inserts > 0, "{case}");
            assert!(memo.get(&index_key).is_some(), "{case}");
        } else {
            assert_matches!(
                loaded,
                Err(ManifestLoadError::SegmentDescriptorMismatch { .. }),
                "{case}"
            );
            assert_eq!(cache.stats().inserts, 0, "{case}");
            assert_eq!(cache.stats().cached_decoded_bytes, 0, "{case}");
            assert!(memo.get(&index_key).is_none(), "{case}");
        }
    }
}

/// Checks that the index of a `content_layouts` segment whose last inline
/// extents offset is past the extent filter fails the load, both when the
/// load fetches the index and when the block cache returns it. The segment
/// is written once, and its descriptor's extent filter is moved one byte
/// down, so the index is the same and only the descriptor disagrees.
#[tokio::test]
async fn an_index_whose_blocks_start_past_the_extent_filter_fails_from_a_fetch_and_a_cache_hit() {
    let directory = tempdir().expect("tempdir");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("index-checks").expect("namespace id");
    let descriptor = write_segment(
        &store,
        &namespace_id,
        MetadataRowFamily::ContentLayouts,
        SegmentBlocksBuilder::default()
            .with_inline_extent_blocks()
            .with_extent_filter(),
        &layout_row(&namespace_id),
    )
    .await;
    let mut moved = descriptor.clone();
    moved
        .extent_filter_block
        .as_mut()
        .expect("an extent filter")
        .offset -= 1;
    let past_the_extent_filter = |loaded: Result<_, ManifestLoadError>, case: &str| {
        assert_matches!(
            loaded,
            Err(ManifestLoadError::SegmentDescriptorMismatch { message, .. })
                if message.contains("past the extent filter"),
            "{case}"
        );
    };

    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let memo = SessionBlockMemo::default();
    past_the_extent_filter(
        load_segment_index(&store, Some(&cache), &memo, &moved).await,
        "a fetch",
    );
    assert_eq!(cache.stats().inserts, 0);

    load_segment_index(
        &store,
        Some(&cache),
        &SessionBlockMemo::default(),
        &descriptor,
    )
    .await
    .expect("the written descriptor loads");
    let hits = cache.stats().hits;
    let memo = SessionBlockMemo::default();
    past_the_extent_filter(
        load_segment_index(&store, Some(&cache), &memo, &moved).await,
        "a cache hit",
    );
    assert_eq!(
        cache.stats().hits,
        hits + 1,
        "the index came from the cache"
    );
    let index_key =
        segment_block_cache_key(&moved, SegmentBlockKind::Index, moved.index_block.offset);
    assert!(memo.get(&index_key).is_none());
}
