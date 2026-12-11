//! The requests that reads, restores, forks and folds send for inline
//! extent blocks. A layout row records its block's stored length and
//! checksum, a lookup of the row returns where the block is, and only a read
//! of the inline extent's bytes loads the block.

use super::*;
use crate::cache::MetadataSegmentCache;
use crate::segment::index_block_load::{
    load_segment_index_for_compaction, segment_object_bytes, MAX_WHOLE_SEGMENT_LOAD_BYTES,
};
use loonfs_objectstore::ByteRange;
use loonfs_test_support::stores::RecordedOperation;
use loonfs_types::format::segment_blocks::BlockHandle;

/// Returns `length` bytes that don't compress, from `seed`.
fn noise(seed: u64, length: usize) -> Vec<u8> {
    let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

/// Returns the layout segments of the namespace's current manifest, newest
/// run first.
async fn layout_segments(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
) -> Vec<MetadataSegmentRef> {
    let current = crate::test_support::namespace_store(store.inner(), namespace_id)
        .load_current_manifest()
        .await
        .expect("the current manifest");
    runs_newest_first(current.payload())
        .iter()
        .flat_map(|run| group_run_descriptors(run, LAYOUTS).cloned())
        .collect()
}

/// Returns the handle of the inline extent block of the layout row of
/// `file`'s chain in `segment`.
async fn block_of(
    store: &RecordingStore<LocalFsStore>,
    segment: &MetadataSegmentRef,
    file: &InlineFile,
) -> BlockHandle {
    crate::test_support::segment_rows_with_inline_extents(store.inner(), segment)
        .await
        .into_iter()
        .find(|read| {
            matches!(&read.row, MetadataRow::ContentLayout(row)
                if row.content_id == file.content_ref.content_id)
        })
        .and_then(|read| read.handle)
        .expect("the chain's inline extent block")
}

fn range_of(handle: &BlockHandle) -> ByteRange {
    ByteRange {
        start_inclusive: handle.offset,
        end_exclusive: handle.offset + u64::from(handle.stored_bytes),
    }
}

/// Returns the ranges of the GETs that `store` recorded of `segment`'s
/// object, or the whole object's range for a GET without one.
fn segment_gets(
    store: &RecordingStore<LocalFsStore>,
    segment: &MetadataSegmentRef,
) -> Vec<ByteRange> {
    let key = metadata_segment_object_key(segment);
    store
        .snapshot()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::Get {
                key: read, range, ..
            } if read == key => Some(range.unwrap_or(ByteRange {
                start_inclusive: 0,
                end_exclusive: segment_object_bytes(segment),
            })),
            _ => None,
        })
        .collect()
}

/// Returns the GETs of `segment` that read only bytes of its inline extent
/// blocks.
async fn inline_extent_block_gets(
    store: &RecordingStore<LocalFsStore>,
    segment: &MetadataSegmentRef,
) -> Vec<ByteRange> {
    let (index, _) = load_segment_index_for_compaction(store.inner(), segment)
        .await
        .expect("index");
    let start = index[0]
        .inline_extents_offset
        .expect("an inline extents offset");
    let end = segment
        .extent_filter_block
        .expect("an extent filter")
        .offset;
    segment_gets(store, segment)
        .into_iter()
        .filter(|range| start <= range.start_inclusive && range.end_exclusive <= end)
        .collect()
}

/// Returns a reader of `file`'s namespace with a segment cache of its own
/// that keeps every block, so the reader starts cold.
fn cold_reader(
    file: &InlineFile,
) -> crate::NamespaceReaderEngine<Arc<RecordingStore<LocalFsStore>>> {
    NamespaceEngine::reader(crate::NamespaceStore {
        segment_cache: Arc::new(MetadataSegmentCache::unshared(usize::MAX)),
        ..crate::test_support::namespace_store(Arc::clone(&file.store), &file.namespace_id)
    })
}

/// Returns a commit engine of `namespace` with a segment cache that keeps
/// every block, which replaces the namespace's engine.
async fn caching_engine(namespace: &mut Namespace) {
    let mut engine = NamespaceCommitEngine::new(
        crate::NamespaceStore {
            segment_cache: Arc::new(MetadataSegmentCache::unshared(usize::MAX)),
            ..crate::test_support::namespace_store(
                Arc::clone(&namespace.store),
                &namespace.namespace_id(),
            )
        },
        namespace.context.writer_id.clone(),
    );
    engine.load_position_alone().await.expect("acquire writer");
    namespace.engine = engine;
}

/// Puts each of `files` in a commit of its own, folds them, and returns the
/// files at their current revisions.
async fn put_and_fold(namespace: &mut Namespace, files: &[(String, Vec<u8>)]) -> Vec<InlineFile> {
    for (path, bytes) in files {
        namespace
            .put(&format!("put-{}", &path[1..]), &[(path, bytes)])
            .await;
    }
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let mut folded = Vec::new();
    for (path, bytes) in files {
        folded.push(namespace.file(path, bytes).await);
    }
    folded
}

/// Returns five files of 60 KiB that don't compress, whose layout rows and
/// inline extent blocks make one layouts segment larger than a segment
/// that a read fetches whole.
fn large_files(prefix: &str, seed: u64) -> Vec<(String, Vec<u8>)> {
    (0..5)
        .map(|file| (format!("/{prefix}-{file}"), noise(seed + file, 60 * KIB)))
        .collect()
}

/// Checks the requests of cold lookups in a layouts segment larger than a
/// segment that LoonFS fetches whole. A lookup of the chain's head sends no
/// GET of an inline extent block, and a read of the file sends the GET of
/// the data block that has the layout row and then one GET of exactly the
/// row's inline extent block.
#[tokio::test]
async fn a_cold_read_fetches_the_layout_rows_data_block_and_then_exactly_its_inline_extent_block() {
    let mut namespace = Namespace::new().await;
    let files = put_and_fold(&mut namespace, &large_files("large", 1)).await;
    let [segment] = <[MetadataSegmentRef; 1]>::try_from(
        layout_segments(&namespace.store, &namespace.namespace_id()).await,
    )
    .expect("one layouts segment");
    assert!(segment_object_bytes(&segment) > MAX_WHOLE_SEGMENT_LOAD_BYTES);
    let file = &files[2];
    let block = block_of(&namespace.store, &segment, file).await;

    let cold = crate::NamespaceStore {
        segment_cache: Arc::new(MetadataSegmentCache::unshared(usize::MAX)),
        ..crate::test_support::namespace_store(Arc::clone(&file.store), &file.namespace_id)
    };
    let view = cold.load_current_metadata_view().await.expect("view");
    namespace.store.reset();
    let head = view
        .metadata_view()
        .content_head(&file.content_ref.content_id)
        .await
        .expect("head lookup")
        .expect("a head");
    assert_eq!(head.size_bytes, file.bytes.len() as u64);
    assert_eq!(
        inline_extent_block_gets(&namespace.store, &segment).await,
        Vec::new(),
        "a head lookup reads no inline extent block"
    );

    let reader = cold_reader(file);
    let context = file.context().await;
    namespace.store.reset();
    let read = reader
        .read_file(&file.path, &context, None)
        .await
        .expect("read");
    assert_eq!(read.bytes, file.bytes);
    let (index, _) = load_segment_index_for_compaction(namespace.store.inner(), &segment)
        .await
        .expect("index");
    let gets = segment_gets(&namespace.store, &segment);
    let data_block = gets
        .iter()
        .position(|range| *range == range_of(&index[0].block))
        .expect("a GET of the data block");
    let inline_extent_block = gets
        .iter()
        .position(|range| *range == range_of(&block))
        .expect("a GET of the inline extent block");
    assert!(data_block < inline_extent_block, "{gets:?}");
    assert_eq!(
        inline_extent_block_gets(&namespace.store, &segment).await,
        [range_of(&block)],
        "one GET of exactly the row's block"
    );
}

/// Checks that a cold read of a small file in a layouts segment that LoonFS
/// fetches whole sends one GET of the segment, which also brings the row's
/// inline extent block.
#[tokio::test]
async fn a_cold_read_in_a_segment_fetched_whole_sends_one_get() {
    let file = folded_inline_file(b"a small file in a small segment").await;
    let [segment] =
        <[MetadataSegmentRef; 1]>::try_from(layout_segments(&file.store, &file.namespace_id).await)
            .expect("one layouts segment");
    assert!(segment_object_bytes(&segment) <= MAX_WHOLE_SEGMENT_LOAD_BYTES);
    let reader = cold_reader(&file);
    let context = file.context().await;
    file.store.reset();
    let read = reader
        .read_file(&file.path, &context, None)
        .await
        .expect("read");
    assert_eq!(read.bytes, file.bytes);
    assert_eq!(
        segment_gets(&file.store, &segment),
        [ByteRange {
            start_inclusive: 0,
            end_exclusive: segment_object_bytes(&segment),
        }]
    );
}

/// Checks that a read of a chain whose greatest layout row is in a newer
/// run reads that row's inline extent block, and no block of the chain's
/// older row in an older run. Both runs' layouts segments are larger than a
/// segment that LoonFS fetches whole.
#[tokio::test]
async fn an_older_layout_row_in_an_older_run_costs_no_block_read() {
    let mut namespace = Namespace::new().await;
    let mut first = large_files("first", 1);
    first[0].1.truncate(30 * KIB);
    put_and_fold(&mut namespace, &first).await;
    let appended = noise(100, 20 * KIB);
    namespace.append("append", &first[0].0, &appended).await;
    for (path, bytes) in large_files("second", 10).iter().skip(1) {
        namespace
            .put(&format!("put-{}", &path[1..]), &[(path, bytes)])
            .await;
    }
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let file = namespace
        .file(&first[0].0, &[first[0].1.as_slice(), &appended].concat())
        .await;
    let [newer, older] = <[MetadataSegmentRef; 2]>::try_from(
        layout_segments(&namespace.store, &namespace.namespace_id()).await,
    )
    .expect("two layouts segments");
    for segment in [&newer, &older] {
        assert!(segment_object_bytes(segment) > MAX_WHOLE_SEGMENT_LOAD_BYTES);
    }
    let block = block_of(&namespace.store, &newer, &file).await;

    let reader = cold_reader(&file);
    let context = file.context().await;
    namespace.store.reset();
    let read = reader
        .read_file(&file.path, &context, None)
        .await
        .expect("read");
    assert_eq!(read.bytes, file.bytes);
    assert_eq!(
        inline_extent_block_gets(&namespace.store, &newer).await,
        [range_of(&block)]
    );
    assert_eq!(
        inline_extent_block_gets(&namespace.store, &older).await,
        Vec::new()
    );
}

/// Checks that a restore of a revision whose bytes end inside the object
/// extents of the chain's greatest layout reads no inline extent block, and
/// that a restore of the newest revision, which ends in the inline extent,
/// reads the block.
#[tokio::test]
async fn a_restore_that_ends_inside_the_object_extents_reads_no_block() {
    let bytes = b"an object extent and then an inline extent";
    let (file, layout) = split_file(bytes, 13).await;
    assert_eq!(layout.extents_bytes(), 13);
    // The newest run has the chain's greatest layout row.
    let segment = layout_segments(&file.store, &file.namespace_id)
        .await
        .remove(0);
    let block = block_of(&file.store, &segment, &file).await;
    for (commit_id, revision_no, reads_block) in [("restore-1", 1, false), ("restore-2", 2, true)] {
        let mut engine = file.commit_engine().await;
        file.store.reset();
        publish(
            &mut engine,
            &crate::test_support::writer_at("writer", 1_000),
            request(commit_id, vec![restore(&file.path, revision_no)]),
        )
        .await
        .expect(commit_id);
        assert_eq!(
            segment_gets(&file.store, &segment).contains(&range_of(&block)),
            reads_block,
            "{commit_id}: {:?}",
            segment_gets(&file.store, &segment)
        );
    }
}

/// Checks that a fork reads an inherited file's inline extent block from
/// the source's segment, under the source's prefix.
#[tokio::test]
async fn a_fork_reads_an_inline_extent_block_from_a_segment_under_its_sources_prefix() {
    let file = folded_inline_file(b"rows that a fork inherits").await;
    let [segment] =
        <[MetadataSegmentRef; 1]>::try_from(layout_segments(&file.store, &file.namespace_id).await)
            .expect("one layouts segment");
    assert_eq!(segment.owner_namespace_id, file.namespace_id);
    let block = block_of(&file.store, &segment, &file).await;
    let target = NamespaceId::parse("inline-fork").expect("fork id");
    file.fork(&target).await;
    let fork = InlineFile {
        namespace_id: target,
        ..file.at_revision(file.revision_no.0, &file.bytes)
    };
    let context = fork.context().await;
    fork.store.reset();
    let read = fork
        .engine()
        .read_file(&fork.path, &context, None)
        .await
        .expect("read");
    assert_eq!(read.bytes, fork.bytes);
    assert!(
        segment_gets(&fork.store, &segment).contains(&range_of(&block)),
        "{:?}",
        fork.store.snapshot()
    );
}

/// Checks that a fold of an append to a chain in an inline extent finds the
/// inline extent's bytes in the segment cache, where the fold that wrote
/// them inserted every block of its segment, and sends no GET of that
/// segment.
#[tokio::test]
async fn a_folds_next_fold_finds_the_inline_extent_in_the_cache() {
    let mut namespace = Namespace::new().await;
    caching_engine(&mut namespace).await;
    let first = noise(1, 2 * KIB);
    namespace.put("put", &[("/f", &first)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let [segment] = <[MetadataSegmentRef; 1]>::try_from(
        layout_segments(&namespace.store, &namespace.namespace_id()).await,
    )
    .expect("one layouts segment");
    let appended = noise(2, KIB);
    namespace.append("append", "/f", &appended).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    assert_eq!(segment_gets(&namespace.store, &segment), Vec::new());
    let file = namespace
        .file("/f", &[first.as_slice(), &appended].concat())
        .await;
    let layout = file.greatest_layout().await;
    assert_eq!(layout.inline_extent_bytes, file.bytes.len() as u64);
    file.assert_reads(&[(0, file.bytes.len() as u64)]).await;
}
