//! Immutable extent writes, reads, downloads, and collection.
//!
//! These tests' subject is the objects that a fold writes, so every fold in
//! them runs with an inline threshold of 0.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::storage::content::DurableContentValidationError;
use crate::storage::content_location::{extent_object_key, ContentLocation, LayoutLookup};
use crate::storage::tail_content::{
    assemble_tail_content, write_tail_content, CombinePolicy, ContentWrites,
};
use crate::test_support::WriterAt;
use crate::ObjectRange;
use loonfs_objectstore::keys::{content_blob, content_span};
use loonfs_test_support::stores::MetadataMapStore;
use loonfs_types::format::manifest::ContentLayoutRecord;
use loonfs_types::{Checksum, ExtentObject, SpanObjectId};
use std::assert_matches;

async fn layout(
    store: &RecordingStore<LocalFsStore>,
    reference: &ContentRef,
) -> ContentLayoutRecord {
    crate::test_support::namespace_store(store, &namespace_id())
        .load_current_metadata_view()
        .await
        .expect("view")
        .metadata_view()
        .content_layout(&reference.content_id)
        .await
        .expect("layout lookup")
        .expect("layout")
}

/// Looks up one layout row, so that a test reads a chain through that row.
struct Layout<'a>(&'a ContentLayoutRecord);

#[async_trait::async_trait]
impl LayoutLookup for Layout<'_> {
    async fn content_layout(
        &self,
        _: &ContentId,
    ) -> crate::error::Result<Option<crate::storage::content_location::LocatedContentLayout>> {
        Ok(Some(
            crate::storage::content_location::LocatedContentLayout::unlocated(self.0.clone()),
        ))
    }

    /// The one layout row has no basis of its own.
    async fn basis_content_layout(
        &self,
        _: &ContentId,
    ) -> crate::error::Result<Option<ContentLayoutRecord>> {
        Ok(None)
    }

    /// Every fold in these tests runs with an inline threshold of 0, so no
    /// layout row has an inline extent.
    async fn load_inline_extent_block(
        &self,
        _: &crate::segment::inline_extent_block_load::InlineExtentBlockLocation,
    ) -> crate::error::Result<bytes::Bytes> {
        panic!("a layout row without an inline extent has no inline extent block")
    }
}

/// Returns the key of the span object that stores a chain's bytes `start` to
/// `end` in `row`. A span object's key is random, so a test finds it through
/// the layout, where each extent's object starts at the extent's chain
/// position less its offset in the object.
fn span_key(pool_id: &PoolId, row: &ContentLayoutRecord, start: u64, end: u64) -> String {
    let mut position = 0;
    let extent = row
        .layout
        .extents
        .iter()
        .find(|extent| {
            let object_start = position - extent.offset;
            position += extent.length;
            matches!(extent.object, ExtentObject::Span { .. })
                && (object_start, object_start + extent.object_bytes) == (start, end)
        })
        .expect("the layout should list the span object");
    extent_object_key(pool_id, extent)
}

fn content_operations(store: &RecordingStore<LocalFsStore>) -> Vec<RecordedOperation> {
    store
        .snapshot()
        .into_iter()
        .filter(|operation| loonfs_objectstore::layout::content_id_of(operation.key()).is_some())
        .collect()
}

#[tokio::test]
async fn upload_evidence_carries_a_layout_on_every_reference() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let stored = crate::test_support::namespace_store(&store, &namespace_id)
        .store_bytes_as_content(b"uploaded")
        .await
        .expect("upload");
    for (commit_id, paths) in [("first", vec!["/one", "/two"]), ("again", vec!["/three"])] {
        let request = CommitIntent {
            commit_id: CommitId::parse(commit_id).expect("commit"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations: paths
                .into_iter()
                .map(|path| put(path, stored.content_ref()))
                .collect(),
        };
        publish(
            &mut engine,
            &context,
            CommitCandidate::prepared(
                request,
                vec![PreparedContent::for_durable_content_write(
                    namespace_id.clone(),
                    stored.content_ref().clone(),
                )],
            ),
        )
        .await
        .expect("commit");
    }
    let anchor = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("anchor");
    let tail = crate::namespace::read_anchor::project_anchor_tail(&anchor).expect("tail");
    assert_eq!(tail.revisions().count(), 3);
    let rows: Vec<_> = tail.content_layouts().collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].layout.extents[0].object, ExtentObject::Whole {});
    assert_eq!(rows[0].layout.extents[0].object_bytes, 8);
    assert_eq!(rows[0].size_bytes, 8);
    // The upload's whole extent records the checksum that the store keeps for
    // the uploaded object, which is the upload's reference checksum.
    let uploaded = store
        .head(&extent_object_key(
            &pool_id(&store).await,
            &rows[0].layout.extents[0],
        ))
        .await
        .expect("head")
        .expect("the uploaded object");
    for row in &rows {
        assert_eq!(
            row.layout.extents[0].object_checksum,
            stored.content_ref().checksum
        );
        assert_eq!(
            Some(row.layout.extents[0].object_checksum.clone()),
            uploaded.checksum
        );
    }
    fold_to_objects(&mut engine).await;
}

/// Checks the layouts of a commit that puts an uploaded file and then appends
/// to it: the upload's delta keeps a layout of the upload's whole object, cut
/// to the first appended piece's offset, and the append's delta, a later
/// delta of the same chain, has no layout (format spec, "Revision delta
/// layouts").
#[tokio::test]
async fn an_upload_and_an_append_in_one_commit_lay_out_only_the_upload() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let stored = crate::test_support::namespace_store(&store, &namespace_id)
        .store_bytes_as_content(b"uploaded")
        .await
        .expect("upload");
    let request = CommitIntent {
        commit_id: CommitId::parse("upload-then-append").expect("commit"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations: vec![put("/f", stored.content_ref()), append("/f", b"!")],
    };
    publish(
        &mut engine,
        &context,
        CommitCandidate::prepared(
            request,
            vec![PreparedContent::for_durable_content_write(
                namespace_id.clone(),
                stored.content_ref().clone(),
            )],
        ),
    )
    .await
    .expect("commit");

    let key = store
        .list_prefix(&wal_prefix(&namespace_id))
        .await
        .expect("list WAL")
        .pop()
        .expect("WAL key");
    let bytes = store.get(&key, None).await.expect("get").expect("WAL");
    let wal = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL");
    let record = &wal.payload().records()[0];
    let revisions: Vec<_> = record
        .deltas
        .iter()
        .filter_map(|delta| match &delta.delta {
            WalDelta::AppendFileRevision {
                content_ref,
                layout,
                ..
            } => Some((content_ref, layout)),
            _ => None,
        })
        .collect();
    let [(uploaded, upload_layout), (appended, append_layout)] = revisions.as_slice() else {
        panic!("expected two revisions, got {revisions:?}");
    };
    assert_eq!(*uploaded, stored.content_ref());
    assert_eq!(appended.content_id, uploaded.content_id);
    assert_eq!(appended.size_bytes, 9);
    let upload_layout = upload_layout.as_ref().expect("the upload's layout");
    assert_eq!(upload_layout.size_bytes(), 8);
    assert_eq!(upload_layout.inline_extent_bytes, 0);
    let [extent] = upload_layout.extents.as_slice() else {
        panic!("expected one extent: {upload_layout:?}");
    };
    assert_eq!(extent.object, ExtentObject::Whole {});
    assert_eq!(
        (extent.offset, extent.length, extent.object_bytes),
        (0, 8, 8)
    );
    assert_eq!(append_layout, &&None);
    assert_eq!(
        record
            .inline_content
            .iter()
            .map(|piece| (&piece.content_id, piece.offset, piece.bytes.as_slice()))
            .collect::<Vec<_>>(),
        [(&uploaded.content_id, 8, b"!".as_slice())]
    );
}

#[tokio::test]
async fn folds_write_spans_and_combine_small_tail_extents() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    let first = layout(&store, &original).await;
    assert_eq!(first.layout.extents.len(), 1);
    assert_matches!(first.layout.extents[0].object, ExtentObject::Span { .. });
    assert_eq!(first.layout.extents[0].object_bytes, 100);
    for (revision, added, expected_lengths) in [
        (2_u8, 10, vec![100, 10]),
        (3, 3, vec![100, 10, 3]),
        (4, 2, vec![100, 15]),
    ] {
        let start = bytes.len();
        bytes.resize(start + added, b'b' + revision);
        let reference = commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(u64::from(revision))),
            &original.content_id,
            &bytes,
            start,
            None,
        )
        .await;
        store.reset();
        crate::test_support::namespace_store(&store, &namespace_id)
            .folding_to_objects()
            .fold_as_test_writer()
            .await
            .expect("fold");
        let operations = content_operations(&store);
        assert_eq!(
            operations
                .iter()
                .filter(|operation| matches!(operation, RecordedOperation::Assemble { .. }))
                .count(),
            1
        );
        let row = layout(&store, &reference).await;
        assert_eq!(
            row.layout
                .extents
                .iter()
                .map(|extent| extent.length)
                .collect::<Vec<_>>(),
            expected_lengths
        );
        assert_eq!(row.size_bytes, bytes.len() as u64);
        assert!((row.layout.extents.last().expect("tail").object_bytes == 15) == (revision == 4));
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(u64::from(revision))).await,
            bytes
        );
    }
    let pool_id = pool_id(&store).await;
    assert_eq!(
        store
            .get(&span_key(&pool_id, &first, 0, 100), None)
            .await
            .expect("get")
            .expect("first span"),
        vec![b'a'; 100]
    );
}

#[tokio::test]
async fn three_extents_read_three_ranges_and_older_references_take_a_prefix() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    let mut reference = original.clone();
    for (revision, added) in [(2, 10), (3, 3)] {
        let offset = bytes.len();
        bytes.resize(offset + added, b'b');
        reference = commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(revision)),
            &original.content_id,
            &bytes,
            offset,
            None,
        )
        .await;
        crate::test_support::namespace_store(&store, &namespace_id)
            .folding_to_objects()
            .fold_as_test_writer()
            .await
            .expect("fold");
    }
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let location = view
        .resolve_content_location(&reference)
        .await
        .expect("location");
    store.reset();
    assert_eq!(
        location
            .read_bytes(&store, None, &reference)
            .await
            .expect("read"),
        bytes
    );
    assert_eq!(store.counts().gets, 3);
    assert_eq!(store.counts().heads, 0);
    let prefix = ContentRef::blob_v1(
        original.content_id.clone(),
        &bytes[..105],
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let older = view
        .resolve_content_location(&prefix)
        .await
        .expect("prefix location");
    store.reset();
    assert_eq!(
        older
            .read_bytes(&store, None, &prefix)
            .await
            .expect("prefix"),
        bytes[..105]
    );
    assert_eq!(store.counts().gets, 2);
    let pool_id = pool_id(&store).await;
    let missing = span_key(&pool_id, &layout(&store, &reference).await, 100, 110);
    store.delete(&missing).await.expect("delete span");
    assert_matches!(
        location.read_bytes(&store, None, &reference).await,
        Err(DurableContentValidationError::MissingContentObject { object_key })
            if object_key == missing
    );
}

#[tokio::test]
async fn a_combined_span_must_match_its_objects_stored_checksum() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    bytes.resize(103, b'b');
    let reference = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &original.content_id,
        &bytes,
        100,
        None,
    )
    .await;
    // The pieces are written below the session, so the session loads the
    // namespace from the store before each fold.
    engine.invalidate_projection();
    fold_to_objects(&mut engine).await;
    let pool_id = pool_id(&store).await;
    let key = span_key(&pool_id, &layout(&store, &reference).await, 100, 103);
    let incorrect = MetadataMapStore::new(
        store.clone(),
        KeyPredicate::exact(key.clone()),
        |mut metadata| {
            metadata.checksum = Some(Checksum::crc64nvme(b"bad"));
            metadata
        },
    );
    bytes.resize(105, b'c');
    commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(3)),
        &original.content_id,
        &bytes,
        103,
        None,
    )
    .await;
    store.reset();
    engine.invalidate_projection();
    let mut session = NamespaceCommitEngine {
        namespace: crate::test_support::namespace_store(&incorrect, &namespace_id)
            .folding_to_objects(),
        writer_id: engine.writer_id,
        lane: engine.lane.clone(),
        position: engine.position,
    };
    let error = session
        .fold()
        .await
        .map(|folded| folded.response)
        .expect_err("stored checksum mismatch");
    assert_matches!(error, CoreError::NamespaceCorrupt(message) if message.contains(&key));
    assert_no_writes(&store);
}

/// Checks that a write of a chain's pending pieces before a fold (as a copy's
/// validation writes them) and the fold's own write of the same pieces store
/// two span objects with the same bytes, that the earlier object doesn't
/// change, and that a read through each layout returns the bytes.
#[tokio::test]
async fn an_early_write_and_the_later_fold_store_two_objects_with_the_same_bytes() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    bytes.resize(110, b'b');
    let reference = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &original.content_id,
        &bytes,
        100,
        None,
    )
    .await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let anchor = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("anchor");
    let tail = crate::namespace::read_anchor::project_anchor_tail(&anchor).expect("tail");
    let content = tail.content(&reference).expect("pieces");
    let pool_id = pool_id(&store).await;
    let early = write_tail_content(
        ContentWrites::new(&store, &crate::test_support::content_writes(), view.head()),
        &view.metadata_view(),
        &content,
        assemble_tail_content(&pool_id, &content).expect("pieces"),
        CombinePolicy::OwnExtents,
    )
    .await
    .expect("early write");
    let early_key = span_key(&pool_id, &early, 100, 110);
    let before = store.head(&early_key).await.expect("head").expect("span");
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold");
    let folded = layout(&store, &reference).await;
    let folded_key = span_key(&pool_id, &folded, 100, 110);
    assert_ne!(folded_key, early_key);
    assert_eq!(folded.layout.extents[0], early.layout.extents[0]);
    assert_eq!(
        store.head(&early_key).await.expect("head").expect("span"),
        before
    );
    let mut written =
        crate::test_support::span_object_keys(&store, &pool_id, &reference.content_id).await;
    written.retain(|key| *key != span_key(&pool_id, &folded, 0, 100));
    let mut expected = vec![early_key.clone(), folded_key.clone()];
    expected.sort();
    assert_eq!(written, expected);
    for key in [&early_key, &folded_key] {
        assert_eq!(
            store.get(key, None).await.expect("get").expect("span"),
            bytes[100..]
        );
    }
    for row in [&early, &folded] {
        let location = ContentLocation::resolve(&Layout(row), &pool_id, None, &reference)
            .await
            .expect("location");
        assert_eq!(
            location
                .read_bytes(&store, None, &reference)
                .await
                .expect("read through the layout"),
            bytes
        );
    }
}

#[tokio::test]
async fn a_retry_after_an_append_keeps_the_first_span_object_immutable() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let original = publish_values(
        &mut engine,
        &context,
        candidate("file", vec![inline(Bytes::from_static(b"first"))]),
    )
    .await
    .remove(0);
    let anchor = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_anchor(crate::test_support::observed_now())
        .await
        .expect("anchor");
    let tail = crate::namespace::read_anchor::project_anchor_tail(&anchor).expect("tail");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let content = tail.content(original.content_ref()).expect("content");
    let pool_id = pool_id(&store).await;
    let early = write_tail_content(
        ContentWrites::new(&store, &crate::test_support::content_writes(), view.head()),
        &view.metadata_view(),
        &content,
        assemble_tail_content(&pool_id, &content).expect("pieces"),
        CombinePolicy::OwnExtents,
    )
    .await
    .expect("span before manifest");
    let first_span = span_key(&pool_id, &early, 0, 5);
    let access = ReadAccess::live(Authorizer::Service);
    // The download writes its own span object of the same pieces, because
    // no layout in the view lists the object that the write above stored.
    let downloaded = view
        .direct_download_target(
            "/file-0",
            None,
            0,
            &access,
            &crate::test_support::content_writes(),
        )
        .await
        .expect("download")
        .ranges[0]
        .object_key
        .clone();
    assert_ne!(downloaded, first_span);
    assert_eq!(
        store
            .get(&downloaded, None)
            .await
            .expect("get")
            .expect("span"),
        b"first".as_slice()
    );
    let inode_id = tail.revisions().next().expect("revision").inode_id;
    let reference = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &original.content_ref().content_id,
        b"first+next",
        5,
        None,
    )
    .await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("view after append");
    for (revision, expected) in [
        (RevisionNo(1), b"first".as_slice()),
        (RevisionNo(2), b"first+next".as_slice()),
    ] {
        let target = view
            .direct_download_target(
                "/file-0",
                Some(revision),
                0,
                &access,
                &crate::test_support::content_writes(),
            )
            .await
            .expect("download revision");
        let bytes = store
            .get(
                &target.ranges[0].object_key,
                Some(loonfs_objectstore::ByteRange {
                    start_inclusive: 0,
                    end_exclusive: target.content_ref.size_bytes,
                }),
            )
            .await
            .expect("get")
            .expect("object");
        assert_eq!(bytes, expected);
    }
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("retry after append");
    let row = layout(&store, &reference).await;
    assert_eq!(row.layout.extents.len(), 1);
    assert_matches!(row.layout.extents[0].object, ExtentObject::Span { .. });
    assert_eq!(row.layout.extents[0].object_bytes, 10);
    assert_eq!(
        store
            .get(&first_span, None)
            .await
            .expect("get first span")
            .expect("first span"),
        b"first".as_slice()
    );
    assert_eq!(
        read_file(&store, &namespace_id, RevisionNo(2)).await,
        b"first+next"
    );
}

#[tokio::test]
async fn an_empty_chain_folds_again_after_bytes_follow_it() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (inode_id, empty) = folded_file(&store, &mut engine, &context, b"").await;
    assert_eq!(
        layout(&store, &empty).await.layout.extents[0].object,
        ExtentObject::Whole {}
    );
    commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &empty.content_id,
        b"bytes",
        0,
        None,
    )
    .await;
    fold_to_objects(&mut engine).await;
    assert_eq!(
        read_file(&store, &namespace_id, RevisionNo(2)).await,
        b"bytes"
    );
}

#[tokio::test]
async fn a_fresh_chain_shares_its_bases_extents_without_copying() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    for (revision_no, size, offset) in [(2, 105, 100), (3, 110, 105)] {
        bytes.resize(size, b'b');
        commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(revision_no)),
            &original.content_id,
            &bytes,
            offset,
            None,
        )
        .await;
    }
    // The pieces were written below the session, so the session loads the
    // namespace from the store before it folds.
    engine.invalidate_projection();
    fold_to_objects(&mut engine).await;
    engine.invalidate_projection();
    for (commit_id, operation) in [
        (
            "restore-prefix",
            FilesystemOperation::RestoreRevision {
                path: AbsolutePath::parse("/file-0").expect("path"),
                source_revision_no: RevisionNo(2),
            },
        ),
        (
            "append-prefix",
            FilesystemOperation::AppendFile {
                path: AbsolutePath::parse("/file-0").expect("path"),
                inline_content: vec![b'!'],
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ),
    ] {
        publish(
            &mut engine,
            &context,
            CommitCandidate::new(CommitIntent::single(
                CommitId::parse(commit_id).expect("commit"),
                loonfs_test_support::test_actor(),
                None,
                operation,
            )),
        )
        .await
        .expect("publish");
    }
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let revision = view
        .metadata_view()
        .latest_revision_head(inode_id)
        .await
        .expect("revision")
        .expect("file");
    let fresh = revision.content_ref;
    assert_ne!(fresh.content_id, original.content_id);
    let carried = layout(&store, &fresh).await;
    assert_eq!(carried.size_bytes, 105);
    assert_eq!(
        carried
            .layout
            .extents
            .iter()
            .map(|extent| extent.length)
            .collect::<Vec<_>>(),
        [100, 5]
    );
    bytes.truncate(105);
    bytes.push(b'!');
    store.reset();
    fold_to_objects(&mut engine).await;
    let pool_id = pool_id(&store).await;
    let operations = content_operations(&store);
    let row = layout(&store, &fresh).await;
    let span = span_key(&pool_id, &row, 105, 106);
    assert_matches!(
        operations.as_slice(),
        [RecordedOperation::Assemble { key, bytes: 1, .. }] if key == &span
    );
    row.layout.validate(106).expect("shared prefix layout");
    let base = layout(&store, &original).await;
    assert_eq!(row.layout.extents[0], base.layout.extents[0]);
    let mut prefix = base.layout.extents[1].clone();
    prefix.length = 5;
    assert_eq!(row.layout.extents[1], prefix);
    assert_eq!(read_file(&store, &namespace_id, RevisionNo(5)).await, bytes);
}

#[tokio::test]
async fn downloads_cover_three_extents_from_inside_the_second_and_create_empty_objects() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let mut bytes = vec![b'a'; 100];
    let (inode_id, original) = folded_file(&store, &mut engine, &context, &bytes).await;
    for (revision, added) in [(2_u8, 10), (3, 3)] {
        let offset = bytes.len();
        bytes.resize(offset + added, b'b' + revision);
        commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(u64::from(revision))),
            &original.content_id,
            &bytes,
            offset,
            None,
        )
        .await;
        // The piece was written below the session, so the session loads the
        // namespace from the store before it folds.
        engine.invalidate_projection();
        fold_to_objects(&mut engine).await;
    }
    let access = ReadAccess::live(Authorizer::Service);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let content_writes = crate::test_support::content_writes();
    store.reset();
    let target = view
        .direct_download_target("/file-0", None, 105, &access, &content_writes)
        .await
        .expect("resumed ranges");
    let pool_id = pool_id(&store).await;
    let row = layout(&store, &original).await;
    assert_eq!(
        target.ranges,
        vec![
            ObjectRange {
                object_key: span_key(&pool_id, &row, 100, 110),
                object_start: 5,
                length: 5,
            },
            ObjectRange {
                object_key: span_key(&pool_id, &row, 110, 113),
                object_start: 0,
                length: 3,
            },
        ]
    );
    assert!(content_operations(&store).is_empty());
    let previous = view
        .direct_download_target(
            "/file-0",
            Some(RevisionNo(2)),
            105,
            &access,
            &content_writes,
        )
        .await
        .expect("previous revision");
    assert_eq!(previous.ranges, target.ranges[..1]);
    engine.invalidate_projection();
    let empty = publish_values(
        &mut engine,
        &context,
        candidate("empty", vec![inline(Bytes::new())]),
    )
    .await
    .remove(0);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let target = view
        .direct_download_target(
            "/empty-0",
            None,
            0,
            &access,
            &crate::test_support::content_writes(),
        )
        .await
        .expect("empty download");
    assert_eq!(target.ranges.len(), 1);
    assert_eq!(target.ranges[0].length, 0);
    assert_eq!(target.ranges[0].object_start, 0);
    assert_eq!(
        target.ranges[0].object_key,
        content_blob(&pool_id, &empty.content_ref().content_id)
    );
    assert_eq!(
        store
            .head(&target.ranges[0].object_key)
            .await
            .expect("head")
            .expect("empty object")
            .size_bytes,
        0
    );
}

#[tokio::test]
async fn collection_lists_content_once_and_keeps_a_shared_base_of_another_chain() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    // The base is staged under a set content ID, because a commit assigns
    // inline content a random one, and the collection's filters see the
    // base's ID.
    let base = crate::storage::content_staging::stage_bytes_under_content_id(
        &store,
        &pool_id(&store).await,
        ContentId::parse("con_10000000000000000000000000").expect("base id"),
        b"hello",
        crate::storage::content_staging::ContentKeyOwner::FreshIdentity,
    )
    .await
    .expect("base content");
    let original = base.content_ref().clone();
    let base_file = CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::generate(),
            loonfs_test_support::test_actor(),
            None,
            put("/file-0", &original),
        ),
        vec![PreparedContent::for_durable_content_write(
            namespace_id.clone(),
            original.clone(),
        )],
    );
    publish(&mut engine, &context, base_file)
        .await
        .expect("base file");
    fold_to_objects(&mut engine).await;
    let inode_id = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_metadata_view()
        .await
        .expect("view")
        .resolve_path(
            "/file-0",
            AttributeInclusion::Omit,
            &ReadAccess::live(Authorizer::Service),
        )
        .await
        .expect("base entry")
        .inode_id;
    let fresh_id = ContentId::parse("con_00000000000000000000000000").expect("fresh id");
    let fresh = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &fresh_id,
        b"hello!",
        5,
        Some(layout(&store, &original).await.layout),
    )
    .await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold");
    let pool_id = pool_id(&store).await;
    let other = crate::storage::content_staging::stage_bytes_under_content_id(
        &store,
        &pool_id,
        ContentId::parse("con_40000000000000000000000000").expect("other id"),
        b"other",
        crate::storage::content_staging::ContentKeyOwner::FreshIdentity,
    )
    .await
    .expect("other content");
    let candidate = CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::generate(),
            loonfs_test_support::test_actor(),
            None,
            put("/other", other.content_ref()),
        ),
        vec![PreparedContent::for_durable_content_write(
            namespace_id.clone(),
            other.content_ref().clone(),
        )],
    );
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .publish_candidates(vec![candidate])
        .await
        .pop()
        .expect("one outcome")
        .expect("other file");
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold other file");
    prune_revisions(&store, &namespace_id).await;
    let fresh_row = layout(&store, &fresh).await;
    let rooted_span = span_key(&pool_id, &fresh_row, 5, 6);
    // The fresh chain's layout lists its base's object first.
    let base_span = extent_object_key(&pool_id, &fresh_row.layout.extents[0]);
    assert_eq!(fresh_row.layout.extents[0].content_id, original.content_id);
    let unlisted_span = content_span(&pool_id, &fresh.content_id, &SpanObjectId::generate());
    store
        .put_immutable_verified(&unlisted_span, Bytes::from_static(b"x"))
        .await
        .expect("unlisted span");
    let unrooted = ContentId::parse("con_70000000000000000000000000").expect("unrooted id");
    let unrooted_keys = [
        content_blob(&pool_id, &unrooted),
        content_span(&pool_id, &unrooted, &SpanObjectId::generate()),
    ];
    for key in &unrooted_keys {
        store
            .put_immutable_verified(key, Bytes::from_static(b"x"))
            .await
            .expect("unrooted object");
    }
    let aged = MetadataMapStore::aged(store.clone(), KeyPredicate::any());
    store.reset();
    let report = crate::test_support::pool_store(&aged, &pool_id)
        .gc(
            None,
            &WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..context.clone()
            }
            .clock(),
        )
        .await
        .expect("collect");
    assert_eq!(report.deleted.content_objects, 3);
    let prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    let listed: Vec<_> = store
        .snapshot()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::List { prefix: listed } if listed.starts_with(&prefix) => {
                Some(listed)
            }
            _ => None,
        })
        .collect();
    assert_eq!(listed, vec![prefix]);
    assert!(store
        .head(&unlisted_span)
        .await
        .expect("unlisted span")
        .is_none());
    let shared_keys = [base_span, rooted_span];
    for key in &shared_keys {
        assert!(store.head(key).await.expect("head").is_some(), "{key}");
    }
    for key in unrooted_keys {
        assert!(store.head(&key).await.expect("head").is_none(), "{key}");
    }
    assert_eq!(
        read_file(&store, &namespace_id, RevisionNo(2)).await,
        b"hello!"
    );
    commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(3)),
        &ContentId::parse("con_20000000000000000000000000").expect("replacement id"),
        b"replacement",
        0,
        None,
    )
    .await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold replacement");
    // The compaction after the advance drops the replaced revisions and the
    // chains that only they referred to.
    prune_revisions(&store, &namespace_id).await;
    let report = crate::test_support::pool_store(&aged, &pool_id)
        .gc(
            None,
            &WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..context
            }
            .clock(),
        )
        .await
        .expect("collect pruned chains");
    assert_eq!(report.deleted.content_objects, shared_keys.len() as u64);
    for key in shared_keys {
        assert!(store.head(&key).await.expect("head").is_none(), "{key}");
    }
}

/// Moves the floor to the head, which folds the tail first, and compacts
/// every family group, which drops each file's revisions below its newest
/// at or below the floor.
async fn prune_revisions(store: &RecordingStore<LocalFsStore>, namespace_id: &NamespaceId) {
    advance_floor(store, namespace_id).await;
    compact_all(store, namespace_id).await;
}

/// Moves the retention floor to the head.
async fn advance_floor(store: &RecordingStore<LocalFsStore>, namespace_id: &NamespaceId) {
    use loonfs_types::RetentionTarget;
    crate::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &crate::test_support::writer_at(
            "test-writer",
            crate::test_support::grace_elapsed_after(1_000),
        ),
    )
    .advance_retention_floor(RetentionTarget::Head {})
    .await
    .expect("floor");
}

/// Compacts every family group that needs it.
async fn compact_all(store: &RecordingStore<LocalFsStore>, namespace_id: &NamespaceId) {
    crate::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &crate::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
}

/// Collects with every object aged past the grace.
async fn collect_aged(
    store: &Arc<RecordingStore<LocalFsStore>>,
    context: &WriterAt,
) -> loonfs_types::PoolGcResponse {
    let aged = MetadataMapStore::aged(store.clone(), KeyPredicate::any());
    crate::test_support::pool_store(&aged, &pool_id(store).await)
        .gc(
            None,
            &WriterAt {
                now_ms: crate::limits::GC_GRACE_WINDOW_MS + 1,
                ..context.clone()
            }
            .clock(),
        )
        .await
        .expect("collect")
}

/// Reads one revision of `path` through the current view.
async fn read_revision(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    path: &str,
    revision_no: RevisionNo,
) -> Vec<u8> {
    let namespace = crate::test_support::namespace_store(store, namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    view.read_file_revision_bytes(
        path,
        revision_no,
        None,
        &ReadAccess::live(Authorizer::Service),
    )
    .await
    .expect("read the revision")
    .bytes
}

/// The content IDs that the manifest's revision rows name.
pub(super) async fn revision_content_ids(
    store: &RecordingStore<LocalFsStore>,
    manifest: &crate::namespace::control::LoadedManifest,
) -> std::collections::BTreeSet<ContentId> {
    use crate::manifest::metadata_basis_from_manifest;
    use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily};
    let basis = metadata_basis_from_manifest(store, None, manifest);
    basis
        .segments
        .scan_range(
            MetadataRowFamily::FileRevisions,
            MetadataRowFamily::FileRevisions.row_key_prefix(),
            None,
            32,
            None,
            crate::segment::BlocksPerRefill::One,
        )
        .await
        .expect("manifest revisions")
        .into_iter()
        .filter_map(|(_, row)| match row {
            MetadataRow::FileRevision(row) => Some(row.content_ref.content_id),
            _ => None,
        })
        .collect()
}

/// Checks that an unfolded restore keeps its source chain's objects through a
/// floor advance and a collection. The advance folds the restore before it
/// moves the floor, so the restore's own row refers to the chain when a
/// whole-state compaction drops the source revision.
#[tokio::test]
async fn collection_keeps_shared_objects_that_a_restore_names_across_a_floor_advance() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (inode_id, original) = folded_file(&store, &mut engine, &context, b"hello").await;
    engine.invalidate_projection();
    publish(
        &mut engine,
        &context,
        CommitCandidate::new(CommitIntent::single(
            CommitId::parse("copy").expect("commit"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::CopyPath {
                source_path: AbsolutePath::parse("/file-0").expect("path"),
                destination_path: AbsolutePath::parse("/b").expect("path"),
                precondition: Default::default(),
            },
        )),
    )
    .await
    .expect("copy the first chain");
    let shared = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &ContentId::generate(),
        b"hello!",
        5,
        Some(layout(&store, &original).await.layout),
    )
    .await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold shared chain");
    let shared_layout = layout(&store, &shared).await;
    commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(3)),
        &ContentId::generate(),
        b"replacement",
        0,
        None,
    )
    .await;
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/b", b"replacement-b", None)
        .await
        .expect("replace the other reference");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .delete_path("/b", None)
        .await
        .expect("delete the other file");
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold replacements");
    let restored = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .restore_file_revision("/file-0", RevisionNo(2), None)
        .await
        .expect("unfolded restore");
    // The advance folds the restore before it moves the floor, so the
    // compaction drops the source revisions and the deleted copy, and the
    // restore's own row refers to the shared chain.
    prune_revisions(&store, &namespace_id).await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let manifest = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("compacted manifest");
    assert!(manifest.payload().head_seq >= restored.committed_seq);
    let named = revision_content_ids(&store, &manifest).await;
    assert!(named.contains(&shared.content_id) && !named.contains(&original.content_id));
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("compacted view");
    assert_eq!(
        view.metadata_view()
            .content_layout(&shared.content_id)
            .await
            .expect("layout")
            .expect("carried layout")
            .layout,
        shared_layout.layout
    );
    // The collections delete at most the content of the deleted copy's
    // replacement. That content is collectable once a base compaction of
    // `content_layouts` drops its chain's layout row, and that compaction
    // tests the chain's content ID against a Bloom filter of the basis's
    // revision content IDs. Content IDs are random, so the filter can report
    // a false positive, and then the layout row stays and the collections
    // keep the replacement's content.
    let first = collect_aged(&store, &context).await;
    let second = collect_aged(&store, &context).await;
    assert!(
        first.deleted.content_objects + second.deleted.content_objects <= 1,
        "at most the deleted copy's replacement is collected: {first:?}, {second:?}"
    );
    for extent in &shared_layout.layout.extents {
        let key =
            crate::storage::content_location::extent_object_key(&pool_id(&store).await, extent);
        assert!(store.head(&key).await.expect("head").is_some(), "{key}");
    }
    assert_eq!(
        read_file(&store, &namespace_id, RevisionNo(4)).await,
        b"hello!"
    );
}

#[tokio::test]
async fn tail_revision_downloads_write_their_own_objects_in_either_order() {
    for revisions in [
        [RevisionNo(2), RevisionNo(1)],
        [RevisionNo(1), RevisionNo(2)],
    ] {
        let (_directory, store, mut engine, context) = setup().await;
        let namespace_id = engine.namespace.namespace_id.clone();
        let original = publish_values(
            &mut engine,
            &context,
            candidate("file", vec![inline(Bytes::from_static(b"first"))]),
        )
        .await
        .remove(0);
        publish(
            &mut engine,
            &context,
            CommitCandidate::new(CommitIntent::single(
                CommitId::parse("append").expect("commit"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::AppendFile {
                    path: AbsolutePath::parse("/file-0").expect("path"),
                    inline_content: b"+next".to_vec(),
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            )),
        )
        .await
        .expect("append");
        let blocked = loonfs_test_support::stores::BlockingStore::new(
            store.clone(),
            KeyPredicate::content_blob(),
            loonfs_test_support::stores::OperationSelector::Put,
        );
        let namespace =
            crate::test_support::namespace_store(&blocked, &namespace_id).folding_to_objects();
        let view = namespace.load_current_metadata_view().await.expect("view");
        let access = ReadAccess::live(Authorizer::Service);
        let pool_id = pool_id(&store).await;
        // Each download writes the chain's pieces as a span object of its
        // own, because no layout in the view lists another download's object.
        let mut keys = Vec::new();
        for revision in revisions {
            let permits = crate::Permits::new(std::num::NonZeroUsize::MIN, None);
            blocked.block_next();
            let mut download = std::pin::pin!(view.direct_download_target(
                "/file-0",
                Some(revision),
                0,
                &access,
                &permits,
            ));
            tokio::select! {
                () = blocked.wait_until_blocked() => {}
                result = &mut download => panic!("download finished before writing: {result:?}"),
            }
            assert_eq!(permits.counts().running, 1);
            blocked.release();
            let target = download.await.expect("download revision");
            assert_eq!(permits.counts(), crate::PermitCounts::default());
            let key = target.ranges[0].object_key.clone();
            assert!(!keys.contains(&key));
            assert_eq!(
                target.content_ref.content_id,
                original.content_ref().content_id
            );
            let expected = if revision == RevisionNo(1) {
                b"first".as_slice()
            } else {
                b"first+next".as_slice()
            };
            let bytes = store
                .get(
                    &key,
                    Some(loonfs_objectstore::ByteRange {
                        start_inclusive: 0,
                        end_exclusive: target.content_ref.size_bytes,
                    }),
                )
                .await
                .expect("read range")
                .expect("object");
            assert_eq!(bytes, expected);
            keys.push(key);
        }
        let mut before = Vec::new();
        for key in &keys {
            before.push(store.head(key).await.expect("head").expect("span"));
        }
        fold_to_objects(&mut engine).await;
        for (key, before) in keys.iter().zip(before) {
            assert_eq!(store.head(key).await.expect("head").expect("span"), before);
        }
        assert_eq!(
            crate::test_support::span_object_keys(
                &store,
                &pool_id,
                &original.content_ref().content_id
            )
            .await
            .len(),
            3,
            "two downloads and the fold each wrote a span object"
        );
    }
}

#[tokio::test]
async fn two_chains_in_one_fold_share_one_write_permit() {
    use loonfs_test_support::stores::{BlockingStore, ConcurrencyWatchStore, OperationSelector};
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let values = vec![
        inline(Bytes::from_static(b"first")),
        inline(Bytes::from_static(b"second")),
    ];
    publish(&mut engine, &context, candidate("files", values))
        .await
        .expect("publish");
    let blocked = ConcurrencyWatchStore::new(
        BlockingStore::new(
            store.clone(),
            KeyPredicate::content_blob(),
            OperationSelector::Put,
        ),
        KeyPredicate::content_blob(),
    );
    blocked.inner().block_next();
    store.reset();
    let permits = Arc::new(crate::Permits::new(std::num::NonZeroUsize::MIN, None));
    let deadline = OperationClock::start(0, Arc::new(StdMonotonicTimer::default()));
    let namespace = crate::NamespaceStore {
        content_writes: Arc::clone(&permits),
        ..crate::test_support::namespace_store(&blocked, &namespace_id).folding_to_objects()
    };
    let position = engine.writer_position().expect("the session's position");
    let lane = engine.publication_lane();
    let mut fold = std::pin::pin!(namespace.fold_wal_tail_in_lane(&position, &lane, &deadline));
    tokio::select! {
        () = blocked.inner().wait_until_blocked() => {}
        _ = &mut fold => panic!("fold finished before the content write"),
    }
    assert!(futures::poll!(&mut fold).is_pending());
    assert_eq!(permits.counts().running, 1);
    assert_eq!(blocked.puts().total, 1);
    blocked.inner().release();
    fold.await.expect("both chains finish");
    assert_eq!(blocked.puts().peak_in_flight, 1);
    assert_eq!(blocked.puts().total, 2);
    assert_eq!(permits.counts(), crate::PermitCounts::default());
    assert_eq!(
        content_operations(&store)
            .iter()
            .filter(|operation| matches!(operation, RecordedOperation::Assemble { .. }))
            .count(),
        2
    );
}

#[tokio::test]
async fn a_copy_carries_its_layout_without_shadowing_a_longer_fold() {
    use crate::path::write::PublishPlanningSession;

    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (inode_id, original) = folded_file(&store, &mut engine, &context, b"hello").await;
    engine.invalidate_projection();
    let target = inline(Bytes::from_static(b"target"));
    publish(&mut engine, &context, candidate("target", vec![target]))
        .await
        .expect("target");
    let stale_layout = layout(&store, &original).await.layout;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let candidate = CommitCandidate::new(CommitIntent::single(
        CommitId::parse("copy").expect("commit"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::CopyPath {
            source_path: AbsolutePath::parse("/file-0").expect("path"),
            destination_path: AbsolutePath::parse("/target-0").expect("path"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: loonfs_types::DestinationBehavior::Replace,
                ..Default::default()
            },
        },
    ));
    let content_writes = crate::test_support::content_writes();
    let session = PublishPlanningSession::new(
        view.head(),
        view.wal_tail(),
        view.metadata_view(),
        ContentWrites::new(&namespace.store, &content_writes, view.head()),
        namespace.inline_content_threshold_bytes,
        context.now_ms,
    );
    let plan = session
        .prepare_commit(
            &candidate,
            crate::authorize::Authorizer::Service,
            candidate.semantic_identity(&namespace_id),
        )
        .await
        .expect("copy plan");
    assert!(plan.deltas.iter().any(|delta| matches!(&delta.delta,
        WalDelta::AppendFileRevision { layout: Some(layout), .. } if *layout == stale_layout)));
    drop(view);
    let extended = commit_piece(
        &store,
        &namespace_id,
        (inode_id, RevisionNo(2)),
        &original.content_id,
        b"hello!",
        5,
        None,
    )
    .await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .folding_to_objects()
        .fold_as_test_writer()
        .await
        .expect("fold append");
    let longer = layout(&store, &extended).await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .append_wal_commit(
            plan.deltas.into_iter().map(|delta| delta.delta).collect(),
            Vec::new(),
        )
        .await
        .expect("stale copy");
    for _ in 0..2 {
        assert_eq!(layout(&store, &original).await, longer);
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(2)).await,
            b"hello!"
        );
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        let read = view
            .read_file_revision_bytes(
                "/target-0",
                RevisionNo(2),
                None,
                &ReadAccess::live(Authorizer::Service),
            )
            .await
            .expect("copy bytes");
        assert_eq!(read.bytes, b"hello");
        crate::test_support::namespace_store(&store, &namespace_id)
            .folding_to_objects()
            .fold_as_test_writer()
            .await
            .expect("fold copy");
    }
}

/// Checks that a failed layout write names the request's operation when an
/// earlier operation of the request plans two internal operations.
#[tokio::test]
async fn a_failed_layout_write_names_the_requests_operation() {
    use crate::path::write::PublishPlanningSession;
    use loonfs_test_support::stores::{FailStore, InjectedError, OperationKind};

    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let source = inline(Bytes::from_static(b"source"));
    publish(&mut engine, &context, candidate("source", vec![source]))
        .await
        .expect("source");
    let denied = FailStore::matching(
        store,
        |operation| {
            matches!(
                operation.kind(),
                OperationKind::Put { .. } | OperationKind::Assemble { .. }
            ) && loonfs_objectstore::layout::content_id_of(operation.key()).is_some()
        },
        InjectedError::PermissionDenied("read-only store".to_owned()),
    );
    denied.fail_all();
    let candidate = CommitCandidate::new(CommitIntent {
        commit_id: CommitId::parse("copy").expect("commit"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations: vec![
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse("/a/b").expect("path"),
                parents: true,
            },
            FilesystemOperation::CopyPath {
                source_path: AbsolutePath::parse("/source-0").expect("path"),
                destination_path: AbsolutePath::parse("/target").expect("path"),
                precondition: loonfs_types::DestinationPrecondition::default(),
            },
        ],
    });
    let namespace = crate::test_support::namespace_store(&denied, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let content_writes = crate::test_support::content_writes();
    let error = PublishPlanningSession::new(
        view.head(),
        view.wal_tail(),
        view.metadata_view(),
        ContentWrites::new(&namespace.store, &content_writes, view.head()),
        // A threshold of 0 makes the copy keep its source's chain, so its
        // plan writes the source's bytes to an object.
        0,
        context.now_ms,
    )
    .prepare_commit(
        &candidate,
        Authorizer::Service,
        candidate.semantic_identity(&namespace_id),
    )
    .await
    .expect_err("copy plan");
    assert_eq!(error.code(), ErrorCode::StoragePermissionDenied);
    assert_matches!(
        error,
        CoreError::FailedOperation {
            operation_index: 1,
            ..
        }
    );
}

#[tokio::test]
async fn downloads_report_unwritable_pieces_without_changing_content() {
    use loonfs_test_support::stores::{FailStore, InjectedError, OperationKind};

    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    publish(
        &mut engine,
        &context,
        candidate(
            "file",
            vec![inline(Bytes::from_static(b"pieces")), inline(Bytes::new())],
        ),
    )
    .await
    .expect("publish pieces");
    let denied = FailStore::matching(
        store,
        |operation| {
            matches!(
                operation.kind(),
                OperationKind::Put { .. } | OperationKind::Assemble { .. }
            ) && loonfs_objectstore::layout::content_id_of(operation.key()).is_some()
        },
        InjectedError::PermissionDenied("read-only store".to_owned()),
    );
    denied.fail_all();
    let namespace = crate::test_support::namespace_store(&denied, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let access = ReadAccess::live(Authorizer::Service);
    let content_writes = crate::test_support::content_writes();
    let store = denied.inner();
    store.reset();
    for path in ["/file-0", "/file-1"] {
        assert_matches!(
            view.direct_download_target(path, None, 10, &access, &content_writes)
                .await,
            Err(CoreError::ResumeOffsetOutOfRange { .. })
        );
    }
    assert_eq!(denied.attempts(), 0);
    for path in ["/file-0", "/file-1"] {
        assert_matches!(
            view.direct_download_target(path, None, 0, &access, &content_writes)
                .await,
            Err(CoreError::ContentNotMaterialized { .. })
        );
    }
    assert_eq!(denied.attempts(), 2);
    assert_no_writes(store);
}

/// Checks that a reference planned on an older view, whose source the
/// writer then replaced, keeps its chain through a floor advance and a
/// collection. The advance folds the reference before it moves the floor,
/// so the reference's own row refers to the chain when a whole-state compaction
/// drops the replaced revision.
#[tokio::test]
async fn a_pending_reference_keeps_its_chain_through_a_floor_advance() {
    use crate::manifest::metadata_basis_from_manifest;
    use crate::path::write::PublishPlanningSession;
    use loonfs_types::format::manifest::MetadataRowFamily;

    for restore in [true, false] {
        let (_directory, store, mut engine, context) = setup().await;
        let namespace_id = engine.namespace.namespace_id.clone();
        publish(
            &mut engine,
            &context,
            candidate(
                "target",
                vec![InlineContent::new(
                    ContentId::parse("con_00000000000000000000000001").expect("content"),
                    Bytes::from_static(b"target"),
                    loonfs_types::ChecksumAlgorithm::Crc64nvme,
                )],
            ),
        )
        .await
        .expect("target");
        fold_to_objects(&mut engine).await;
        engine.invalidate_projection();
        let original = InlineContent::new(
            ContentId::parse("con_00000000000000000000000004").expect("content"),
            Bytes::from_static(b"hello"),
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        publish(&mut engine, &context, candidate("file", vec![original]))
            .await
            .expect("file");
        publish(
            &mut engine,
            &context,
            CommitCandidate::new(CommitIntent::single(
                CommitId::parse("append").expect("commit"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::AppendFile {
                    path: AbsolutePath::parse("/file-0").expect("path"),
                    inline_content: b"!".to_vec(),
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            )),
        )
        .await
        .expect("append");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        let candidate = CommitCandidate::new(CommitIntent::single(
            CommitId::parse("reference").expect("commit"),
            loonfs_test_support::test_actor(),
            None,
            if restore {
                FilesystemOperation::RestoreRevision {
                    path: AbsolutePath::parse("/file-0").expect("path"),
                    source_revision_no: RevisionNo(2),
                }
            } else {
                FilesystemOperation::CopyPath {
                    source_path: AbsolutePath::parse("/file-0").expect("path"),
                    destination_path: AbsolutePath::parse("/target-0").expect("path"),
                    precondition: loonfs_types::DestinationPrecondition {
                        behavior: loonfs_types::DestinationBehavior::Replace,
                        ..Default::default()
                    },
                }
            },
        ));
        let content_writes = crate::test_support::content_writes();
        let session = PublishPlanningSession::new(
            view.head(),
            view.wal_tail(),
            view.metadata_view(),
            ContentWrites::new(&namespace.store, &content_writes, view.head()),
            // A threshold of 0 makes the copy keep its source's chain, so its
            // plan writes the source's bytes to an object.
            0,
            context.now_ms,
        );
        let mut plan = session
            .prepare_commit(
                &candidate,
                crate::authorize::Authorizer::Service,
                candidate.semantic_identity(&namespace_id),
            )
            .await
            .expect("reference plan");
        let (content_ref, carried) = plan
            .deltas
            .iter()
            .find_map(|delta| match &delta.delta {
                WalDelta::AppendFileRevision {
                    content_ref,
                    layout: Some(layout),
                    ..
                } => Some((content_ref.clone(), layout.clone())),
                _ => None,
            })
            .expect("reference carries a layout");
        assert_eq!(carried.size_bytes(), 6);
        assert!(plan.appended.is_empty());
        drop(view);
        let replacement = InlineContent::new(
            ContentId::parse("con_00000000000000000000000003").expect("content"),
            Bytes::from_static(b"replacement"),
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let replacement = CommitCandidate::with_inline_content(
            CommitIntent::single(
                CommitId::parse("replace").expect("commit"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::PutFile {
                    path: AbsolutePath::parse("/file-0").expect("path"),
                    content: loonfs_types::FileContent::Ref(replacement.content_ref().clone()),
                    behavior: loonfs_types::DestinationBehavior::Replace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            ),
            Vec::new(),
            vec![replacement],
        );
        publish(&mut engine, &context, replacement)
            .await
            .expect("replace source");
        let fold = engine.writer_position().expect("fold input");
        if restore {
            for delta in &mut plan.deltas {
                if let WalDelta::AppendFileRevision { revision_no, .. } = &mut delta.delta {
                    *revision_no = RevisionNo(4);
                }
            }
        }
        let reference_seq = crate::test_support::namespace_store(&store, &namespace_id)
            .append_wal_commit(
                plan.deltas.into_iter().map(|delta| delta.delta).collect(),
                Vec::new(),
            )
            .await
            .expect("commit reference");
        crate::test_support::namespace_store(&store, &namespace_id)
            .folding_to_objects()
            .fold_wal_tail_in_lane(
                &fold,
                &engine.publication_lane(),
                &OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
            )
            .await
            .expect("fold captured source");
        let chain_layout_rows = |manifest: crate::namespace::control::LoadedManifest| {
            let store = &store;
            let content_id = content_ref.content_id.clone();
            async move {
                let basis = metadata_basis_from_manifest(store, None, &manifest);
                basis
                    .segments
                    .scan_range(
                        MetadataRowFamily::ContentLayouts,
                        &format!("content-layout-{}-", content_id.body()),
                        Some(&format!("content-layout-{}.", content_id.body())),
                        32,
                        None,
                        crate::segment::BlocksPerRefill::One,
                    )
                    .await
                    .expect("layouts")
                    .len()
            }
        };
        // The advance folds the reference before it moves the floor, so the
        // reference's own row refers to the chain once the compaction drops the
        // replaced revision.
        prune_revisions(&store, &namespace_id).await;
        let manifest = crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest");
        assert!(
            manifest.payload().head_seq >= reference_seq,
            "the advance folds the reference before the floor"
        );
        assert!(
            chain_layout_rows(manifest).await > 0,
            "the basis refers to the chain"
        );
        collect_aged(&store, &context).await;
        for extent in &carried.extents {
            let key =
                crate::storage::content_location::extent_object_key(&pool_id(&store).await, extent);
            assert!(store.head(&key).await.expect("head").is_some(), "{key}");
        }
        let (path, revision_no) = if restore {
            ("/file-0", RevisionNo(4))
        } else {
            ("/target-0", RevisionNo(2))
        };
        assert_eq!(
            read_revision(&store, &namespace_id, path, revision_no).await,
            b"hello!"
        );
    }
}
