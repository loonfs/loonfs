//! Appends: which content object takes the bytes, guards, rejections, and
//! retries.

use super::*;
use crate::error::ErrorCode;
use loonfs_objectstore::keys::content_blob;
use loonfs_objectstore::PutMode;
use loonfs_types::{Checksum, ContentRefKind};
use std::assert_matches;

fn append(path: &str, bytes: &[u8]) -> FilesystemOperation {
    FilesystemOperation::AppendFile {
        path: AbsolutePath::parse(path).expect("path"),
        inline_content: bytes.to_vec(),
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

fn request(commit_id: &str, operations: Vec<FilesystemOperation>) -> CommitCandidate {
    CommitCandidate::new(CommitIntent {
        commit_id: CommitId::parse(commit_id).expect("commit"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations,
    })
}

/// The pieces the newest WAL object carries.
async fn newest_pieces(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
) -> Vec<WalInlineContent> {
    let key = store
        .list_prefix(&wal_prefix(namespace_id))
        .await
        .expect("list WAL")
        .pop()
        .expect("a WAL object");
    let bytes = store.get(&key, None).await.expect("get").expect("WAL");
    let wal = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL");
    wal.payload()
        .records()
        .iter()
        .flat_map(|record| record.inline_content.clone())
        .collect()
}

async fn revision_bytes(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    path: &str,
    revision_no: u64,
) -> Vec<u8> {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("view")
        .read_file_revision_bytes(
            path,
            RevisionNo(revision_no),
            None,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("read")
        .bytes
}

async fn current_ref(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    path: &str,
) -> ContentRef {
    let entry = crate::test_support::namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("view")
        .resolve_path(
            path,
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("entry");
    match entry.kind {
        PathEntryKind::File {
            content_ref: Some(content_ref),
            ..
        } => content_ref,
        other => panic!("expected a stat of a file, got {other:?}"),
    }
}

#[tokio::test]
async fn same_chain_appends_keep_pending_bytes_in_the_wal_without_content_writes() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let original = publish_values(
        &mut engine,
        &context,
        candidate("file", vec![inline(Bytes::from_static(b"hello"))]),
    )
    .await
    .remove(0);
    for (commit_id, offset, bytes) in [("append", 5, b" world".as_slice()), ("again", 11, b"!")] {
        store.reset();
        publish(
            &mut engine,
            &context,
            request(commit_id, vec![append("/file-0", bytes)]),
        )
        .await
        .expect("append");
        assert!(store.snapshot().iter().all(|operation| {
            loonfs_objectstore::layout::content_id_of(operation.key()).is_none()
        }));
        let key = store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("list WAL")
            .pop()
            .expect("WAL key");
        let wal_bytes = store.get(&key, None).await.expect("get").expect("WAL");
        let wal = decode_wal_object_envelope_zstd(&wal_bytes).expect("decode WAL");
        let record = &wal.payload().records()[0];
        assert_eq!(
            record.inline_content,
            vec![WalInlineContent {
                content_id: original.content_ref().content_id.clone(),
                offset,
                bytes: bytes.to_vec(),
            }]
        );
        assert_matches!(
            record.deltas.as_slice(),
            [loonfs_types::format::wal::WalCommitDelta {
                delta: WalDelta::AppendFileRevision { layout: None, .. },
                ..
            }]
        );
    }
}

#[tokio::test]
async fn an_append_continues_its_chain_and_preserves_earlier_revisions() {
    let (_directory, store, mut engine, context) = setup().await;
    let (_, original) = folded_file(&store, &mut engine, &context, b"hello").await;
    let first_span = folded_key(&store, &original).await;
    engine.invalidate_projection();
    publish(
        &mut engine,
        &context,
        request("append", vec![append("/file-0", b" world")]),
    )
    .await
    .expect("append");

    let namespace_id = engine.namespace.namespace_id.clone();
    assert_eq!(
        newest_pieces(&store, &namespace_id).await,
        vec![WalInlineContent {
            content_id: original.content_id.clone(),
            offset: 5,
            bytes: b" world".to_vec(),
        }]
    );
    assert_eq!(
        current_ref(&store, &namespace_id, "/file-0").await,
        ContentRef::blob_v1(
            original.content_id.clone(),
            b"hello world",
            loonfs_types::ChecksumAlgorithm::Crc64nvme
        )
    );
    for _ in ["before the fold", "after the fold"] {
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(2)).await,
            b"hello world"
        );
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(1)).await,
            b"hello"
        );
        engine.fold().await.expect("fold");
    }
    assert_eq!(
        store
            .get(&first_span, None)
            .await
            .expect("get")
            .expect("object"),
        b"hello".as_slice()
    );
}

#[tokio::test]
async fn appends_in_one_commit_chain_in_operation_order_after_a_put() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let value = inline(Bytes::from_static(b"ab"));
    let mut chain = request(
        "chain",
        vec![
            put("/log", value.content_ref()),
            append("/log", b"cd"),
            append("/log", b"ef"),
            append("/log", b"g"),
        ],
    );
    chain.inline_content.push(value.clone());
    let committed = publish(&mut engine, &context, chain).await.expect("chain");
    let value = committed_values(&committed, vec![value]).remove(0);

    let content_id = &value.content_ref().content_id;
    let pieces = newest_pieces(&store, &namespace_id).await;
    assert_eq!(
        pieces
            .iter()
            .map(|piece| (&piece.content_id, piece.offset, piece.bytes.as_slice()))
            .collect::<Vec<_>>(),
        [(0, "ab"), (2, "cd"), (4, "ef"), (6, "g")].map(|(offset, bytes)| (
            content_id,
            offset,
            bytes.as_bytes()
        ))
    );
    for (revision_no, expected) in [(1, "ab"), (2, "abcd"), (3, "abcdef"), (4, "abcdefg")] {
        assert_eq!(
            revision_bytes(&store, &namespace_id, "/log", revision_no).await,
            expected.as_bytes()
        );
    }
}

#[tokio::test]
async fn an_append_to_a_restored_revision_starts_a_new_chain_from_it() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (_, original) = folded_file(&store, &mut engine, &context, b"one").await;
    engine.invalidate_projection();
    for (commit_id, operation) in [
        ("two", append("/file-0", b"two")),
        (
            "restore",
            FilesystemOperation::RestoreRevision {
                path: AbsolutePath::parse("/file-0").expect("path"),
                source_revision_no: RevisionNo(1),
            },
        ),
        ("three", append("/file-0", b"three")),
    ] {
        publish(&mut engine, &context, request(commit_id, vec![operation]))
            .await
            .expect(commit_id);
    }

    let pieces = newest_pieces(&store, &namespace_id).await;
    let [piece] = pieces.as_slice() else {
        panic!("expected one piece, got {pieces:?}");
    };
    assert_ne!(piece.content_id, original.content_id);
    assert_eq!(piece.offset, 3);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let carried = view
        .metadata_view()
        .content_layout(&piece.content_id)
        .await
        .expect("layout")
        .expect("carried layout");
    assert_eq!(carried.size_bytes, 3);
    assert_eq!(carried.layout.extents[0].content_id, original.content_id);
    for _ in ["before the fold", "after the fold"] {
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(4)).await,
            b"onethree"
        );
        assert_eq!(
            read_file(&store, &namespace_id, RevisionNo(2)).await,
            b"onetwo"
        );
        engine.fold().await.expect("fold");
    }
}

#[tokio::test]
async fn each_fresh_chain_in_one_commit_carries_the_layout_of_its_own_base() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let originals = [
        inline(Bytes::from_static(b"one")),
        inline(Bytes::from_static(b"four")),
    ];
    let files = publish_values(&mut engine, &context, candidate("file", originals.to_vec())).await;
    let originals = [0, 1].map(|index| files[index].clone());
    engine.fold().await.expect("fold");
    engine.invalidate_projection();
    let paths = ["/file-0", "/file-1"];
    let restore = |path| FilesystemOperation::RestoreRevision {
        path: AbsolutePath::parse(path).expect("path"),
        source_revision_no: RevisionNo(1),
    };
    for (commit_id, operations) in [
        ("two", paths.map(|path| append(path, b"two"))),
        ("restore", paths.map(restore)),
    ] {
        publish(
            &mut engine,
            &context,
            request(commit_id, Vec::from(operations)),
        )
        .await
        .expect(commit_id);
    }
    let value = inline(Bytes::from_static(b"new"));
    let mut both = request(
        "both",
        vec![
            append("/file-0", b"!"),
            append("/file-1", b"?"),
            put("/new", value.content_ref()),
        ],
    );
    both.inline_content.push(value.clone());
    publish(&mut engine, &context, both).await.expect("both");
    let value = value.with_content_id(current_ref(&store, &namespace_id, "/new").await.content_id);

    let key = store
        .list_prefix(&wal_prefix(&namespace_id))
        .await
        .expect("list WAL")
        .pop()
        .expect("WAL key");
    let bytes = store.get(&key, None).await.expect("get").expect("WAL");
    let wal = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL");
    let layouts = wal.payload().records()[0]
        .deltas
        .iter()
        .filter_map(|delta| match &delta.delta {
            WalDelta::AppendFileRevision {
                content_ref,
                layout,
                ..
            } => Some((content_ref.clone(), layout.clone())),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(layouts.len(), 3);
    for (path, original, appended) in [
        ("/file-0", &originals[0], "one!"),
        ("/file-1", &originals[1], "four?"),
    ] {
        let fresh = current_ref(&store, &namespace_id, path).await;
        assert_ne!(fresh.content_id, original.content_ref().content_id);
        let (_, layout) = layouts
            .iter()
            .find(|(content_ref, _)| *content_ref == fresh)
            .expect("a revision of the fresh chain");
        let layout = layout.as_ref().expect("a carried layout");
        assert_eq!(layout.size_bytes(), original.content_ref().size_bytes);
        assert!(layout
            .extents
            .iter()
            .all(|extent| extent.content_id == original.content_ref().content_id));
        assert_eq!(
            revision_bytes(&store, &namespace_id, path, 4).await,
            appended.as_bytes()
        );
    }
    assert!(layouts.contains(&(value.content_ref().clone(), None)));
}

#[tokio::test]
async fn append_guards_name_the_inode_and_revision_they_require() {
    let (_directory, store, mut engine, context) = setup().await;
    let (inode_id, _) = folded_file(&store, &mut engine, &context, b"log").await;
    engine.invalidate_projection();
    let guarded = |expected_inode_id, expected_revision_no| FilesystemOperation::AppendFile {
        path: AbsolutePath::parse("/file-0").expect("path"),
        inline_content: b"!".to_vec(),
        expected_inode_id,
        expected_revision_no,
    };
    let by_inode = |expected_revision_no| FilesystemOperation::AppendFileByInode {
        inode_id,
        inline_content: b"?".to_vec(),
        expected_revision_no,
    };
    for (name, operation, code) in [
        (
            "stale",
            guarded(Some(inode_id), Some(RevisionNo(2))),
            ErrorCode::StaleRevision,
        ),
        (
            "other-inode",
            guarded(Some(InodeId(99)), None),
            ErrorCode::PathConflict,
        ),
        (
            "revision-alone",
            guarded(None, Some(RevisionNo(1))),
            ErrorCode::InvalidRequest,
        ),
        (
            "stale-by-inode",
            by_inode(Some(RevisionNo(2))),
            ErrorCode::StaleRevision,
        ),
    ] {
        store.reset();
        let error = publish(&mut engine, &context, request(name, vec![operation]))
            .await
            .expect_err(name);
        assert_eq!(error.code(), code, "{name}: {error}");
        assert_no_writes(&store);
    }
    for (name, operation) in [
        ("current", guarded(Some(inode_id), Some(RevisionNo(1)))),
        ("current-by-inode", by_inode(Some(RevisionNo(2)))),
    ] {
        publish(&mut engine, &context, request(name, vec![operation]))
            .await
            .expect(name);
    }
    assert_eq!(
        read_file(&store, &engine.namespace.namespace_id, RevisionNo(3)).await,
        b"log!?"
    );
}

#[tokio::test]
async fn appends_name_an_existing_file() {
    let (_directory, store, mut engine, context) = setup().await;
    folded_file(&store, &mut engine, &context, b"file").await;
    engine.invalidate_projection();
    publish(
        &mut engine,
        &context,
        request(
            "directory",
            vec![FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse("/directory").expect("path"),
                parents: false,
            }],
        ),
    )
    .await
    .expect("directory");
    let by_inode = |inode_id| FilesystemOperation::AppendFileByInode {
        inode_id,
        inline_content: b"bytes".to_vec(),
        expected_revision_no: None,
    };
    for (name, operation, code) in [
        (
            "to-directory",
            append("/directory", b"bytes"),
            ErrorCode::WrongKind,
        ),
        (
            "missing",
            append("/missing", b"bytes"),
            ErrorCode::PathNotFound,
        ),
        (
            "root",
            by_inode(loonfs_types::ROOT_INODE_ID),
            ErrorCode::InvalidRequest,
        ),
        (
            "missing-inode",
            by_inode(InodeId(99)),
            ErrorCode::InodeNotFound,
        ),
    ] {
        store.reset();
        let error = publish(&mut engine, &context, request(name, vec![operation]))
            .await
            .expect_err(name);
        assert_eq!(error.code(), code, "{name}: {error}");
        assert_no_writes(&store);
    }
}

#[tokio::test]
async fn empty_and_oversized_appends_are_refused_before_planning() {
    let (_directory, store, mut engine, context) = setup().await;
    let empty = request("empty", vec![append("/missing", b"")]);
    let oversized = request(
        "oversized",
        vec![
            append("/missing", b"x"),
            append("/missing", &vec![0; MAX_WAL_INLINE_CONTENT_BYTES + 1]),
        ],
    );
    store.reset();
    match publish(&mut engine, &context, empty).await {
        Err(CoreError::FailedOperation {
            operation_index: 0,
            error: source,
        }) if matches!(
            *source,
            CoreError::InvalidCommitField {
                field: "inline_content",
                ..
            }
        ) => {}
        other => panic!("expected an empty append to be refused, got {other:?}"),
    }
    match publish(&mut engine, &context, oversized).await {
        Err(
            error @ CoreError::FailedOperation {
                operation_index: 1, ..
            },
        ) => assert_eq!(error.code(), ErrorCode::ContentTooLarge),
        other => panic!("expected an oversized append to be refused, got {other:?}"),
    }
    assert_no_writes(&store);
}

#[tokio::test]
async fn an_append_retry_replays_and_changed_bytes_conflict() {
    let (_directory, store, mut engine, context) = setup().await;
    folded_file(&store, &mut engine, &context, b"log").await;
    engine.invalidate_projection();
    let committed = publish(
        &mut engine,
        &context,
        request("retry", vec![append("/file-0", b"+")]),
    )
    .await
    .expect("append");
    store.reset();
    assert_eq!(
        publish(
            &mut engine,
            &context,
            request("retry", vec![append("/file-0", b"+")]),
        )
        .await
        .expect("replay"),
        committed
    );
    assert_matches!(
        publish(
            &mut engine,
            &context,
            request("retry", vec![append("/file-0", b"-")]),
        )
        .await,
        Err(CoreError::CommitIdReuseConflict { .. })
    );
    assert_no_writes(&store);
    assert_eq!(
        read_file(&store, &engine.namespace.namespace_id, RevisionNo(2)).await,
        b"log+"
    );
}

/// A direct upload records only what its provider reports: a CRC-64/NVME
/// on S3, a CRC-32C on GCS.
#[tokio::test]
async fn appends_reject_a_base_in_another_store_algorithm() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (inode_id, _) = folded_file(&store, &mut engine, &context, b"seed").await;
    for (revision_no, checksum) in [
        (2, Checksum::crc64nvme(b"direct")),
        (4, Checksum::crc32c(b"direct")),
    ] {
        let content_id = ContentId::generate();
        let pool_id = pool_id(&store).await;
        store
            .put(
                &content_blob(&pool_id, &content_id),
                Bytes::from_static(b"direct"),
                PutMode::CreateIfAbsent,
            )
            .await
            .expect("direct upload");
        crate::test_support::namespace_store(&store, &namespace_id)
            .append_wal_commit(
                vec![crate::test_support::file_revision_delta(
                    inode_id,
                    RevisionNo(revision_no),
                    ContentRef {
                        kind: ContentRefKind::BlobV1,
                        content_id: content_id.clone(),
                        size_bytes: 6,
                        checksum: checksum.clone(),
                    },
                    Some(loonfs_types::ContentLayout {
                        creator_namespace_id: namespace_id.clone(),
                        inline_extent_bytes: 0,
                        extents: vec![loonfs_types::ContentExtent {
                            content_id,
                            object: loonfs_types::ExtentObject::Whole {},
                            object_bytes: 6,
                            object_checksum: checksum.clone(),
                            offset: 0,
                            length: 6,
                        }],
                    }),
                )],
                Vec::new(),
            )
            .await
            .expect("commit the upload");
        engine.invalidate_projection();
        store.reset();
        let appended = publish(
            &mut engine,
            &context,
            request(
                &format!("append-{revision_no}"),
                vec![append("/file-0", b"+tail")],
            ),
        )
        .await;
        if revision_no == 2 {
            appended.expect("append to a CRC-64/NVME");
            assert_eq!(
                current_ref(&store, &namespace_id, "/file-0").await.checksum,
                Checksum::crc64nvme(b"direct+tail")
            );
            for _ in ["before the fold", "after the fold"] {
                assert_eq!(
                    read_file(&store, &namespace_id, RevisionNo(3)).await,
                    b"direct+tail"
                );
                engine.fold().await.expect("fold");
            }
        } else {
            let error = appended.expect_err("wrong store algorithm");
            assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
            assert_no_writes(&store);
        }
    }
}

#[tokio::test]
async fn a_copy_appends_from_its_revision_checksums_under_a_fresh_chain_id() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let (_, original) = folded_file(&store, &mut engine, &context, b"hello").await;
    engine.invalidate_projection();
    publish(
        &mut engine,
        &context,
        request(
            "copy",
            vec![FilesystemOperation::CopyPath {
                source_path: AbsolutePath::parse("/file-0").expect("path"),
                destination_path: AbsolutePath::parse("/copy").expect("path"),
                precondition: Default::default(),
            }],
        ),
    )
    .await
    .expect("copy");
    publish(
        &mut engine,
        &context,
        request("original", vec![append("/file-0", b"!")]),
    )
    .await
    .expect("append original");
    engine.fold().await.expect("fold");
    engine.invalidate_projection();
    store.reset();
    publish(
        &mut engine,
        &context,
        request("copied", vec![append("/copy", b"?")]),
    )
    .await
    .expect("append copy");
    assert!(store
        .snapshot()
        .iter()
        .all(|operation| loonfs_objectstore::layout::content_id_of(operation.key()).is_none()));
    let reference = current_ref(&store, &namespace_id, "/copy").await;
    assert_ne!(reference.content_id, original.content_id);
    assert_eq!(reference.checksum, Checksum::crc64nvme(b"hello?"));
}

fn copy(source: &str, destination: &str) -> FilesystemOperation {
    FilesystemOperation::CopyPath {
        source_path: AbsolutePath::parse(source).expect("source"),
        destination_path: AbsolutePath::parse(destination).expect("destination"),
        precondition: Default::default(),
    }
}

#[tokio::test]
async fn a_fresh_chain_shares_folded_and_materialized_extents_without_copying_bytes() {
    for folded in [false, true] {
        for scope in ["commit", "batch", "tail"] {
            let (_directory, store, mut engine, context) = setup().await;
            let namespace_id = engine.namespace.namespace_id.clone();
            let prefix = vec![b'a'; MAX_WAL_INLINE_CONTENT_BYTES / 2];
            let resident = vec![b'b'; MAX_WAL_INLINE_CONTENT_BYTES / 2 + 10];
            let suffix = vec![b'?'; MAX_WAL_INLINE_CONTENT_BYTES];
            let mut value = inline(Bytes::copy_from_slice(&prefix));
            if folded {
                value = publish_values(&mut engine, &context, candidate("file", vec![value]))
                    .await
                    .remove(0);
                engine.fold().await.expect("fold prefix");
                engine.invalidate_projection();
            }
            let mut operations = Vec::new();
            if !folded {
                operations.push(put("/file-0", value.content_ref()));
            }
            operations.extend([
                append("/file-0", &resident),
                copy("/file-0", "/copy"),
                append("/copy", b"!"),
                append("/file-0", &suffix),
            ]);
            store.reset();
            let mut candidates = if scope == "commit" {
                vec![request("branches", operations)]
            } else {
                operations
                    .into_iter()
                    .enumerate()
                    .map(|(index, operation)| request(&format!("branch-{index}"), vec![operation]))
                    .collect::<Vec<_>>()
            };
            if !folded {
                candidates[0].inline_content.push(value.clone());
            }
            let mut commits = Vec::new();
            if scope == "tail" {
                for candidate in candidates {
                    commits.push(
                        publish(&mut engine, &context, candidate)
                            .await
                            .expect("branch"),
                    );
                }
            } else {
                let results = engine
                    .publish_batch_alone(candidates, &context.clock())
                    .await
                    .results;
                for result in results {
                    commits.push(result.expect("branch"));
                }
            }
            if !folded {
                value = committed_values(&commits[0], vec![value]).remove(0);
            }
            let fresh = current_ref(&store, &namespace_id, "/file-0").await;
            let copied = current_ref(&store, &namespace_id, "/copy").await;
            assert_ne!(fresh.content_id, value.content_ref().content_id);
            assert_eq!(copied.content_id, value.content_ref().content_id);
            let pieces = newest_pieces(&store, &namespace_id)
                .await
                .into_iter()
                .filter(|piece| piece.content_id == fresh.content_id)
                .collect::<Vec<_>>();
            assert_eq!(pieces.len(), 1);
            assert_eq!(pieces[0].offset, (prefix.len() + resident.len()) as u64);
            assert_eq!(pieces[0].bytes, suffix);
            let namespace = crate::test_support::namespace_store(&store, &namespace_id);
            let view = namespace.load_current_metadata_view().await.expect("view");
            let carried = view
                .metadata_view()
                .content_layout(&fresh.content_id)
                .await
                .expect("layout");
            let carried = carried.expect("base layout").layout;
            assert_eq!(carried.size_bytes(), (prefix.len() + resident.len()) as u64);
            assert!(carried
                .extents
                .iter()
                .all(|extent| extent.content_id == value.content_ref().content_id));
            let original_bytes =
                [prefix.as_slice(), resident.as_slice(), suffix.as_slice()].concat();
            let copied_bytes = [prefix.as_slice(), resident.as_slice(), b"!"].concat();
            for after_fold in [false, true] {
                if after_fold {
                    engine.fold().await.expect("fold both chains");
                }
                assert_eq!(
                    revision_bytes(&store, &namespace_id, "/file-0", 3).await,
                    original_bytes
                );
                assert_eq!(
                    revision_bytes(&store, &namespace_id, "/copy", 2).await,
                    copied_bytes
                );
            }
            let namespace = crate::test_support::namespace_store(&store, &namespace_id);
            let view = namespace
                .load_current_metadata_view()
                .await
                .expect("folded view");
            let row = view
                .metadata_view()
                .content_layout(&fresh.content_id)
                .await
                .expect("layout")
                .expect("folded layout");
            // The fold in the fresh chain's creator merges the carried extents
            // into the suffix's extent when the newest carried extent takes
            // its whole object, because the suffix is longer than each of
            // them, and keeps every carried extent otherwise.
            let newest = carried.extents.last().expect("a carried extent");
            let whole = newest.offset == 0 && newest.length == newest.object_bytes;
            let kept = if whole { 0 } else { carried.extents.len() };
            assert_eq!(row.layout.extents.len(), kept + 1);
            assert_eq!(&row.layout.extents[..kept], &carried.extents[..kept]);
            let extent = row.layout.extents.last().expect("new extent");
            assert_eq!(extent.content_id, fresh.content_id);
            let key =
                crate::storage::content_location::extent_object_key(&pool_id(&store).await, extent);
            let start = if whole { 0 } else { carried.size_bytes() };
            assert_eq!(
                store.get(&key, None).await.expect("get").expect("object"),
                original_bytes[loonfs_types::usize_from_u64(start)..]
            );
        }
    }
}

#[tokio::test]
async fn a_fresh_chains_commit_size_does_not_grow_with_resident_base_bytes() {
    let mut sizes = Vec::new();
    for count in [1, 16] {
        let (_directory, store, mut engine, context) = setup().await;
        let namespace_id = engine.namespace.namespace_id.clone();
        let bytes = vec![b'x'; MAX_WAL_INLINE_CONTENT_BYTES];
        let mut base = candidate("base", vec![inline(Bytes::copy_from_slice(&bytes))]);
        base.intent_mut()
            .operations
            .extend((1..count).map(|_| append("/base-0", &bytes)));
        publish(&mut engine, &context, base).await.expect("base");
        publish(
            &mut engine,
            &context,
            request(
                "copy",
                vec![copy("/base-0", "/copy"), append("/base-0", b"!")],
            ),
        )
        .await
        .expect("copy");
        publish(
            &mut engine,
            &context,
            request("append", vec![append("/copy", b"?")]),
        )
        .await
        .expect("fresh chain");
        let key = store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("list WAL")
            .pop()
            .expect("WAL key");
        let bytes = store.get(&key, None).await.expect("get WAL").expect("WAL");
        let wal = decode_wal_object_envelope_zstd(&bytes).expect("decode");
        let record = &wal.payload().records()[0];
        assert_eq!(record.inline_content.len(), 1);
        assert_eq!(record.inline_content[0].bytes, b"?");
        assert_eq!(
            record.inline_content[0].offset,
            (count * MAX_WAL_INLINE_CONTENT_BYTES) as u64
        );
        sizes.push(
            loonfs_types::format::wal::encode_wal_object_envelope_zstd(wal.into_payload())
                .expect("encode WAL")
                .document_bytes(),
        );
    }
    assert_eq!(sizes[0], sizes[1]);
}

#[tokio::test]
async fn a_fresh_chain_with_missing_resident_base_bytes_writes_nothing() {
    let (_directory, store, mut engine, context) = setup().await;
    let namespace_id = engine.namespace.namespace_id.clone();
    let value = publish_values(
        &mut engine,
        &context,
        candidate("file", vec![inline(Bytes::from_static(b"abc"))]),
    )
    .await
    .remove(0);
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace.load_current_metadata_view().await.expect("view");
    let inode_id = view
        .resolve_path(
            "/file-0",
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("file")
        .inode_id;
    for (revision_no, whole, offset) in [
        (2, b"abcdefghij".as_slice(), 9),
        (3, b"abcdefghi".as_slice(), 6),
    ] {
        commit_piece(
            &store,
            &namespace_id,
            (inode_id, RevisionNo(revision_no)),
            &value.content_ref().content_id,
            whole,
            offset,
            Some(loonfs_types::ContentLayout {
                creator_namespace_id: namespace_id.clone(),
                inline_extent_bytes: 0,
                extents: vec![loonfs_types::ContentExtent {
                    content_id: value.content_ref().content_id.clone(),
                    object: loonfs_types::ExtentObject::Whole {},
                    object_bytes: offset as u64,
                    object_checksum: Checksum::crc64nvme(whole),
                    offset: 0,
                    length: offset as u64,
                }],
            }),
        )
        .await;
    }
    engine.invalidate_projection();
    store.reset();
    let error = publish(
        &mut engine,
        &context,
        request("missing", vec![append("/file-0", b"!")]),
    )
    .await
    .expect_err("missing base bytes");
    assert_matches!(
        error,
        CoreError::FailedOperation { error: source, .. } if matches!(
            *source,
            CoreError::NamespaceCorrupt(ref message)
                if message.contains(value.content_ref().content_id.as_str())
                    && message.contains("offset 3")
        )
    );
    assert_no_writes(&store);
}
