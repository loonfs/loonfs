//! Inline publication, retry identity, admission, fold, and append contracts.

mod append;
mod fold;
mod gc;
mod inline_extents;
mod layouts;
mod read;
mod retention;
mod retry_gc;

use super::*;
use crate::manifest::FoldWalOutcome;
use crate::test_support::WriterAt;
use bytes::Bytes;
use loonfs_objectstore::keys::wal_prefix;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::stores::{KeyPredicate, RecordedOperation, RecordingStore};
use loonfs_types::format::wal::{decode_wal_object_envelope_zstd, WalDelta, WalInlineContent};
use loonfs_types::options::AttributeInclusion;
use loonfs_types::PathEntryKind;
use loonfs_types::{
    AbsolutePath, ContentRef, DestinationBehavior, InodeId, PoolId, RevisionNo, WriterId,
};
use std::assert_matches;

/// A commit engine over the recording store that [`setup`] returns.
type RecordingEngine = NamespaceCommitEngine<Arc<RecordingStore<LocalFsStore>>>;

async fn setup() -> (
    tempfile::TempDir,
    Arc<RecordingStore<LocalFsStore>>,
    RecordingEngine,
    WriterAt,
) {
    let directory = tempfile::tempdir().expect("directory");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let namespace_id = namespace_id();
    let context = WriterAt {
        writer_id: WriterId::parse("writer").expect("writer"),
        now_ms: 1_000,
    };
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(Arc::clone(&store), &namespace_id),
        context.writer_id.clone(),
    );
    engine.load_position_alone().await.expect("acquire writer");
    store.reset();
    (directory, store, engine, context)
}

/// The namespace that [`setup`] creates.
fn namespace_id() -> NamespaceId {
    NamespaceId::parse("inline").expect("namespace")
}

/// Returns the pool of the namespace that [`setup`] creates, which the test
/// reads from the inner store so that `store` records no request.
async fn pool_id(store: &RecordingStore<LocalFsStore>) -> PoolId {
    crate::test_support::load_pool_id(store.inner(), &namespace_id()).await
}

fn inline(bytes: Bytes) -> InlineContent {
    InlineContent::new(
        ContentId::generate(),
        bytes,
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    )
}

fn put(path: &str, content_ref: &ContentRef) -> FilesystemOperation {
    FilesystemOperation::PutFile {
        path: AbsolutePath::parse(path).expect("path"),
        content: loonfs_types::FileContent::Ref(content_ref.clone()),
        behavior: DestinationBehavior::NoReplace,
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

fn candidate(commit_id: &str, values: Vec<InlineContent>) -> CommitCandidate {
    CommitCandidate::with_inline_content(
        CommitIntent {
            commit_id: CommitId::parse(commit_id).expect("commit"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations: values
                .iter()
                .enumerate()
                .map(|(index, value)| put(&format!("/{commit_id}-{index}"), value.content_ref()))
                .collect(),
        },
        Vec::new(),
        values,
    )
}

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

fn copy(source: &str, destination: &str) -> FilesystemOperation {
    FilesystemOperation::CopyPath {
        source_path: AbsolutePath::parse(source).expect("source"),
        destination_path: AbsolutePath::parse(destination).expect("destination"),
        precondition: Default::default(),
    }
}

fn restore(path: &str, source_revision_no: u64) -> FilesystemOperation {
    FilesystemOperation::RestoreRevision {
        path: AbsolutePath::parse(path).expect("path"),
        source_revision_no: RevisionNo(source_revision_no),
    }
}

/// Returns `values` under the content IDs that `commit` assigned them, where
/// the commit's file events refer to `values` in order.
fn committed_values(commit: &Commit, values: Vec<InlineContent>) -> Vec<InlineContent> {
    let mut references = commit.events.iter().filter_map(|event| match event {
        loonfs_types::FilesystemEvent::FileCreated { content_ref, .. }
        | loonfs_types::FilesystemEvent::ContentChanged { content_ref, .. } => Some(content_ref),
        _ => None,
    });
    values
        .into_iter()
        .map(|value| {
            let content_ref = references
                .next()
                .expect("the commit has a file event for each value");
            assert_eq!(
                (content_ref.size_bytes, &content_ref.checksum),
                (
                    value.content_ref().size_bytes,
                    &value.content_ref().checksum
                ),
                "the commit's events refer to its values in order"
            );
            value.with_content_id(content_ref.content_id.clone())
        })
        .collect()
}

/// Publishes `candidate`, whose operations put its inline values in order,
/// and returns the values under the content IDs that the commit assigned
/// them.
async fn publish_values<S: ObjectStore>(
    engine: &mut NamespaceCommitEngine<S>,
    context: &WriterAt,
    candidate: CommitCandidate,
) -> Vec<InlineContent> {
    let values = candidate.inline_content().to_vec();
    let commit = publish(engine, context, candidate)
        .await
        .expect("publish inline values");
    committed_values(&commit, values)
}

async fn publish<S: ObjectStore>(
    engine: &mut NamespaceCommitEngine<S>,
    context: &WriterAt,
    candidate: CommitCandidate,
) -> Result<Commit> {
    engine
        .publish_batch_alone([candidate], &context.clock())
        .await
        .results
        .pop()
        .expect("result")
        .map(|recorded| recorded.into_commit())
}

/// Publishes `bytes` inline at `/file-0` and folds it into its object, with
/// an inline threshold of 0 for that fold.
async fn folded_file(
    store: &RecordingStore<LocalFsStore>,
    engine: &mut RecordingEngine,
    context: &WriterAt,
    bytes: &[u8],
) -> (InodeId, ContentRef) {
    let content_ref = publish_values(
        engine,
        context,
        candidate("file", vec![inline(Bytes::copy_from_slice(bytes))]),
    )
    .await
    .remove(0)
    .content_ref()
    .clone();
    fold_to_objects(engine).await;
    let inode_id = crate::test_support::namespace_store(store, &engine.namespace.namespace_id)
        .load_current_metadata_view()
        .await
        .expect("view")
        .resolve_path(
            "/file-0",
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("entry")
        .inode_id;
    (inode_id, content_ref)
}

/// Folds the tail of `engine` with an inline threshold of 0, so that the
/// fold writes every chain with new bytes to an object, and keeps the
/// engine's threshold for its later folds.
async fn fold_to_objects(engine: &mut RecordingEngine) -> crate::FoldedWalTail {
    let threshold = std::mem::replace(&mut engine.namespace.inline_content_threshold_bytes, 0);
    let folded = engine.fold().await;
    engine.namespace.inline_content_threshold_bytes = threshold;
    folded.expect("fold")
}

/// Commits `whole[offset..]` as the one entry of `content_id`, with a
/// revision of `file` naming all of `whole`, as an append writes them.
async fn commit_piece(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    file: (InodeId, RevisionNo),
    content_id: &ContentId,
    whole: &[u8],
    offset: usize,
    layout: Option<loonfs_types::ContentLayout>,
) -> ContentRef {
    let layout = if offset > 0 && layout.is_none() {
        let namespace = crate::test_support::namespace_store(store, namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("base view");
        let base = ContentRef::blob_v1(
            content_id.clone(),
            &whole[..offset],
            store.checksum_algorithm(),
        );
        let content = view.wal_tail().content(&base);
        Some(
            crate::storage::tail_content::materialize_content_layout(
                crate::storage::tail_content::ContentWrites::new(
                    store,
                    &crate::test_support::content_writes(),
                    view.head(),
                ),
                &view.metadata_view(),
                content.as_ref(),
                &base,
                crate::storage::tail_content::CombinePolicy::OwnExtents,
            )
            .await
            .expect("base layout"),
        )
    } else {
        layout
    };
    let content_ref = ContentRef::blob_v1(content_id.clone(), whole, store.checksum_algorithm());
    crate::test_support::namespace_store(store, namespace_id)
        .append_wal_commit(
            vec![WalDelta::AppendFileRevision {
                inode_id: file.0,
                parent_inode_id: loonfs_types::ROOT_INODE_ID,
                name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
                display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
                bind_position: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: loonfs_types::CommitSeq(1),
                    delta_index: 0,
                },
                child_created_by: loonfs_types::ActorId::loonfs(),
                child_created_at_ms: 0,
                revision_no: file.1,
                content_ref: content_ref.clone(),
                layout,
                append_offset: None,
            }],
            vec![WalInlineContent {
                content_id: content_id.clone(),
                offset: offset as u64,
                bytes: whole[offset..].to_vec(),
            }],
        )
        .await
        .expect("commit piece");
    content_ref
}

/// Returns the commit records of the namespace's newest WAL object.
async fn newest_records(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
) -> Vec<loonfs_types::format::wal::WalCommitPayload> {
    let key = store
        .list_prefix(&wal_prefix(namespace_id))
        .await
        .expect("list WAL")
        .pop()
        .expect("a WAL object");
    let bytes = store.get(&key, None).await.expect("get").expect("WAL");
    let wal = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL");
    wal.payload().records().to_vec()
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

async fn read_file(
    store: &RecordingStore<LocalFsStore>,
    namespace_id: &NamespaceId,
    revision_no: RevisionNo,
) -> Vec<u8> {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("view")
        .read_file_revision_bytes(
            "/file-0",
            revision_no,
            None,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("read")
        .bytes
}

/// Returns the key of the object that a write of the whole value of
/// `content_ref` stored: the chain's one span object, or the whole object for
/// zero bytes.
async fn folded_key(store: &RecordingStore<LocalFsStore>, content_ref: &ContentRef) -> String {
    let pool_id = pool_id(store).await;
    if content_ref.size_bytes == 0 {
        return loonfs_objectstore::keys::content_blob(&pool_id, &content_ref.content_id);
    }
    let keys =
        crate::test_support::span_object_keys(store, &pool_id, &content_ref.content_id).await;
    let [key] = <[String; 1]>::try_from(keys).expect("the value should have one span object");
    key
}

/// Selects the keys of the span objects of the chain of `content_ref`, which
/// a fold writes for a value of more than zero bytes.
async fn span_keys(store: &RecordingStore<LocalFsStore>, content_ref: &ContentRef) -> KeyPredicate {
    KeyPredicate::prefix(format!(
        "{}-",
        loonfs_objectstore::keys::content_blob(&pool_id(store).await, &content_ref.content_id)
    ))
}

fn assert_no_writes(store: &RecordingStore<LocalFsStore>) {
    let counts = store.counts();
    assert_eq!(counts.puts, 0);
    assert_eq!(counts.compare_and_swaps, 0);
    assert_eq!(counts.deletes, 0);
}

#[tokio::test]
async fn inline_publication_writes_only_wal_and_replays_metadata_in_entry_order() {
    let (_directory, store, mut engine, context) = setup().await;
    let values = vec![
        inline(Bytes::from_static(b"first")),
        inline(Bytes::from_static(b"second")),
        inline(Bytes::new()),
    ];
    let mut candidate = candidate("publish", values.clone());
    candidate.inline_content.reverse();
    let commit = publish(&mut engine, &context, candidate.clone())
        .await
        .expect("publish");
    let values = committed_values(&commit, values);
    assert_eq!(store.counts().puts, 1);
    assert_eq!(store.counts().compare_and_swaps, 0);
    assert_eq!(store.counts().deletes, 0);
    let key = store
        .snapshot()
        .into_iter()
        .find_map(|operation| match operation {
            RecordedOperation::Put { key, .. } => Some(key),
            _ => None,
        })
        .expect("WAL put");
    assert!(key.starts_with(&wal_prefix(&engine.namespace.namespace_id)));
    let bytes = store
        .get(&key, None)
        .await
        .expect("get WAL")
        .expect("WAL exists");
    let wal_object = decode_wal_object_envelope_zstd(&bytes).expect("decode WAL");
    let record = &wal_object.payload().records()[0];
    assert_eq!(record.inline_content.len(), values.len());
    for (entry, value) in record.inline_content.iter().zip(values.iter().rev()) {
        assert_eq!(entry.content_id, value.content_ref().content_id);
        assert_eq!(entry.offset, 0);
        assert_eq!(entry.bytes.as_slice(), value.bytes().as_ref());
        let expected_reference = value.content_ref();
        assert!(record.deltas.iter().any(|delta| {
            matches!(
                &delta.delta,
                WalDelta::AppendFileRevision { content_ref, .. }
                    if content_ref == expected_reference
            )
        }));
    }
    let namespace = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id);
    let reader = namespace
        .load_current_metadata_view()
        .await
        .expect("fresh reader");
    for (index, value) in values.iter().enumerate() {
        let entry = reader
            .resolve_path(
                &format!("/publish-{index}"),
                AttributeInclusion::Omit,
                &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
            )
            .await
            .expect("stat");
        assert_matches!(
            entry.kind,
            PathEntryKind::File { content_ref: Some(content_ref), .. }
                if content_ref == *value.content_ref()
        );
    }
}

#[tokio::test]
async fn inline_retry_identity_uses_bytes_and_distinguishes_staged_content() {
    let (_directory, store, mut engine, context) = setup().await;
    let original = inline(Bytes::from_static(b"hello"));
    let first = candidate("retry", vec![original.clone()]);
    let committed = publish(&mut engine, &context, first.clone())
        .await
        .expect("publish");
    let retry = candidate("retry", vec![inline(Bytes::from_static(b"hello"))]);
    assert_ne!(
        first.inline_content[0].content_ref().content_id,
        retry.inline_content[0].content_ref().content_id
    );
    store.reset();
    assert_eq!(
        publish(&mut engine, &context, retry.clone())
            .await
            .expect("replay"),
        committed
    );
    let mut invalid_retry = retry;
    invalid_retry
        .inline_content
        .push(invalid_retry.inline_content[0].clone());
    assert_eq!(
        publish(&mut engine, &context, invalid_retry)
            .await
            .expect("receipt precedes content validation"),
        committed
    );
    let changed = candidate("retry", vec![inline(Bytes::from_static(b"other"))]);
    assert_matches!(
        publish(&mut engine, &context, changed).await,
        Err(CoreError::CommitIdReuseConflict { .. })
    );
    assert_no_writes(&store);

    let staged = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .store_bytes_as_content(b"hello")
        .await
        .expect("stage");
    let proof = PreparedContent::for_durable_content_write(
        engine.namespace.namespace_id.clone(),
        staged.content_ref().clone(),
    );
    let inline = InlineContent::new(
        staged.content_ref().content_id.clone(),
        Bytes::from_static(b"hello"),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let inline_candidate = candidate("forms", vec![inline]);
    let staged_candidate =
        CommitCandidate::prepared(inline_candidate.intent().clone(), vec![proof]);
    publish(&mut engine, &context, inline_candidate)
        .await
        .expect("inline publish");
    store.reset();
    assert_matches!(
        publish(&mut engine, &context, staged_candidate).await,
        Err(CoreError::CommitIdReuseConflict { .. })
    );
    assert_no_writes(&store);
}

#[tokio::test]
async fn invalid_inline_candidates_write_nothing() {
    let (_directory, store, mut engine, context) = setup().await;
    let value = inline(Bytes::from_static(b"value"));
    let mut unreferenced = candidate("unreferenced", vec![value.clone()]);
    unreferenced
        .inline_content
        .push(inline(Bytes::from_static(b"extra")));
    let duplicate = candidate("duplicate", vec![value.clone(), value]);
    let oversized = candidate(
        "oversized",
        vec![inline(Bytes::from(vec![
            0;
            MAX_WAL_INLINE_CONTENT_BYTES + 1
        ]))],
    );
    let excessive_total = candidate(
        "total",
        (0..=MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES)
            .map(|_| inline(Bytes::from(vec![0; MAX_WAL_INLINE_CONTENT_BYTES])))
            .collect(),
    );
    let staged = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
        .store_bytes_as_content(b"staged")
        .await
        .expect("stage");
    let different = InlineContent::new(
        staged.content_ref().content_id.clone(),
        Bytes::from_static(b"inline bytes"),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let mut request = candidate("mismatched", Vec::new()).intent().clone();
    request.operations = vec![
        put("/mismatched-0", different.content_ref()),
        put("/staged", staged.content_ref()),
    ];
    let mismatched = CommitCandidate::with_inline_content(
        request,
        vec![PreparedContent::for_durable_content_write(
            engine.namespace.namespace_id.clone(),
            staged.content_ref().clone(),
        )],
        vec![different],
    );
    let mut wrong_checksum = mismatched.clone();
    if let FilesystemOperation::PutFile {
        content: loonfs_types::FileContent::Ref(content_ref),
        ..
    } = &mut wrong_checksum.intent_mut().operations[0]
    {
        content_ref.checksum = loonfs_types::Checksum::crc32c(b"inline bytes");
    }
    for candidate in [
        unreferenced,
        duplicate,
        excessive_total,
        mismatched,
        wrong_checksum,
    ] {
        store.reset();
        assert_matches!(
            publish(&mut engine, &context, candidate).await,
            Err(CoreError::InvalidCommitRequest(_))
        );
        assert_no_writes(&store);
    }
    // An oversized value is refused with `content_too_large`, as an
    // oversized append is.
    store.reset();
    let error = publish(&mut engine, &context, oversized)
        .await
        .expect_err("an oversized inline value");
    assert_matches!(error, CoreError::InlineContentTooLarge { .. });
    assert_eq!(error.code(), loonfs_types::ErrorCode::ContentTooLarge);
    assert_no_writes(&store);
}

/// Checks that a replay after a reload rebuilds the tail that publication
/// built, and that a fold of that tail writes the nonempty values to inline
/// extents and the empty value to a layout alone, so it sends no content
/// request, and each value reads its bytes from the fold's manifest.
#[tokio::test]
async fn inline_tail_replay_matches_publication_and_folds_to_inline_extents() {
    let (_directory, store, mut engine, context) = setup().await;
    let directory = CommitCandidate::new(CommitIntent::single(
        CommitId::parse("directory").expect("commit"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse("/directory").expect("path"),
            parents: false,
        },
    ));
    publish(&mut engine, &context, directory)
        .await
        .expect("directory");
    assert_eq!(
        engine
            .fold()
            .await
            .expect("non-inline fold")
            .response
            .outcome,
        FoldWalOutcome::Published
    );
    engine.invalidate_projection();
    let mut last = None;
    let mut values = Vec::new();
    let names = ["first", "second", "empty"];
    for (name, bytes) in [
        ("first", Bytes::from_static(b"first")),
        ("second", Bytes::from_static(b"second")),
        ("empty", Bytes::new()),
    ] {
        let candidate = candidate(name, vec![inline(bytes)]);
        values.extend(publish_values(&mut engine, &context, candidate.clone()).await);
        last = Some(candidate);
    }
    let advanced = engine.writer_position().expect("projection");
    assert_eq!(advanced.tail.inline_bytes(), 11);
    let wal_before = store
        .list_prefix(&wal_prefix(&engine.namespace.namespace_id))
        .await
        .expect("list WAL");
    engine.invalidate_projection();
    store.reset();
    publish(&mut engine, &context, last.expect("last candidate"))
        .await
        .expect("replay after reload");
    let reloaded = engine.writer_position().expect("reloaded projection");
    assert_eq!(reloaded.tail, advanced.tail);
    assert_no_writes(&store);
    let folded_wal_no = advanced.read_basis().head.wal_no;
    let mut published = None;
    drop(reloaded);
    for index in 0..2 {
        // The first fold starts from the position before the reload, and the
        // second from the session's current position, as the session's next
        // fold does.
        let input = if index == 0 {
            advanced.clone()
        } else {
            engine.writer_position().expect("the session's position")
        };
        store.reset();
        let folded = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .fold_wal_tail_in_lane(
                &input,
                &engine.publication_lane(),
                &crate::time::OperationClock::start(0, Arc::new(StdMonotonicTimer::default())),
            )
            .await;
        if index == 0 {
            let folded = folded.expect("fold inline content");
            assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
            published = Some(folded.response.manifest_no);
            assert!(
                store
                    .snapshot()
                    .iter()
                    .all(
                        |operation| loonfs_objectstore::layout::content_id_of(operation.key())
                            .is_none()
                    ),
                "the fold sends no content request: {:?}",
                store.snapshot()
            );
            for (name, value) in names.iter().zip(&values) {
                let size = value.content_ref().size_bytes;
                let layout = crate::test_support::content_layout(
                    &store,
                    &engine.namespace.namespace_id,
                    &value.content_ref().content_id,
                )
                .await
                .expect("the fold writes a layout");
                if size == 0 {
                    assert_eq!(
                        (layout.extents.len(), layout.inline_extent_bytes),
                        (1, 0),
                        "{name}"
                    );
                    assert_eq!(
                        layout.extents[0].object,
                        loonfs_types::ExtentObject::Whole {}
                    );
                } else {
                    assert_eq!(
                        (layout.extents.len(), layout.inline_extent_bytes),
                        (0, size),
                        "{name}"
                    );
                }
                assert_eq!(
                    revision_bytes(
                        &store,
                        &engine.namespace.namespace_id,
                        &format!("/{name}-0"),
                        1
                    )
                    .await,
                    value.bytes().as_ref(),
                    "{name}"
                );
            }
        } else {
            // The session's next fold starts from its position, which the
            // first fold's manifest already covers, so it writes nothing: no
            // inline extent, no segment and no manifest.
            let folded = folded.expect("the second fold");
            assert_eq!(folded.response.outcome, FoldWalOutcome::AlreadyCurrent);
            assert_eq!(store.counts().puts, 0);
            assert_eq!(store.counts().compare_and_swaps, 0);
        }
        let manifest = crate::test_support::namespace_store(&store, &engine.namespace.namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest");
        assert_eq!(manifest.payload().folded_wal_no, folded_wal_no);
        assert_eq!(
            Some(manifest.manifest().manifest_no),
            published,
            "only the first fold publishes a manifest"
        );
        assert_eq!(
            store
                .list_prefix(&wal_prefix(&engine.namespace.namespace_id))
                .await
                .expect("WAL remains"),
            wal_before
        );
    }
}
