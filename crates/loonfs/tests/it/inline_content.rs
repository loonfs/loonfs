//! Downloads and appends of committed inline content.

use bytes::Bytes;
use loonfs::{AppendFileOptions, LoonFs, SharedObjectStore};
use loonfs_core::publish::{
    CommitCandidate, CommitIntent, FilesystemOperation, InlineContent, NamespaceCommitEngine,
};
use loonfs_objectstore::keys::content_prefix;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::{ObjectStore, ObjectStoreExtension};
use loonfs_test_support::stores::{KeyPredicate, OperationSelector, RecordingStore};
use loonfs_types::{
    AbsolutePath, CommitId, ContentId, ContentRef, DestinationBehavior, NamespaceId, RevisionNo,
};
use std::sync::Arc;

async fn publish_inline(store: &SharedObjectStore, namespace_id: &NamespaceId) -> ContentRef {
    let value = InlineContent::new(
        ContentId::generate(),
        Bytes::from_static(b"inline content"),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let request = CommitIntent::single(
        CommitId::generate(),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/file").expect("path"),
            content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    );
    let writer = loonfs_core::test_support::writer_at("inline-writer", 1_000);
    let candidate = CommitCandidate::with_inline_content(request, Vec::new(), vec![value]);
    let commit = NamespaceCommitEngine::new(
        loonfs_core::test_support::namespace_store(store, namespace_id),
        writer.writer_id.clone(),
    )
    .publish_batch_alone([candidate], &writer.clock())
    .await
    .results
    .pop()
    .expect("result")
    .expect("publish inline")
    .into_commit();
    match commit.events.as_slice() {
        [loonfs_types::FilesystemEvent::FileCreated { content_ref, .. }] => content_ref.clone(),
        events => panic!("expected one created file, got {events:?}"),
    }
}

#[tokio::test]
async fn reader_downloads_write_tail_content_by_path_and_inode() {
    let directory = tempfile::tempdir().expect("directory");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::content_blob(),
    ));
    let store: SharedObjectStore = recording.clone();
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("runtime-writer"))
        .metadata_cache(
            loonfs::MetadataCache::builder()
                .max_head_bytes(0)
                .max_wal_tail_bytes(0)
                .build(),
        )
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("reader");
    for by_inode in [false, true] {
        let namespace_id =
            NamespaceId::parse(if by_inode { "inode" } else { "path" }).expect("namespace");
        let namespace = reader.namespace(&namespace_id);
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("namespace");
        let content_ref = publish_inline(&store, &namespace_id).await;
        let inode_id = namespace.stat("/file").await.expect("entry").inode_id;
        recording.reset();
        let object_key = if by_inode {
            namespace
                .create_revision_download_by_inode(inode_id, RevisionNo(1))
                .await
                .expect("inode download")
                .ranges
                .remove(0)
                .object_key
        } else {
            namespace
                .create_download("/file")
                .await
                .expect("path download")
                .ranges
                .remove(0)
                .object_key
        };
        assert_eq!(recording.count(OperationSelector::Put), 1);

        let pool_id = loonfs_core::test_support::load_pool_id(&store, &namespace_id).await;
        let written =
            loonfs_core::test_support::span_object_keys(&store, &pool_id, &content_ref.content_id)
                .await;
        assert_eq!(
            written,
            std::slice::from_ref(&object_key),
            "the download wrote one span object of the chain"
        );
        assert_eq!(
            store
                .get(&object_key, None)
                .await
                .expect("get")
                .expect("object")
                .as_ref(),
            b"inline content"
        );
    }
}

/// Checks the creator rule: a fork's first append to an inherited file
/// starts a chain that the fork creates, the fork's next append extends that
/// chain in place, and an append by the fork's source to the fork's chain
/// starts another chain, because the source isn't its creator.
#[tokio::test]
async fn an_append_in_a_fork_starts_a_chain_the_fork_creates() {
    let directory = tempfile::tempdir().expect("directory");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("runtime-writer"))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let source = NamespaceId::parse("source").expect("source");
    let fork = NamespaceId::parse("fork").expect("fork");
    writer.create_namespace(&source).await.expect("namespace");
    let source_writer = writer.open_namespace(&source).await.expect("open source");
    source_writer.put_file("/log", b"first").await.expect("put");
    let guard = AppendFileOptions {
        expected_inode_id: Some(source_writer.stat("/log").await.expect("stat").inode_id),
        expected_revision_no: Some(RevisionNo(1)),
        ..AppendFileOptions::default()
    };
    source_writer
        .append_file_with_options("/log", b" second", &guard)
        .await
        .expect("append in the source");
    writer.fork_namespace(&source, &fork).await.expect("fork");
    let fork_writer = writer.open_namespace(&fork).await.expect("open fork");
    let inherited = fork_writer
        .stat("/log")
        .await
        .expect("inherited entry")
        .content_ref()
        .expect("inherited reference")
        .clone();

    fork_writer
        .append_file("/log", b" third")
        .await
        .expect("append in the fork");
    let mut fork_chain = None;
    for fold in [false, true] {
        if fold {
            writer
                .open_namespace(&fork)
                .await
                .expect("open namespace")
                .fold_wal()
                .await
                .expect("fold the fork");
        }
        let file = fork_writer.read_file("/log").await.expect("read the fork");
        assert_eq!(file.bytes, b"first second third");
        let appended = file.entry.content_ref().expect("appended reference");
        assert_ne!(appended.content_id, inherited.content_id);
        fork_chain = Some(appended.clone());
    }
    let fork_chain = fork_chain.expect("the fork's chain");
    // The fork's append wrote the inherited bytes to an object of the
    // inherited chain under the prefix of the source's pool, and the fork's
    // fold wrote the appended bytes to an inline extent of the fork's chain.
    let pool_id = loonfs_core::test_support::load_pool_id(&store, &source).await;
    assert_eq!(
        loonfs_core::test_support::load_pool_id(&store, &fork).await,
        pool_id
    );
    let layout = loonfs_core::test_support::content_layout(&store, &fork, &fork_chain.content_id)
        .await
        .expect("the fork chain's layout");
    assert_eq!(
        (layout.extents.len(), layout.inline_extent_bytes),
        (1, b" third".len() as u64),
        "{layout:?}"
    );
    assert_eq!(layout.extents[0].content_id, inherited.content_id);
    assert!(store
        .list_prefix(&content_prefix(&pool_id))
        .await
        .expect("list the family's content")
        .iter()
        .any(|key| key.contains(inherited.content_id.as_str())));
    fork_writer
        .append_file("/log", b" fourth")
        .await
        .expect("second append in the fork");
    let extended = fork_writer
        .stat("/log")
        .await
        .expect("fork entry")
        .content_ref()
        .expect("extended reference")
        .clone();
    assert_eq!(extended.content_id, fork_chain.content_id);
    assert_eq!(
        source_writer
            .read_file("/log")
            .await
            .expect("read the source")
            .bytes,
        b"first second"
    );

    // A merge applies the fork's chain to the source without a copy, and the
    // source's append starts a chain that the source creates.
    source_writer
        .merge_fork(&fork)
        .await
        .expect("merge the fork's chain");
    assert_eq!(
        source_writer
            .stat("/log")
            .await
            .expect("merged entry")
            .content_ref(),
        Some(&extended)
    );
    source_writer
        .append_file("/log", b" fifth")
        .await
        .expect("append in the source");
    let file = source_writer
        .read_file("/log")
        .await
        .expect("read the source's file");
    assert_eq!(file.bytes, b"first second third fourth fifth");
    let root_chain = file.entry.content_ref().expect("root's chain");
    assert_ne!(root_chain.content_id, extended.content_id);
    assert_eq!(
        fork_writer
            .read_file("/log")
            .await
            .expect("read the fork")
            .bytes,
        b"first second third fourth"
    );
}

/// Opens a writer over a fresh local store and creates and opens one
/// namespace.
async fn writable_namespace(directory: &std::path::Path) -> loonfs::Namespace<loonfs::Writable> {
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory).expect("store"));
    let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("runtime-writer"))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("put-again").expect("namespace");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
}

/// Prepares 100 inline bytes, puts them to `/q`, appends 50 bytes to `/q`
/// in place, folds, and puts the same prepared value to `/p`. Returns the
/// bytes of `/q`.
async fn put_again_after_an_append_and_a_fold(
    namespace: &loonfs::Namespace<loonfs::Writable>,
) -> Vec<u8> {
    let value = namespace
        .prepare_content(&[b'c'; 100])
        .await
        .expect("prepare inline content");
    namespace
        .put_file_prepared("/q", value.clone())
        .await
        .expect("put /q");
    let put = namespace
        .stat("/q")
        .await
        .expect("stat /q")
        .content_ref()
        .cloned();
    namespace
        .append_file("/q", &[0xaa; 50])
        .await
        .expect("append to /q");
    let appended = namespace
        .stat("/q")
        .await
        .expect("stat /q")
        .content_ref()
        .cloned();
    assert_eq!(
        put.map(|content_ref| content_ref.content_id),
        appended.map(|content_ref| content_ref.content_id),
        "the append extends the chain of /q in place"
    );
    namespace
        .fold_wal()
        .await
        .expect("fold the put and the append");
    namespace
        .put_file_prepared("/p", value)
        .await
        .expect("put the same prepared value to /p");
    [[b'c'; 100].as_slice(), &[0xaa; 50]].concat()
}

/// Checks that `path` reads as `bytes` whole and from `start_offset` to its
/// end, and that a copy of `path` reads as `bytes`.
async fn assert_reads_and_copies(
    namespace: &loonfs::Namespace<loonfs::Writable>,
    path: &str,
    bytes: &[u8],
    start_offset: u64,
) {
    let whole = namespace.read_file(path).await;
    assert_eq!(
        whole
            .map(|file| file.bytes)
            .as_deref()
            .map_err(ToString::to_string),
        Ok(bytes),
        "a whole read of {path}"
    );
    let mut stream = namespace
        .read_file_stream_with_options(
            path,
            &loonfs::ReadFileStreamOptions {
                range: loonfs::StreamRange::Range(loonfs::ReadRange {
                    start_offset,
                    length: None,
                }),
                ..loonfs::ReadFileStreamOptions::default()
            },
        )
        .await
        .unwrap_or_else(|error| panic!("open a ranged read of {path}: {error}"));
    let mut ranged = Vec::new();
    while let Some(chunk) = stream
        .next_chunk()
        .await
        .unwrap_or_else(|error| panic!("a ranged read of {path}: {error}"))
    {
        ranged.extend_from_slice(&chunk);
    }
    assert_eq!(
        ranged,
        bytes[usize::try_from(start_offset).expect("offset")..],
        "a read of {path} from offset {start_offset}"
    );
    let copy = format!("{path}-copy");
    namespace
        .copy_path(path, &copy)
        .await
        .unwrap_or_else(|error| panic!("copy {path}: {error}"));
    assert_eq!(
        namespace
            .read_file(&copy)
            .await
            .expect("read the copy")
            .bytes,
        bytes,
        "a read of the copy of {path}"
    );
}

/// Checks that a second put of one prepared inline value starts a new
/// chain, so the first file's chain, which an append extended in place and
/// a fold published, still reads and copies.
#[tokio::test]
async fn a_second_put_of_one_prepared_inline_value_starts_a_new_chain() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace = writable_namespace(directory.path()).await;
    let q_bytes = put_again_after_an_append_and_a_fold(&namespace).await;
    assert_reads_and_copies(&namespace, "/q", &q_bytes, 100).await;
    assert_reads_and_copies(&namespace, "/p", &[b'c'; 100], 50).await;
    assert_ne!(
        chain_of(&namespace, "/p").await,
        chain_of(&namespace, "/q").await,
        "/p starts its own chain"
    );
}

/// Checks that an append to the first file after a second put of one
/// prepared inline value leaves a tail that folds, and that both files read
/// as they were written after the fold.
#[tokio::test]
async fn an_append_after_a_second_put_of_one_prepared_inline_value_folds() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace = writable_namespace(directory.path()).await;
    let q_bytes = put_again_after_an_append_and_a_fold(&namespace).await;
    namespace
        .append_file("/q", b"!")
        .await
        .expect("append to /q again");
    namespace
        .fold_wal()
        .await
        .expect("fold the second put and the append");
    assert_reads_and_copies(&namespace, "/q", &[q_bytes.as_slice(), b"!"].concat(), 100).await;
    assert_reads_and_copies(&namespace, "/p", &[b'c'; 100], 50).await;
}

/// Returns the content ID of the current revision of `path`.
async fn chain_of(namespace: &loonfs::Namespace<loonfs::Writable>, path: &str) -> ContentId {
    namespace
        .stat(path)
        .await
        .expect("stat")
        .content_ref()
        .expect("a file")
        .content_id
        .clone()
}

/// Checks that a retry of a put of a prepared inline value, with a clone of
/// the value and the same commit ID, returns the first commit and writes no
/// chain, and that one commit that puts one prepared inline value to two
/// paths writes one chain.
#[tokio::test]
async fn a_retried_put_of_a_prepared_inline_value_replays_and_one_commit_writes_one_chain() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace = writable_namespace(directory.path()).await;
    let value = namespace
        .prepare_content(b"retried")
        .await
        .expect("prepare inline content");
    let options = loonfs::PutFileOptions {
        commit: loonfs::CommitOptions {
            commit_id: Some(CommitId::parse("put-once").expect("commit id")),
            ..loonfs::CommitOptions::default()
        },
        ..loonfs::PutFileOptions::default()
    };
    let first = namespace
        .put_file_prepared_with_options("/file", value.clone(), &options)
        .await
        .expect("put");
    let chain = chain_of(&namespace, "/file").await;
    let retry = namespace
        .put_file_prepared_with_options("/file", value.clone(), &options)
        .await
        .expect("retry");
    assert_eq!(retry, first, "the retry returns the first commit");
    assert_eq!(chain_of(&namespace, "/file").await, chain);

    let mut request = CommitIntent::single(
        CommitId::parse("put-twice").expect("commit id"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::put_file(
            AbsolutePath::parse("/a").expect("path"),
            loonfs_types::FileContent::Ref(value.content_ref().clone()),
            &loonfs::PutFileOptions::default(),
        ),
    );
    request.operations.push(FilesystemOperation::put_file(
        AbsolutePath::parse("/b").expect("path"),
        loonfs_types::FileContent::Ref(value.content_ref().clone()),
        &loonfs::PutFileOptions::default(),
    ));
    namespace
        .commit_prepared(request, vec![value])
        .await
        .expect("put one value to two paths");
    let a_chain = chain_of(&namespace, "/a").await;
    assert_eq!(chain_of(&namespace, "/b").await, a_chain);
    assert_ne!(a_chain, chain);
    namespace.fold_wal().await.expect("fold");
    for path in ["/file", "/a", "/b"] {
        assert_eq!(
            namespace.read_file(path).await.expect("read").bytes,
            b"retried",
            "{path}"
        );
    }
}
