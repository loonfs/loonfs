//! Content references whose checksum uses an algorithm other than the
//! store's.
//!
//! An append combines the base's checksum with the checksum of the added
//! bytes in the store's algorithm, so a committed value in another algorithm
//! could never be appended to. A new commit that puts such a reference,
//! inline or staged, is refused before it writes anything.

use crate::common::expect_code;
use loonfs::publish::{CommitIntent, FilesystemOperation, PreparedContent};
use loonfs::{
    ChecksumAlgorithm, CommitId, DestinationBehavior, ErrorCode, LoonFs, Namespace,
    SharedObjectStore, Writable,
};
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{KeyPredicate, MemoryStore, RecordingStore};
use loonfs_types::{AbsolutePath, CommitSeq, FileContent};
use std::sync::Arc;

const BYTES: &[u8] = b"inline bytes";

/// A size above the inline threshold, so preparation stages an object.
const OBJECT_BYTES: usize = 100 * 1024;

/// Opens a writer on a new store whose checksum algorithm is `algorithm`,
/// and a namespace in it.
async fn namespace_on(
    algorithm: ChecksumAlgorithm,
) -> (SharedObjectStore, LoonFs<Writable>, Namespace<Writable>) {
    namespace_in(Arc::new(MemoryStore::new(algorithm))).await
}

/// Opens a writer on `store`, and a namespace in it.
async fn namespace_in(
    store: SharedObjectStore,
) -> (SharedObjectStore, LoonFs<Writable>, Namespace<Writable>) {
    let runtime = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("inline-checksum"))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = namespace_id("inline-checksum");
    runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create the namespace");
    let namespace = runtime
        .open_namespace(&namespace_id)
        .await
        .expect("open the namespace");
    (store, runtime, namespace)
}

/// Returns the namespace's head and its number of commit WAL objects.
async fn written(
    store: &SharedObjectStore,
    runtime: &LoonFs<Writable>,
    namespace: &Namespace<Writable>,
) -> (CommitSeq, usize) {
    let head_seq = runtime
        .maintenance()
        .diagnostics(namespace.id())
        .await
        .expect("diagnostics")
        .head_seq;
    let wal_objects =
        loonfs_core::test_support::commit_wal_keys(store.as_ref(), namespace.id()).await;
    (head_seq, wal_objects.len())
}

/// A request that puts `value` to `/p` under `commit_id`.
fn put_request(commit_id: &CommitId, value: &PreparedContent) -> CommitIntent {
    CommitIntent::single(
        commit_id.clone(),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/p").expect("path"),
            content: FileContent::Ref(value.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    )
}

#[tokio::test]
async fn an_inline_value_in_another_checksum_algorithm_is_refused_and_writes_nothing() {
    for (store_algorithm, value_algorithm) in [
        (ChecksumAlgorithm::Crc64nvme, ChecksumAlgorithm::Crc32c),
        (ChecksumAlgorithm::Crc32c, ChecksumAlgorithm::Crc64nvme),
    ] {
        let (store, runtime, namespace) = namespace_on(store_algorithm).await;
        let before = written(&store, &runtime, &namespace).await;
        let value = PreparedContent::inline(bytes::Bytes::from_static(BYTES), value_algorithm);
        let error = namespace
            .put_file_prepared("/p", value.clone())
            .await
            .expect_err("the put is refused");
        assert_eq!(error.code(), ErrorCode::InvalidRequest, "{error:?}");
        assert!(
            error.to_string().contains(&format!(
                "content `{}` uses `{value_algorithm}`; the store requires `{store_algorithm}`",
                value.content_ref().content_id
            )),
            "{error}"
        );

        // A retry of one request under one commit ID is refused each time.
        let commit_id = CommitId::generate();
        for _ in 0..2 {
            expect_code(
                namespace
                    .commit_prepared(put_request(&commit_id, &value), vec![value.clone()])
                    .await,
                ErrorCode::InvalidRequest,
            );
        }
        assert_eq!(
            written(&store, &runtime, &namespace).await,
            before,
            "the refusals moved no head and wrote no WAL object"
        );
        expect_code(namespace.stat("/p").await, ErrorCode::PathNotFound);
    }
}

#[tokio::test]
async fn an_inline_value_in_the_stores_checksum_algorithm_commits_and_appends() {
    for algorithm in [ChecksumAlgorithm::Crc64nvme, ChecksumAlgorithm::Crc32c] {
        let (_store, _runtime, namespace) = namespace_on(algorithm).await;
        let value = PreparedContent::inline(bytes::Bytes::from_static(BYTES), algorithm);
        namespace
            .put_file_prepared("/p", value)
            .await
            .expect("put the value");
        namespace
            .append_file("/p", b" more")
            .await
            .expect("append to the value");
        assert_eq!(
            namespace.read_file("/p").await.expect("read").bytes,
            b"inline bytes more"
        );
    }
}

#[tokio::test]
async fn a_staged_object_from_a_store_in_another_checksum_algorithm_is_refused() {
    let (_other_store, _other_runtime, other) = namespace_on(ChecksumAlgorithm::Crc32c).await;
    let staged = other
        .prepare_content(&vec![b'a'; OBJECT_BYTES])
        .await
        .expect("stage an object");
    assert!(staged.inline_content().is_none(), "the value is an object");
    let (store, runtime, namespace) = namespace_on(ChecksumAlgorithm::Crc64nvme).await;
    assert_eq!(namespace.id(), other.id(), "both namespaces have one ID");
    let before = written(&store, &runtime, &namespace).await;
    let error = namespace
        .put_file_prepared("/p", staged.clone())
        .await
        .expect_err("the put is refused");
    assert_eq!(error.code(), ErrorCode::InvalidRequest, "{error:?}");
    assert!(
        error.to_string().contains(&format!(
            "content `{}` uses `crc32c`; the store requires `crc64nvme`",
            staged.content_ref().content_id
        )),
        "{error}"
    );
    assert_eq!(written(&store, &runtime, &namespace).await, before);
}

#[tokio::test]
async fn a_refused_commit_that_copies_an_unfolded_file_writes_no_content_object() {
    let recording = Arc::new(RecordingStore::new(
        MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::content_blob(),
    ));
    let (store, runtime, namespace) = namespace_in(recording.clone()).await;
    namespace
        .put_file("/seed", b"unfolded bytes")
        .await
        .expect("put an unfolded file");
    let before = written(&store, &runtime, &namespace).await;
    recording.reset();
    let value =
        PreparedContent::inline(bytes::Bytes::from_static(BYTES), ChecksumAlgorithm::Crc32c);
    // Planning the copy first would write the unfolded file's bytes to a
    // content object, so a refusal after planning would show a put.
    let mut request = put_request(&CommitId::generate(), &value);
    request.operations.insert(
        0,
        FilesystemOperation::CopyPath {
            source_path: AbsolutePath::parse("/seed").expect("path"),
            destination_path: AbsolutePath::parse("/seed-copy").expect("path"),
            precondition: Default::default(),
        },
    );
    expect_code(
        namespace.commit_prepared(request, vec![value]).await,
        ErrorCode::InvalidRequest,
    );
    assert_eq!(
        recording.snapshot(),
        Vec::new(),
        "no content object request"
    );
    assert_eq!(written(&store, &runtime, &namespace).await, before);
}
