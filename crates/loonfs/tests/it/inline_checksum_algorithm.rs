//! Inline content whose checksum uses an algorithm other than the store's.
//!
//! An append combines the base's checksum with the checksum of the added
//! bytes in the store's algorithm, so a committed inline value in another
//! algorithm could never be appended to. A commit refuses such a value
//! before it writes anything.

use crate::common::expect_code;
use loonfs::publish::{CommitIntent, FilesystemOperation, PreparedContent};
use loonfs::{
    ChecksumAlgorithm, CommitId, DestinationBehavior, ErrorCode, LoonFs, Namespace,
    SharedObjectStore, Writable,
};
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::MemoryStore;
use loonfs_types::{AbsolutePath, CommitSeq, FileContent};
use std::sync::Arc;

const BYTES: &[u8] = b"inline bytes";

/// Opens a writer on a new store whose checksum algorithm is `algorithm`,
/// and a namespace in it.
async fn namespace_on(
    algorithm: ChecksumAlgorithm,
) -> (SharedObjectStore, LoonFs<Writable>, Namespace<Writable>) {
    let store: SharedObjectStore = Arc::new(MemoryStore::new(algorithm));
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
