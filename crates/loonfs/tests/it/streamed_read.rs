//! What an embedded streaming read costs in memory, and what it verifies.
//!
//! The claim is that a read's memory follows its chunk size and not the
//! file's length, and the proof is retention at the store boundary: every
//! buffer the store hands back reports when it is released, so the peak is
//! exact rather than sampled. The buffered read is measured beside it as the
//! control (it is supposed to keep the whole file in memory), and the
//! difference between the two numbers is the whole point of the streaming one.

use crate::common::{namespace, open_runtime_async, store};
use loonfs::{
    DestinationBehavior, ErrorCode, LoonFs, NamespaceId, PutFileOptions, ReadFileStreamOptions,
    ReadOnly, SharedObjectStore,
};
use loonfs_objectstore::keys::content_blob;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_test_support::stores::{
    replace_object, BufferWatchStore, FailStore, InjectedError, KeyPredicate, OperationSelector,
};
use std::num::NonZeroU64;
use std::path::Path;
use std::sync::Arc;
use tempfile::tempdir;

const PATH: &str = "/big.bin";
/// Small enough to keep the test in kilobytes, and read in enough chunks
/// that a read holding the file whole could not hide inside one.
const CHUNK_BYTES: u64 = 64 * 1024;
const CHUNKS: u64 = 10;
const PAYLOAD_BYTES: usize = loonfs_types::usize_from_u64(CHUNK_BYTES * CHUNKS) + 17;

fn payload(len: usize) -> Vec<u8> {
    (0..251_u8).cycle().take(len).collect()
}

fn chunked() -> ReadFileStreamOptions {
    ReadFileStreamOptions {
        chunk_bytes: NonZeroU64::new(CHUNK_BYTES).expect("non-zero chunk size"),
        ..ReadFileStreamOptions::default()
    }
}

/// Writes the payload through a plain store, so only the read that follows
/// is measured, and returns a reader over a watched view of the same root.
async fn written_file(
    root: &Path,
    bytes: &[u8],
) -> (
    NamespaceId,
    Arc<BufferWatchStore<LocalFsStore>>,
    LoonFs<ReadOnly>,
) {
    let runtime = open_runtime_async(store(root), "writer-a").await;
    let namespace_id = namespace(&runtime).await;
    let namespace_writer = runtime
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace_writer
        .put_file_with_options(
            PATH,
            bytes,
            &PutFileOptions {
                behavior: DestinationBehavior::Replace,
                ..Default::default()
            },
        )
        .await
        .expect("put file");

    let watched = Arc::new(BufferWatchStore::watching_content(
        LocalFsStore::new(root).expect("create local-fs store"),
    ));
    let store: SharedObjectStore = watched.clone();
    let reader = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("build reader");
    (namespace_id, watched, reader)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_read_holds_one_chunk_of_its_file() {
    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, watched, reader) = written_file(temp_dir.path(), &payload).await;
    let namespace = reader.namespace(&namespace_id);

    let mut stream = namespace
        .read_file_stream_with_options(PATH, &chunked())
        .await
        .expect("open stream");
    assert_eq!(stream.size_bytes(), PAYLOAD_BYTES as u64);
    assert_eq!(stream.entry().expect("path metadata").path.as_str(), PATH);

    let mut read = Vec::with_capacity(PAYLOAD_BYTES);
    let mut chunks = 0u64;
    // Each chunk is dropped before the next is asked for, which is what a
    // consumer writing to a file or a pipe does, and what the liveness
    // number below is about.
    while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
        assert!(chunk.len() as u64 <= CHUNK_BYTES);
        read.extend_from_slice(&chunk);
        chunks += 1;
        let peaks = watched.peaks();
        assert!(
            peaks.peak_live_bytes <= CHUNK_BYTES,
            "the read held {} bytes at once, past its one-chunk window",
            peaks.peak_live_bytes
        );
    }

    assert_eq!(
        read, payload,
        "the file that arrives is the file that was written"
    );
    assert_eq!(chunks, CHUNKS + 1, "ten full chunks and the remainder");
    let peaks = watched.peaks();
    assert_eq!(
        peaks.total_bytes, PAYLOAD_BYTES as u64,
        "every byte crossed the store boundary exactly once"
    );
    assert!(
        peaks.largest_buffer_bytes <= CHUNK_BYTES,
        "no single buffer may exceed one chunk: largest was {}",
        peaks.largest_buffer_bytes
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_buffered_read_holds_the_whole_file() {
    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, watched, reader) = written_file(temp_dir.path(), &payload).await;
    let namespace = reader.namespace(&namespace_id);

    let read = namespace.read_file(PATH).await.expect("buffered read");

    assert_eq!(read.bytes, payload);
    assert_eq!(
        watched.peaks().largest_buffer_bytes,
        PAYLOAD_BYTES as u64,
        "the buffered read materializes the file in one buffer"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_streamed_read_rejects_content_that_stopped_matching_its_reference() {
    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, _watched, reader) = written_file(temp_dir.path(), &payload).await;
    let namespace = reader.namespace(&namespace_id);

    // Same length, different bytes: nothing but the digest can tell, which
    // is the case the read exists to catch.
    let entry = namespace.stat(PATH).await.expect("stat file");
    let content_ref = entry.content_ref().cloned().expect("a file has content");

    let pool_id =
        loonfs_core::test_support::load_pool_id(store(temp_dir.path()), &namespace_id).await;
    let key = content_blob(&pool_id, &content_ref.content_id);
    let mut corrupted = payload.clone();
    corrupted[0] ^= 0xff;
    replace_object(&store(temp_dir.path()), &key, corrupted.into())
        .await
        .expect("overwrite content object");

    let mut stream = namespace
        .read_file_stream_with_options(PATH, &chunked())
        .await
        .expect("open stream");
    let error = loop {
        match stream.next_chunk().await {
            Ok(Some(_)) => continue,
            Ok(None) => break None,
            Err(error) => break Some(error),
        }
    }
    .expect("corrupted content must not report a verified end");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
}

/// Checks that a file whose content object is missing while the manifest
/// that the read starts from is still current returns `namespace_corrupt`,
/// from a buffered read and from a streamed one, because a collection keeps
/// every object that the current manifest and its WAL tail refer to.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_of_a_content_object_missing_under_the_current_manifest_returns_namespace_corrupt() {
    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, _watched, reader) = written_file(temp_dir.path(), &payload).await;
    let namespace = reader.namespace(&namespace_id);
    let entry = namespace.stat(PATH).await.expect("stat file");
    let content_ref = entry.content_ref().cloned().expect("a file has content");
    let pool_id =
        loonfs_core::test_support::load_pool_id(store(temp_dir.path()), &namespace_id).await;
    store(temp_dir.path())
        .delete(&content_blob(&pool_id, &content_ref.content_id))
        .await
        .expect("delete the content object");

    let error = namespace
        .read_file(PATH)
        .await
        .expect_err("the content object is missing");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
    let mut stream = namespace
        .read_file_stream_with_options(PATH, &chunked())
        .await
        .expect("open stream");
    let error = stream
        .next_chunk()
        .await
        .expect_err("the content object is missing");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_content_read_the_store_refuses_answers_storage_permission_denied() {
    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, _watched, _reader) = written_file(temp_dir.path(), &payload).await;
    let refusing = Arc::new(FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
        KeyPredicate::content_blob(),
        OperationSelector::Read,
        InjectedError::PermissionDenied("content reads refused".to_owned()),
    ));
    refusing.fail_all();
    let store: SharedObjectStore = refusing.clone();
    let reader = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("build reader");

    let error = reader
        .namespace(&namespace_id)
        .read_file(PATH)
        .await
        .expect_err("the store refuses the content read");

    assert_eq!(error.code(), ErrorCode::StoragePermissionDenied);
    assert!(refusing.attempts() > 0);
}

#[tokio::test]
async fn historical_and_snapshot_reads_stream_the_selected_revision() {
    use loonfs::RevisionNo;

    let temp_dir = tempdir().expect("tempdir");
    let payload = payload(PAYLOAD_BYTES);
    let (namespace_id, watched, reader) = written_file(temp_dir.path(), &payload).await;
    let namespace = reader.namespace(&namespace_id);
    let runtime = open_runtime_async(store(temp_dir.path()), "writer-b").await;
    let namespace_writer = runtime
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let snapshot = namespace_writer
        .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
            name: Some("before-replace".to_owned()),
            ..loonfs::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    namespace_writer
        .put_file_with_options(
            PATH,
            b"tiny",
            &PutFileOptions {
                behavior: DestinationBehavior::Replace,
                ..Default::default()
            },
        )
        .await
        .expect("replace");

    let historical = namespace
        .read_file_revision_stream_with_options(PATH, RevisionNo(1), &chunked())
        .await
        .expect("historical stream");
    let view = namespace
        .read_view_at_snapshot(&snapshot.snapshot_id)
        .await
        .expect("view snapshot");
    let snapshot_stream = view
        .read_file_stream_with_options(PATH, &chunked())
        .await
        .expect("snapshot stream");
    for mut stream in [historical, snapshot_stream] {
        assert_eq!(stream.size_bytes(), payload.len() as u64);
        assert_eq!(
            stream
                .entry()
                .expect("path metadata")
                .content_ref()
                .expect("file")
                .size_bytes,
            payload.len() as u64
        );
        let mut read = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            read.extend_from_slice(&chunk);
        }
        assert_eq!(read, payload);
    }
    assert!(watched.peaks().peak_live_bytes <= CHUNK_BYTES);
}
