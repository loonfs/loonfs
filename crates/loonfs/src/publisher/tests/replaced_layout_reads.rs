//! Tests of reads that resolved a file's layout from a manifest that a fold
//! and a compaction then replaced.
//!
//! In each test, `/a` and `/b` share a folded whole object A (see
//! [`SharedObject`]). A fold's doubling rule combines A into a new object B,
//! the compaction that follows drops the layout row that lists A, and a pool
//! collection deletes A. A reader whose layout of `/b` came from a manifest
//! before the fold finds A missing. Because a newer manifest replaced that
//! manifest, an ordinary read reads again from the current manifest, and a
//! view or a stream returns `store_contention` with the cause `lost_race`,
//! after which the caller captures a new view or opens a new stream through
//! a strong read. An object missing under a manifest that a valid snapshot
//! keeps returns `namespace_corrupt`.

use super::dropped_extent::SharedObject;
use super::*;
use loonfs_types::ErrorCause;

/// Folds `/a`'s committed append, whose doubling rule combines A into B,
/// runs the compaction that drops the layout row that lists A, and checks
/// that a pool collection then deletes A, the only content object before the
/// fold.
async fn fold_compact_and_collect(shared: &SharedObject) {
    shared.namespace.fold_wal().await.expect("fold /a's append");
    compact(&shared.namespace).await;
    assert_eq!(
        shared.collect().await,
        shared.objects_before,
        "the collection deletes A"
    );
}

/// Runs the compaction of `namespace` that drops the layout row that lists
/// A, and checks that it ran.
async fn compact(namespace: &crate::Namespace<crate::Writable>) {
    let maintained = bounded(
        Duration::from_secs(10),
        namespace.maintain_metadata(&crate::MaintenanceCancellation::new()),
    )
    .await
    .expect("maintenance finishes")
    .expect("maintenance");
    assert!(maintained.compaction_units > 0, "{maintained:?}");
}

/// Checks that an error's `code` and `details` are `store_contention` with
/// the cause `lost_race`.
fn assert_lost_race(code: ErrorCode, details: Option<loonfs_types::ErrorDetails>) {
    assert_eq!(code, ErrorCode::StoreContention);
    assert_eq!(
        details.and_then(|details| details.cause),
        Some(ErrorCause::LostRace)
    );
}

/// Reads `stream` to its end.
async fn read_to_end<S: ObjectStore + Clone>(stream: &mut crate::FileContentStream<S>) -> Vec<u8> {
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next_chunk().await.expect("read a chunk") {
        bytes.extend_from_slice(&chunk);
    }
    bytes
}

/// Deletes every content object of the namespace's pool.
async fn delete_content_objects(shared: &SharedObject) {
    let content_prefix = loonfs_objectstore::keys::content_prefix(&shared.pool_id);
    for key in shared
        .store
        .inner()
        .list_prefix(&content_prefix)
        .await
        .expect("list content")
    {
        shared.store.inner().delete(&key).await.expect("delete");
    }
}

/// Checks that a stream of `/b` opened before the fold and the compaction
/// returns `store_contention` with the cause `lost_race` at its first chunk,
/// after the collection deletes A, and that a stream that a strong read opens
/// again reads `/b` from the current manifest.
#[tokio::test]
async fn a_stream_opened_before_a_fold_and_compaction_returns_store_contention_and_a_strong_reopen_reads_the_file(
) {
    let shared = SharedObject::new().await;
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let reader_namespace = reader.namespace(&shared.namespace_id);
    let mut stream = reader_namespace
        .read_file_stream("/b")
        .await
        .expect("open a stream of /b");

    fold_compact_and_collect(&shared).await;
    let error = stream
        .next_chunk()
        .await
        .expect_err("the stream's object is gone");
    assert_lost_race(error.code(), error.details());
    let mut reopened = reader_namespace
        .strong()
        .read_file_stream("/b")
        .await
        .expect("open the stream again");
    assert_eq!(read_to_end(&mut reopened).await, shared.a_bytes);
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a stream of `/b` that returned its first chunk before the
/// fold and the compaction returns `store_contention` with the cause
/// `lost_race` at its next chunk, after the collection deletes A.
#[tokio::test]
async fn a_stream_that_returned_a_chunk_before_a_fold_and_compaction_returns_store_contention_at_its_next_chunk(
) {
    let shared = SharedObject::new().await;
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let options = crate::ReadFileStreamOptions {
        chunk_bytes: std::num::NonZeroU64::new(shared.a_bytes.len() as u64 / 2)
            .expect("a non-zero chunk size"),
        ..crate::ReadFileStreamOptions::default()
    };
    let mut stream = reader
        .namespace(&shared.namespace_id)
        .read_file_stream_with_options("/b", &options)
        .await
        .expect("open a stream of /b");
    let first = stream
        .next_chunk()
        .await
        .expect("read the first chunk")
        .expect("a first chunk");
    assert_eq!(first.len(), shared.a_bytes.len() / 2);

    fold_compact_and_collect(&shared).await;
    let error = stream
        .next_chunk()
        .await
        .expect_err("the stream's object is gone");
    assert_lost_race(error.code(), error.details());
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a read through a view captured before the fold and the
/// compaction returns `store_contention` with the cause `lost_race`, after
/// the collection deletes A, and that a view that a strong read captures
/// again reads `/b` from the current manifest.
#[tokio::test]
async fn a_view_captured_before_a_fold_and_compaction_returns_store_contention_and_a_strong_capture_reads_the_file(
) {
    let shared = SharedObject::new().await;
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let reader_namespace = reader.namespace(&shared.namespace_id);
    let view = reader_namespace.read_view().await.expect("capture a view");

    fold_compact_and_collect(&shared).await;
    let error = view
        .read_file("/b")
        .await
        .expect_err("the view's object is gone");
    assert_lost_race(error.code(), error.details());
    let read = reader_namespace
        .strong()
        .read_view()
        .await
        .expect("capture a view again")
        .read_file("/b")
        .await
        .expect("read /b through a view of the current manifest");
    assert_eq!(read.bytes, shared.a_bytes);
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a stream of `/b` that the writer's runtime opens from its
/// writer position returns `store_contention` with the cause `lost_race`
/// after another runtime claims the namespace, folds and compacts it, and a
/// collection deletes A, and that a stream that a strong read in the first
/// runtime opens again reads `/b`. The strong read settles the writer
/// position, so it finds the other runtime's claim and reads the current
/// manifest.
#[tokio::test]
async fn a_stream_from_a_writer_position_that_another_writer_replaced_returns_store_contention_and_a_strong_reopen_reads_the_file(
) {
    let shared = SharedObject::new().await;
    let mut stream = shared
        .namespace
        .read_file_stream("/b")
        .await
        .expect("open a stream of /b from the writer position");
    let other = crate::LoonFs::builder_with_store(shared.plain_store(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
        .build()
        .await
        .expect("build another writer")
        .with_actor(loonfs_test_support::test_actor());
    let other_namespace = other
        .open_namespace(&shared.namespace_id)
        .await
        .expect("open the namespace in the other writer");
    other_namespace
        .fold_wal()
        .await
        .expect("fold /a's append in the other writer");
    compact(&other_namespace).await;
    assert_eq!(
        shared.collect().await,
        shared.objects_before,
        "the collection deletes A"
    );

    let error = stream
        .next_chunk()
        .await
        .expect_err("the stream's object is gone");
    assert_lost_race(error.code(), error.details());
    let mut reopened = shared
        .namespace
        .strong()
        .read_file_stream("/b")
        .await
        .expect("open the stream again");
    assert_eq!(read_to_end(&mut reopened).await, shared.a_bytes);
    other.shutdown().await.expect("shutdown the other writer");
}

/// Checks that an eventual read of `/b`, whose runtime cached the head
/// before the fold and the compaction, reads `/b` again from the current manifest
/// after the collection deletes A. The runtime's maximum staleness keeps the
/// cached head for the whole test, and the first read is a stat, so no cached
/// copy of A serves the read.
#[tokio::test]
async fn an_eventual_read_of_a_head_cached_before_a_fold_and_compaction_reads_again_from_the_current_manifest(
) {
    let shared = SharedObject::new().await;
    let reader = crate::LoonFs::builder_with_store(shared.plain_store(), crate::Context::Service)
        .config(crate::RuntimeConfig {
            max_staleness_ms: 20 * 60 * 1000,
            ..crate::RuntimeConfig::default()
        })
        .read_only()
        .build()
        .await
        .expect("build a reader");
    let reader_namespace = reader.namespace(&shared.namespace_id);
    reader_namespace
        .stat("/b")
        .await
        .expect("cache the head with a stat of /b");

    fold_compact_and_collect(&shared).await;
    let read = reader_namespace
        .read_file("/b")
        .await
        .expect("read /b again from the current manifest");
    assert_eq!(read.bytes, shared.a_bytes);
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a read through a snapshot whose content objects are missing
/// returns `namespace_corrupt`, from a buffered read and from a stream, even
/// though a newer manifest replaced the snapshot's manifest, because the
/// snapshot still keeps that manifest and every object that its layouts list.
#[tokio::test]
async fn a_snapshot_read_of_a_missing_content_object_returns_namespace_corrupt() {
    let shared = SharedObject::new().await;
    let snapshot = shared
        .namespace
        .create_snapshot()
        .await
        .expect("create a snapshot");
    compact(&shared.namespace).await;
    assert!(
        shared.collect().await.is_empty(),
        "the snapshot keeps its objects"
    );
    delete_content_objects(&shared).await;

    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let reader_namespace = reader.namespace(&shared.namespace_id);
    let error = reader_namespace
        .read_through_view_at_snapshot(&snapshot.snapshot_id, |view| async move {
            view.read_file("/b").await
        })
        .await
        .expect_err("the snapshot's object is missing");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
    let mut stream = reader_namespace
        .read_through_view_at_snapshot(&snapshot.snapshot_id, |view| async move {
            view.read_file_stream("/b").await
        })
        .await
        .expect("open a stream of the snapshot's /b");
    let error = stream
        .next_chunk()
        .await
        .expect_err("the snapshot's object is missing");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a stream of the snapshot's `/b` returns `snapshot_not_found`
/// when the snapshot is deleted after the stream opened and its content
/// object is then missing, because the snapshot no longer keeps the
/// manifest whose layout the stream reads.
#[tokio::test]
async fn a_stream_whose_snapshot_is_deleted_after_it_opened_returns_snapshot_not_found() {
    let shared = SharedObject::new().await;
    let snapshot = shared
        .namespace
        .create_snapshot()
        .await
        .expect("create a snapshot");
    let reader = crate::test_support::fresh_reader(shared.plain_store()).await;
    let mut stream = reader
        .namespace(&shared.namespace_id)
        .read_through_view_at_snapshot(&snapshot.snapshot_id, |view| async move {
            view.read_file_stream("/b").await
        })
        .await
        .expect("open a stream of the snapshot's /b");

    shared
        .namespace
        .delete_snapshot(&snapshot.snapshot_id)
        .await
        .expect("delete the snapshot");
    delete_content_objects(&shared).await;
    let error = stream
        .next_chunk()
        .await
        .expect_err("the snapshot's object is missing");
    assert_eq!(error.code(), ErrorCode::SnapshotNotFound);
    shared.writer.shutdown().await.expect("shutdown");
}

/// Checks that a stream whose caller stops polling it while the stream
/// checks its manifest joins no load of metadata that another read of the
/// namespace shares. The stream finds A missing, and its check parks at its load of
/// the current manifest. A strong read of `/b` in the same runtime loads the
/// same manifest while the load stays parked and the stream stays unpolled,
/// and returns `/b`'s bytes. After the store releases the load, the stream
/// returns `store_contention`.
#[tokio::test]
async fn a_stream_left_unpolled_during_its_manifest_check_shares_no_metadata_load_with_another_read(
) {
    let shared = SharedObject::new().await;
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(shared.root()).expect("store"),
        KeyPredicate::manifest(&shared.namespace_id),
        OperationSelector::Read,
    ));
    let reader = crate::test_support::fresh_reader(store.clone()).await;
    let reader_namespace = reader.namespace(&shared.namespace_id);
    let mut stream = reader_namespace
        .read_file_stream("/b")
        .await
        .expect("open a stream of /b");
    fold_compact_and_collect(&shared).await;

    store.block_next();
    let mut chunk = std::pin::pin!(stream.next_chunk());
    tokio::select! {
        biased;
        () = store.wait_until_blocked() => {}
        result = chunk.as_mut() => panic!("the stream returned before its check: {result:?}"),
    }
    let read = bounded(
        Duration::from_secs(10),
        reader_namespace.strong().read_file("/b"),
    )
    .await
    .expect("the strong read finishes while the stream's load is parked")
    .expect("read /b");
    assert_eq!(read.bytes, shared.a_bytes);
    store.release();
    let error = chunk.await.expect_err("the stream's object is gone");
    assert_lost_race(error.code(), error.details());
    shared.writer.shutdown().await.expect("shutdown");
}
