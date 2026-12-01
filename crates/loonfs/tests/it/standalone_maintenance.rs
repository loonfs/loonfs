//! Maintenance from a runtime that holds no writer session for the
//! namespace.

use loonfs::{CreateSnapshotOptions, LoonFs, MaintenanceCancellation, SharedObjectStore};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{KeyPredicate, RecordedOperation, RecordingStore};
use std::sync::Arc;

/// Checks that a new session of a runtime that didn't write the tail folds
/// a short tail once the tail's oldest commit reaches the runtime's fold
/// age, while a newer commit in the tail is younger, that a runtime with a
/// longer fold age leaves the tail, and that a second pass of the session
/// that folded finds nothing to fold.
#[tokio::test]
async fn a_fresh_runtime_folds_a_short_tail_once_its_oldest_commit_reaches_the_fold_age() {
    const COMMITTED_AT_MS: u64 = 1_750_000_000_000;
    const NEWER_COMMIT_AFTER_MS: u64 = 10 * 60 * 1_000;
    let directory = tempfile::tempdir().expect("directory");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(directory.path()).expect("local store"));
    let clock = Arc::new(ManualClock::new(COMMITTED_AT_MS));
    let namespace_id = namespace_id("aged-tail");
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("departed-writer"))
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .put_file("/file.txt", b"body")
        .await
        .expect("write file");
    clock.set_ms(COMMITTED_AT_MS + NEWER_COMMIT_AFTER_MS);
    namespace
        .put_file("/newer.txt", b"newer")
        .await
        .expect("write a newer file");
    // The writer stops without closing its session, as a process that dies
    // does, so both commits stay in the WAL tail.
    writer.drain().await.expect("writer drain");
    drop(namespace);
    drop(writer);

    let fold_age_ms = loonfs::DEFAULT_FOLD_AGE_MS.get();
    let patient = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("patient-worker"))
        .wall_clock(clock.clone())
        .config(loonfs::RuntimeConfig {
            fold_age_ms: std::num::NonZeroU64::new(fold_age_ms + 1).expect("a nonzero fold age"),
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("maintenance with a longer fold age")
        .with_actor(loonfs_test_support::test_actor());
    let maintenance = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("fresh-worker"))
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("maintenance")
        .with_actor(loonfs_test_support::test_actor());

    let diagnostics = || async {
        maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("diagnostics")
    };
    let cancellation = MaintenanceCancellation::new();
    let tail_objects = diagnostics().await.wal_tail_objects;
    assert!(tail_objects > 0);

    // Each open below starts a new session, whose claim adds its fence to
    // the tail without folding it.
    clock.set_ms(COMMITTED_AT_MS + fold_age_ms - 1);
    maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .maintain_metadata_while_due(&cancellation)
        .await
        .expect("young tail");
    let young = diagnostics().await;
    assert_eq!(
        (young.wal_tail_objects, young.wal_tail_oldest_commit_at_ms),
        (tail_objects + 1, Some(COMMITTED_AT_MS)),
        "a tail whose oldest commit is younger than the fold age waits"
    );
    clock.set_ms(COMMITTED_AT_MS + fold_age_ms);
    patient
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .maintain_metadata_while_due(&cancellation)
        .await
        .expect("longer fold age");
    let left = diagnostics().await;
    assert_eq!(
        (left.wal_tail_objects, left.wal_tail_oldest_commit_at_ms),
        (tail_objects + 2, Some(COMMITTED_AT_MS)),
        "a runtime with a longer fold age leaves a short tail"
    );
    let session = maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    session
        .maintain_metadata_while_due(&cancellation)
        .await
        .expect("fold at the fold age");
    let folded = diagnostics().await;
    assert_eq!(folded.wal_tail_objects, 0, "{folded:?}");
    session
        .maintain_metadata_while_due(&cancellation)
        .await
        .expect("folded tail");
    assert_eq!(
        diagnostics().await.current_manifest_no,
        folded.current_manifest_no,
        "a folded tail leaves nothing to fold"
    );
}

#[tokio::test]
async fn injected_wall_time_collects_objects_the_system_clock_keeps() {
    let directory = tempfile::tempdir().expect("directory");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let clock = Arc::new(ManualClock::new(u64::MAX / 2));
    let namespace_id = namespace_id("wall-clock");
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer"))
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    assert_eq!(
        namespace
            .create_directory("/directory")
            .await
            .expect("directory")
            .committed_at_ms,
        clock.now_ms()
    );
    let system = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("system"))
        .build()
        .await
        .expect("system maintenance")
        .with_actor(loonfs_test_support::test_actor());
    let future_runtime = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("future"))
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("future maintenance")
        .with_actor(loonfs_test_support::test_actor());
    let future = future_runtime.clone();
    let snapshot = future_runtime
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("pinned".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(1_000),
        })
        .await
        .expect("snapshot");
    assert_eq!(snapshot.created_at_ms, clock.now_ms());
    assert_eq!(snapshot.expires_at_ms, Some(clock.now_ms() + 1_000));
    let derived = writer.clone();
    for maintenance in [future, derived] {
        let object_key = loonfs_objectstore::keys::metadata_segment(
            &namespace_id,
            &loonfs_types::MetadataSegmentId::generate(),
        );
        store
            .put_if_absent(&object_key, b"unreferenced".as_slice().into())
            .await
            .expect("unreferenced segment");
        store.reset();
        let kept = system
            .maintenance()
            .gc(&namespace_id)
            .await
            .expect("system collection");
        assert_eq!(kept.deleted.metadata_segments, 0);
        assert!(!store
            .take()
            .iter()
            .any(|operation| matches!(operation, RecordedOperation::Delete { .. })));
        assert!(store
            .get(&object_key, None)
            .await
            .expect("segment")
            .is_some());
        let collected = maintenance
            .maintenance()
            .gc(&namespace_id)
            .await
            .expect("future collection");
        assert_eq!(collected.deleted.metadata_segments, 1);
        assert!(store.take().iter().any(|operation| {
            matches!(operation, RecordedOperation::Delete { key, .. } if key == &object_key)
        }));
        assert!(store
            .get(&object_key, None)
            .await
            .expect("segment")
            .is_none());
    }
    writer.shutdown().await.expect("shutdown");
}
