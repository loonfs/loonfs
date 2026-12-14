//! Collections through a store that runs one read at a time, which never
//! finish if a collection awaits a read while a read that it started waits
//! unpolled.

use super::*;
use loonfs_objectstore::keys::snapshot_record;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::OneReadAtATimeStore;
use std::time::Duration;

/// Checks that a collection finishes when its store runs one read at a time,
/// and a snapshot whose manifest is missing is listed before a snapshot whose
/// manifest the collection loads.
///
/// The two manifest loads start together, and the first finds its manifest
/// missing, so the store's slot goes to the second load. A collection that
/// read the first snapshot's record while it left the second load unpolled
/// would never get the slot.
#[tokio::test]
async fn a_collection_reads_a_snapshot_record_while_it_loads_a_later_snapshots_manifest() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("missing-then-loaded").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup);
    fixture.create().await.expect("namespace");
    let mut snapshots = Vec::new();
    for index in 0..3 {
        write_test_file(
            &fixture,
            &format!("/docs/{index}"),
            &format!("file-{index}"),
        )
        .await;
        snapshots.push(
            create_snapshot(&fixture)
                .await
                .expect("snapshot")
                .snapshot_id,
        );
    }
    let missing = &snapshots[0];
    inner
        .delete(&metadata_manifest_object(
            &namespace_id,
            &missing.manifest_no(),
        ))
        .await
        .expect("delete the first snapshot's manifest");
    let now_ms = now_after_newest_object(&inner, &namespace_id, GC_GRACE_WINDOW_MS + 1).await;
    let store = OneReadAtATimeStore::new(&inner);

    let report = bounded(
        Duration::from_secs(20),
        crate::test_support::namespace_store(&store, &namespace_id).gc(&context(now_ms).clock()),
    )
    .await
    .expect("the collection finishes")
    .expect("collection");
    // A user snapshot whose manifest is missing is a candidate that was never
    // verified, and the collection deletes it once it's older than the grace
    // window.
    assert_eq!(report.deleted_snapshots_by_owner.user, 1);
    assert!(!exists(&inner, &snapshot_record(&namespace_id, missing)).await);
    for kept in &snapshots[1..] {
        assert!(exists(&inner, &snapshot_record(&namespace_id, kept)).await);
    }
}

/// Checks that a collection finishes when its store runs one read at a time,
/// and its window of snapshot record reads fills while it loads a later
/// snapshot's manifest.
///
/// The first `STORE_READS_IN_FLIGHT - 1` listed snapshots keep one manifest,
/// so only the first of them loads it, and the next two snapshots each keep
/// a manifest of their own. The first two manifest loads start together, and
/// the record reads of the earlier snapshots start after the third load is
/// waiting for the slot, so the slot goes to the third load when the second
/// load finishes, and the second snapshot of its own manifest fills the
/// window of record reads. A collection that stopped polling the third load
/// while that window was full would never get the slot for a record read.
#[tokio::test]
async fn a_collection_loads_a_snapshots_manifest_while_its_window_of_record_reads_is_full() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("full-window").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup);
    fixture.create().await.expect("namespace");
    write_test_file(&fixture, "/docs/0", "file-0").await;
    let shared = create_snapshot(&fixture).await.expect("snapshot");
    let basis = crate::test_support::namespace_store(&inner, &namespace_id)
        .load_snapshot_record(&shared.snapshot_id)
        .await
        .expect("snapshot")
        .expect("record")
        .state;
    let mut snapshots = vec![shared.snapshot_id];
    for _ in 1..STORE_READS_IN_FLIGHT - 1 {
        let record = SnapshotPayload {
            snapshot_id: SnapshotId::generate(basis.snapshot_id.manifest_no()),
            ..basis.clone()
        };
        crate::snapshot::record::write_snapshot_record(&inner, &record, &setup.clock())
            .await
            .expect("snapshot of the same manifest");
        snapshots.push(record.snapshot_id);
    }
    for index in 1..=2 {
        write_test_file(
            &fixture,
            &format!("/docs/{index}"),
            &format!("file-{index}"),
        )
        .await;
        snapshots.push(
            create_snapshot(&fixture)
                .await
                .expect("snapshot")
                .snapshot_id,
        );
    }
    write_test_file(&fixture, "/docs/3", "file-3").await;
    fixture
        .folded_manifest()
        .await
        .expect("fold past the last snapshot");
    let now_ms = now_after_newest_object(&inner, &namespace_id, GC_GRACE_WINDOW_MS + 1).await;
    let store = OneReadAtATimeStore::new(&inner);

    let report = bounded(
        Duration::from_secs(20),
        crate::test_support::namespace_store(&store, &namespace_id).gc(&context(now_ms).clock()),
    )
    .await
    .expect("the collection finishes")
    .expect("collection");
    assert_eq!(report.deleted_snapshots_by_owner.user, 0);
    for kept in &snapshots {
        assert!(exists(&inner, &snapshot_record(&namespace_id, kept)).await);
    }
}

async fn exists<S: ObjectStore>(store: &S, key: &str) -> bool {
    store.head(key).await.expect("head").is_some()
}
