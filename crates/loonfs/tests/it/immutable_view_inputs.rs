//! Cached reads and current retention-floor reads use different manifest requests.

use loonfs::test_support::writer;
use loonfs::{LoonFs, MaintainMetadataOptions, NamespaceId, SharedObjectStore};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::stores::{KeyPredicate, RecordingStore};
use std::sync::Arc;
use tempfile::tempdir;

fn manifest_gets(gets: &[String]) -> Vec<String> {
    gets.iter()
        .filter(|key| loonfs_objectstore::layout::manifest_no_of(key).is_some())
        .cloned()
        .collect()
}

async fn build_namespace(store: &SharedObjectStore, namespace_id: &NamespaceId) {
    let writer = writer(store.clone(), "seed-writer").await;
    let maintenance = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("seed-maintenance"))
        .build()
        .await
        .expect("build maintenance");
    writer
        .create_namespace(namespace_id, &loonfs_test_support::test_actor())
        .await
        .expect("create namespace");
    let namespace = writer.open_namespace(namespace_id).expect("open namespace");
    for index in 0..4 {
        namespace
            .put_file(
                &format!("/docs/file-{index}.txt"),
                b"body",
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("seed file");
    }
    maintenance
        .open_namespace(namespace_id)
        .expect("open namespace")
        .maintain_metadata_while_due_with_options(
            &loonfs::MaintenanceCancellation::new(),
            &MaintainMetadataOptions {
                max_wal_tail_objects: std::num::NonZeroU64::MIN,
            },
        )
        .await
        .expect("step");
}

#[tokio::test]
async fn warm_reads_and_writes_reuse_their_manifest() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
        KeyPredicate::any(),
    ));
    let store: SharedObjectStore = recording.clone();
    let namespace_id = NamespaceId::parse("snapshots").expect("valid namespace id");
    build_namespace(&store, &namespace_id).await;

    let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("build reader");
    let namespace = reader.namespace(&namespace_id);
    namespace
        .stat("/docs/file-0.txt")
        .await
        .expect("first stat");
    let warmup = manifest_gets(&recording.take_get_keys());
    assert!(!warmup.is_empty(), "the first read loads its manifest");

    namespace
        .stat("/docs/file-1.txt")
        .await
        .expect("second stat");
    let repeats = manifest_gets(&recording.take_get_keys());
    assert_eq!(
        repeats,
        Vec::<String>::new(),
        "a warm reader reuses its manifest"
    );

    let writer = writer(store.clone(), "warm-writer").await;
    let namespace_writer = writer
        .open_namespace(&namespace_id)
        .expect("open namespace");
    namespace_writer
        .put_file(
            "/docs/file-5.txt",
            b"body",
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("first write");
    let warmup = manifest_gets(&recording.take_get_keys());
    assert!(!warmup.is_empty(), "the first write loads its manifest");

    namespace_writer
        .put_file(
            "/docs/file-6.txt",
            b"body",
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("second write");
    let repeats = manifest_gets(&recording.take_get_keys());
    assert_eq!(
        repeats,
        Vec::<String>::new(),
        "a warm writer reuses its manifest"
    );
}
