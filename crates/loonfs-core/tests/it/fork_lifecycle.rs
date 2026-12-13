//! Namespace creation, fork installation, and terminal lifecycle guards.
//!
//! Tests cover conditional manifest installation and
//! namespace state before the first metadata publication.

use crate::common::*;
use bytes::Bytes;
use loonfs_core::publish::FilesystemOperation;
use loonfs_core::test_support::WriterAt;
use loonfs_core::test_support::{namespace_store, observed_now, pool_store, NamespaceFixture};
use loonfs_core::{CoreError, ErrorCode};
use loonfs_objectstore::keys::{
    boundary, content_blob, metadata_manifest_object, metadata_manifest_prefix, pool_member,
    snapshot_prefix, snapshot_record, wal_object,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_test_support::ids::{commit_id, namespace_id, numbered_content_id};
use loonfs_test_support::stores::{
    replace_object, BlockingStore, FailStore, InjectedError, KeyPredicate, LostCreateStore,
    MetadataMapStore, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_types::{
    format::control::{decode_control_object, ControlObjectKind, SnapshotOwner, SnapshotPayload},
    format::manifest::{
        decode_namespace_manifest_json, encode_namespace_manifest_json, MetadataRowFamily,
    },
    AbsolutePath, CommitId, CommitSeq, DestinationBehavior, ManifestNo, NamespaceId,
    RetentionTarget, SnapshotId, WalNo,
};
use std::assert_matches;
use std::sync::Arc;
use tempfile::tempdir;

async fn fork_namespace<S: ObjectStore + ?Sized>(
    store: &S,
    source_namespace_id: &NamespaceId,
    new_namespace_id: &NamespaceId,
    context: &WriterAt,
) -> Result<loonfs_types::NamespaceMetadata, CoreError> {
    let engine = namespace_engine(store, source_namespace_id, context);
    // The target is found before the source's head is read, as the runtime's
    // fork does.
    let target = engine.find_fork_target(new_namespace_id).await?;
    let head = namespace_fixture(store, source_namespace_id, context)
        .fork_head(target)
        .await?;
    engine
        .fork_namespace(
            &loonfs_core::test_support::administrator(&engine),
            head,
            &loonfs_test_support::test_actor(),
        )
        .await
}

async fn load_snapshot_record<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    snapshot_id: &SnapshotId,
) -> SnapshotPayload {
    let bytes = store
        .get(&snapshot_record(namespace_id, snapshot_id), None)
        .await
        .expect("read snapshot")
        .expect("snapshot exists");
    decode_control_object::<SnapshotPayload>(&bytes, ControlObjectKind::Snapshot)
        .expect("decode snapshot")
        .into_payload()
}

async fn listed_names<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<String> {
    let context = crate::common::read_context(store, namespace_id).await;
    namespace_engine(store, namespace_id, &default_writer())
        .list_path_page(
            "/docs",
            loonfs_types::PageRequest {
                limit: loonfs_test_support::ids::page_limit(10),
                cursor: None,
            },
            Default::default(),
            &context,
        )
        .await
        .expect("list files")
        .items
        .into_iter()
        .map(|entry| entry.display_name.expect("file name").to_string())
        .collect()
}

#[tokio::test]
async fn snapshot_fork_keeps_its_view_after_source_compaction_collection_and_snapshot_delete() {
    let directory = tempdir().expect("tempdir");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
    );
    let context = default_writer();
    let source = namespace_id("source");
    let target = namespace_id("target");
    seed_source_namespace_for_fork(&store, &source, &context).await;
    let engine = namespace_engine(&store, &source, &context);
    let snapshot = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("basis".to_owned()),
            Some(u64::MAX / 2),
            namespace_fixture(&store, &source, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("snapshot");
    let snapshot_record = load_snapshot_record(&store, &source, &snapshot.snapshot_id).await;
    NamespaceFixture::new(&store, &source, &context)
        .write_file_bytes("/docs/later.txt", b"later", Some(&commit_id("later")))
        .await
        .expect("advance source");
    engine
        .fold_in_new_session()
        .await
        .expect("fold current source");
    let floor = namespace_fixture(&store, &source, &context)
        .advance_retention_floor(loonfs_types::RetentionTarget::Head {})
        .await
        .expect("advance floor");
    assert!(floor.retention_floor_seq > snapshot.captured_seq);
    let (_, published) = loonfs_core::test_support::NamespaceFixture::new(
        &store,
        &source,
        &loonfs_core::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
    assert!(published > 0);
    let mut aged = context.clone();
    aged.now_ms = u64::MAX / 4;
    let collected = namespace_store(&store, &source)
        .gc(&aged.clock())
        .await
        .expect("collect source before fork");
    assert!(collected.deleted.metadata_segments > 0);
    let fork = engine
        .fork_namespace_at_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            engine
                .find_fork_target(&target)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            &snapshot.snapshot_id,
        )
        .await
        .expect("fork snapshot");
    assert_eq!(fork.head_seq, snapshot.captured_seq);
    let head = head_state(&store, &target).await;
    assert_eq!(
        head.fork_basis.as_ref().expect("fork basis").manifest,
        snapshot_record.manifest()
    );
    assert_eq!(listed_names(&store, &target).await, ["shared.txt"]);
    assert_eq!(
        listed_names(&store, &source).await,
        ["later.txt", "shared.txt"]
    );
    assert_eq!(
        load_snapshot_record(&store, &source, &snapshot.snapshot_id).await,
        snapshot_record
    );
    engine
        .delete_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            &snapshot.snapshot_id,
        )
        .await
        .expect("release snapshot");
    aged.now_ms = u64::MAX / 2;
    namespace_store(&store, &source)
        .gc(&aged.clock())
        .await
        .expect("collect source past grace window");
    assert_eq!(listed_names(&store, &target).await, ["shared.txt"]);
    assert_eq!(
        read_file_bytes(&store, &target, "/docs/shared.txt")
            .await
            .expect("read fork")
            .bytes,
        b"base"
    );
}

#[tokio::test]
async fn invalid_snapshot_forks_write_nothing() {
    let directory = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let context = default_writer();
    let source = namespace_id("source");
    let other = namespace_id("other");
    let target = namespace_id("target");
    seed_source_namespace_for_fork(&store, &source, &context).await;
    seed_source_namespace_for_fork(&store, &other, &context).await;
    let engine = namespace_engine(&store, &source, &context);
    let expired = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("expired".to_owned()),
            Some(1),
            namespace_fixture(&store, &source, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("expired snapshot");
    let foreign = namespace_engine(&store, &other, &context)
        .create_snapshot(
            &loonfs_core::test_support::administrator_of(&store, &other),
            Some("foreign".to_owned()),
            Some(u64::MAX / 2),
            namespace_fixture(&store, &other, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("foreign snapshot");
    for (snapshot_id, expected_code) in [
        (expired.snapshot_id, ErrorCode::SnapshotNotFound),
        (foreign.snapshot_id, ErrorCode::SnapshotNotFound),
    ] {
        store.take();
        let error = engine
            .fork_namespace_at_snapshot(
                &loonfs_core::test_support::administrator(&engine),
                engine
                    .find_fork_target(&target)
                    .await
                    .expect("find the fork target"),
                &loonfs_test_support::test_actor(),
                &snapshot_id,
            )
            .await
            .expect_err("invalid snapshot");
        assert_eq!(error.code(), expected_code);
        assert_eq!(store.counts().puts, 0);
        assert_eq!(store.counts().deletes, 0);
        assert!(namespace_keys(&store, &target).await.is_empty());
    }
}

/// Checks that a fork whose snapshot is deleted after the fork snapshot's
/// write returns `snapshot_not_found`, leaves the target initializing with
/// its fork snapshot in place, and that a delete of the target then publishes
/// its tombstone.
#[tokio::test]
async fn snapshot_deletion_during_fork_leaves_the_target_initializing_and_its_fork_snapshot_in_place(
) {
    let directory = tempdir().expect("tempdir");
    let source = namespace_id("source");
    let target = namespace_id("target");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let context = default_writer();
    seed_source_namespace_for_fork(&store, &source, &context).await;
    let engine = namespace_engine(&store, &source, &context);
    let snapshot = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("basis".to_owned()),
            Some(u64::MAX / 2),
            namespace_fixture(&store, &source, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("snapshot");
    let store = BlockingStore::new(
        BlockingStore::new(
            store,
            KeyPredicate::exact(loonfs_objectstore::keys::snapshot_record(
                &source,
                &snapshot.snapshot_id,
            )),
            OperationSelector::Read,
        ),
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&source)),
        OperationSelector::PutCreateIfAbsent,
    );
    let engine = namespace_engine(&store, &source, &context);
    store.block_next();
    let actor_id = loonfs_test_support::test_actor();
    let administrator = loonfs_core::test_support::administrator(&engine);
    let forking = engine.fork_namespace_at_snapshot(
        &administrator,
        engine
            .find_fork_target(&target)
            .await
            .expect("find the fork target"),
        &actor_id,
        &snapshot.snapshot_id,
    );
    let deleting = async {
        store.wait_until_blocked().await;
        store.inner().block_next();
        store.release();
        store.inner().wait_until_blocked().await;
        assert_eq!(
            store
                .list_prefix(&loonfs_objectstore::keys::snapshot_prefix(&source))
                .await
                .expect("durable snapshots")
                .len(),
            2
        );
        namespace_engine(store.inner().inner(), &source, &context)
            .delete_snapshot(
                &loonfs_core::test_support::administrator_of(store.inner().inner(), &source),
                &snapshot.snapshot_id,
            )
            .await
            .expect("delete snapshot after fork snapshot is durable");
        store.inner().release();
    };
    let (result, ()) = tokio::join!(forking, deleting);
    let error = result.expect_err("snapshot deleted");
    assert_eq!(error.code(), ErrorCode::SnapshotNotFound);
    let manifest_1 = namespace_store(&store, &target)
        .load_current_manifest()
        .await
        .expect("the target's manifest 1");
    assert_eq!(
        manifest_1.payload().status,
        loonfs_types::format::control::NamespaceStatus::Initializing {}
    );
    let fork_basis = manifest_1
        .payload()
        .fork_basis
        .as_ref()
        .expect("a fork basis");
    // The fork point snapshot is written before the fork snapshot.
    assert_eq!(
        namespace_keys(&store, &target).await,
        [
            metadata_manifest_object(&target, &ManifestNo(1)),
            snapshot_record(&target, &fork_basis.fork_point_snapshot_id),
        ]
    );
    let fork_snapshot_id = &fork_basis.source_snapshot_id;
    let mut expected = vec![
        snapshot_record(&source, &snapshot.snapshot_id),
        snapshot_record(&source, fork_snapshot_id),
    ];
    expected.sort();
    let records = store
        .list_prefix(&format!("namespaces/{source}/snapshots/"))
        .await
        .expect("list records");
    assert_eq!(records, expected);
    namespace_engine(&store, &target, &context)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &target),
            Default::default(),
        )
        .await
        .expect("delete the initializing target");
    assert!(head_state(&store, &target).await.status.is_deleted());
}

/// Checks that a fork that finishes an initializing target reads the target
/// again after its publication budget starts. A caller that found the target
/// initializing, and then paused while the target was deleted and retired,
/// gets `namespace_deleted`, and the fork writes no fork snapshot on the
/// source that no retirement would delete.
#[tokio::test]
async fn a_fork_with_a_stale_initializing_target_writes_nothing_after_the_target_retires() {
    let directory = tempdir().expect("tempdir");
    let source = namespace_id("source");
    let target = namespace_id("target");
    let store = FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(snapshot_prefix(&target)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("fork point snapshot refused".to_owned()),
    );
    let context = default_writer();
    seed_source_namespace_for_fork(&store, &source, &context).await;
    let engine = namespace_engine(&store, &source, &context);
    let snapshot = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("basis".to_owned()),
            None,
            namespace_fixture(&store, &source, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("snapshot");
    let actor_id = loonfs_test_support::test_actor();
    store.fail_all();
    engine
        .fork_namespace_at_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            engine.find_fork_target(&target).await.expect("free ID"),
            &actor_id,
            &snapshot.snapshot_id,
        )
        .await
        .expect_err("the fork point snapshot put fails");
    store.clear();
    let stale = engine
        .find_fork_target(&target)
        .await
        .expect("the target is initializing");

    namespace_engine(&store, &target, &context)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &target),
            Default::default(),
        )
        .await
        .expect("delete the initializing target");
    let mut aged = context.clone();
    aged.now_ms = namespace_store(&store, &target)
        .load_read_state()
        .await
        .expect("target tombstone")
        .status
        .deleted_at_ms()
        .expect("deletion stamp")
        + loonfs_core::limits::GC_GRACE_WINDOW_MS;
    namespace_store(&store, &target)
        .gc(&aged.clock())
        .await
        .expect("retire the target");
    assert_eq!(
        namespace_store(&store, &target)
            .load_read_state()
            .await
            .expect_err("the target is retired")
            .code(),
        ErrorCode::NamespaceDeleted
    );

    let error = engine
        .fork_namespace_at_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            stale,
            &actor_id,
            &snapshot.snapshot_id,
        )
        .await
        .expect_err("the target was retired after the caller found it");
    assert_eq!(error.code(), ErrorCode::NamespaceDeleted);
    assert_eq!(
        store
            .list_prefix(&snapshot_prefix(&source))
            .await
            .expect("list the source's snapshots"),
        [snapshot_record(&source, &snapshot.snapshot_id)],
        "no fork snapshot for the retired target"
    );
}

async fn seed_source_namespace_for_fork<S: ObjectStore + ?Sized>(
    store: &S,
    source_namespace_id: &NamespaceId,
    context: &WriterAt,
) {
    NamespaceFixture::new(store, source_namespace_id, context)
        .create()
        .await
        .expect("bootstrap source namespace");
    NamespaceFixture::new(store, source_namespace_id, context)
        .write_file_bytes("/docs/shared.txt", b"base", Some(&commit_id("seed-shared")))
        .await
        .expect("seed shared file");
}

/// Checks that a fork keeps the IDs of the inodes it inherits, and that the
/// inodes that the fork and its source create later have IDs of their own,
/// even when both create an inode at the same sequence and create number.
#[tokio::test]
async fn a_fork_keeps_inherited_inode_ids_and_generates_its_own() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let context = default_writer();
    let source_namespace_id = namespace_id("demo");
    let fork_namespace_id = NamespaceId::parse("fork").expect("valid namespace id");
    seed_source_namespace_for_fork(&store, &source_namespace_id, &context).await;
    fork_namespace(&store, &source_namespace_id, &fork_namespace_id, &context)
        .await
        .expect("fork namespace");

    let mut ids = std::collections::BTreeSet::from([loonfs_types::ROOT_INODE_ID]);
    for path in ["/docs", "/docs/shared.txt"] {
        let source = resolve_path(&store, &source_namespace_id, path)
            .await
            .expect("source path")
            .inode_id;
        let fork = resolve_path(&store, &fork_namespace_id, path)
            .await
            .expect("inherited path")
            .inode_id;
        assert_eq!(fork, source, "{path} keeps its inode ID in the fork");
        assert!(ids.insert(source), "{path} has an ID of its own");
    }
    let mut created = Vec::new();
    for namespace_id in [&source_namespace_id, &fork_namespace_id] {
        NamespaceFixture::new(&store, namespace_id, &context)
            .write_file_bytes("/docs/new.txt", b"new", None)
            .await
            .expect("create a file after the fork");
        let inode_id = resolve_path(&store, namespace_id, "/docs/new.txt")
            .await
            .expect("created path")
            .inode_id;
        assert!(
            ids.insert(inode_id),
            "a file created in `{namespace_id}` after the fork has a new ID"
        );
        created.push(inode_id);
    }
    // Both files are the first inode that the next commit after the fork
    // point creates, so the two IDs have the same high word, and the random
    // low word keeps them apart.
    assert_eq!(created[0].0 >> 64, created[1].0 >> 64);
}

/// Creates a source namespace and a fork of it in a new local store, and
/// returns the store's temporary directory, the store, the source's ID, and a
/// read context of the fork.
async fn source_and_fork_context() -> (
    tempfile::TempDir,
    LocalFsStore,
    NamespaceId,
    loonfs_core::RuntimeReadContext,
) {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let context = default_writer();
    let source_namespace_id = namespace_id("demo");
    let fork_namespace_id = namespace_id("fork");
    seed_source_namespace_for_fork(&store, &source_namespace_id, &context).await;
    fork_namespace(&store, &source_namespace_id, &fork_namespace_id, &context)
        .await
        .expect("fork namespace");
    let fork_context = read_context(&store, &fork_namespace_id).await;
    (temp_dir, store, source_namespace_id, fork_context)
}

/// Checks that reading a file through the source namespace's engine with a
/// read context of the fork panics.
#[tokio::test]
#[should_panic(expected = "a namespace store should act only on its own namespace's head")]
async fn a_read_with_another_namespaces_context_panics() {
    let (_temp_dir, store, source_namespace_id, fork_context) = source_and_fork_context().await;
    let _ = namespace_engine(&store, &source_namespace_id, &default_writer())
        .read_file("/docs/shared.txt", &fork_context, None)
        .await;
}

/// Checks that reading the namespace metadata through the source namespace's
/// engine with a read context of the fork panics.
#[tokio::test]
#[should_panic(expected = "a namespace store should act only on its own namespace's head")]
async fn namespace_metadata_with_another_namespaces_context_panics() {
    let (_temp_dir, store, source_namespace_id, fork_context) = source_and_fork_context().await;
    let _ = namespace_engine(&store, &source_namespace_id, &default_writer())
        .namespace_metadata(&fork_context)
        .await;
}

/// Checks that beginning an upload through the source namespace's engine with
/// a read context of the fork panics.
#[tokio::test]
#[should_panic(expected = "a namespace store should act only on its own namespace's head")]
async fn an_upload_with_another_namespaces_context_panics() {
    let (_temp_dir, store, source_namespace_id, fork_context) = source_and_fork_context().await;
    let _ = namespace_engine(&store, &source_namespace_id, &default_writer())
        .begin_upload(&fork_context, &loonfs_test_support::test_actor())
        .await;
}

/// Checks that listing snapshots through the source namespace's engine with
/// a read context of the fork panics.
#[tokio::test]
#[should_panic(expected = "a namespace store should act only on its own namespace's head")]
async fn a_snapshot_listing_with_another_namespaces_context_panics() {
    let (_temp_dir, store, source_namespace_id, fork_context) = source_and_fork_context().await;
    let engine = namespace_engine(&store, &source_namespace_id, &default_writer());
    let _ = engine
        .list_snapshots_page(
            &loonfs_core::test_support::administrator(&engine),
            &fork_context,
            loonfs_types::PageRequest {
                limit: loonfs_test_support::ids::page_limit(1),
                cursor: None,
            },
        )
        .await;
}

/// Checks that aborting an upload through the source namespace's engine with
/// the fork's head panics before the session is loaded.
#[tokio::test]
#[should_panic(expected = "a namespace store should act only on its own namespace's head")]
async fn an_abort_with_another_namespaces_head_panics() {
    let (_temp_dir, store, source_namespace_id, fork_context) = source_and_fork_context().await;
    let _ = namespace_engine(&store, &source_namespace_id, &default_writer())
        .abort_upload(
            fork_context.read_basis(),
            &loonfs_types::UploadId::generate(),
            &loonfs_test_support::test_actor(),
        )
        .await;
}

async fn head_state<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> loonfs_core::control::NamespaceReadState {
    namespace_store(store, namespace_id)
        .load_read_state()
        .await
        .expect("load head")
}

async fn namespace_keys<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<String> {
    store
        .list_prefix(&format!("namespaces/{}/", namespace_id.as_str()))
        .await
        .expect("list namespace prefix")
}

#[tokio::test]
async fn a_created_namespace_reads_manifest_two_before_its_first_fold() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let context = default_writer();
    let namespace_id = namespace_id("demo");

    let created = NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap namespace");
    assert_eq!(created.namespace_id, namespace_id);
    assert_eq!(created.head_seq, CommitSeq(0));
    assert_eq!(created.retention_floor_seq, CommitSeq(0));
    assert_eq!(
        namespace_keys(&store, &namespace_id).await,
        vec![
            metadata_manifest_object(&namespace_id, &ManifestNo(1)),
            metadata_manifest_object(&namespace_id, &ManifestNo(2)),
        ],
        "creation publishes manifests one and two"
    );

    let root_entry = resolve_path(&store, &namespace_id, "/")
        .await
        .expect("a fresh namespace serves reads");
    assert_eq!(
        root_entry.inode_kind(),
        loonfs_types::EntryInodeKind::Directory
    );
    let anchor = namespace_store(&store, &namespace_id)
        .load_live_read_anchor(observed_now())
        .await
        .expect("anchor");
    assert_eq!(
        anchor.current_manifest().payload().manifest_no,
        ManifestNo(2)
    );
    assert_eq!(
        anchor.current_manifest().retention_floor_seq(),
        CommitSeq(0)
    );

    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/docs/first.txt", b"hello", Some(&commit_id("first-write")))
        .await
        .expect("a fresh namespace accepts writes");
    let file = read_file_bytes(&store, &namespace_id, "/docs/first.txt")
        .await
        .expect("read back");
    assert_eq!(file.bytes, b"hello");
    let content_ref = file.entry.content_ref().expect("content reference");
    let content_key = content_blob(&created.pool_id, &content_ref.content_id);
    let keys = namespace_keys(&store, &namespace_id).await;
    assert!(
        keys.iter().all(|key| key == &content_key
            || key.starts_with(&format!("namespaces/{namespace_id}/manifests/"))
            || key.starts_with(&format!("namespaces/{}/wal/", namespace_id.as_str()))),
        "only control, WAL, and the uploaded content exist before the first fold: {keys:?}"
    );

    namespace_engine(&store, &namespace_id, &context)
        .fold_in_new_session()
        .await
        .expect("fold");
    assert!(
        store
            .head(&metadata_manifest_object(&namespace_id, &ManifestNo(5)))
            .await
            .expect("probe root")
            .is_some(),
        "the fold follows the writer acquisitions"
    );
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/docs/first.txt")
            .await
            .expect("read after fold")
            .bytes,
        b"hello"
    );
    let anchor = namespace_store(&store, &namespace_id)
        .load_live_read_anchor(observed_now())
        .await
        .expect("anchor after fold");
    assert_eq!(
        anchor.current_manifest().payload().manifest_no,
        ManifestNo(5)
    );
}

/// Checks that two forks with the same request into one target both succeed
/// with one fork snapshot and one manifest 2, and that of a create and a fork
/// for one ID, exactly one wins.
#[tokio::test]
async fn concurrent_installs_of_one_target_leave_exactly_one_winner() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let context = default_writer();
    let source = namespace_id("source");
    let target = NamespaceId::parse("target").expect("valid namespace id");
    seed_source_namespace_for_fork(store.as_ref(), &source, &context).await;

    let mut second = context.clone();
    second.writer_id = loonfs_types::WriterId::parse("writer-second").expect("writer id");
    // The first fork waits at its put of manifest 2, and the second fork, with
    // the same request, finishes the target from manifest 1 meanwhile.
    let gate = BlockingStore::new(
        store.clone(),
        KeyPredicate::exact(metadata_manifest_object(&target, &ManifestNo(2))),
        OperationSelector::PutCreateIfAbsent,
    );
    gate.block_next();
    let (first, finisher) =
        tokio::join!(fork_namespace(&gate, &source, &target, &context), async {
            gate.wait_until_blocked().await;
            let finished = fork_namespace(store.as_ref(), &source, &target, &second).await;
            gate.release();
            finished
        });
    let first = first.expect("the first fork succeeds");
    assert_eq!(finisher.expect("the same request succeeds"), first);
    let fork_basis = head_state(store.as_ref(), &target)
        .await
        .fork_basis
        .expect("a fork basis");
    let source_snapshot_id = fork_basis.source_snapshot_id;
    let fork_snapshots = store
        .list_prefix(&snapshot_prefix(&source))
        .await
        .expect("list snapshots")
        .into_iter()
        .filter(|key| key.contains(source_snapshot_id.as_str()))
        .count();
    assert_eq!(fork_snapshots, 1);
    assert_eq!(
        namespace_keys(store.as_ref(), &target).await,
        [
            metadata_manifest_object(&target, &ManifestNo(1)),
            metadata_manifest_object(&target, &ManifestNo(2)),
            snapshot_record(&target, &fork_basis.fork_point_snapshot_id),
        ]
    );

    // A create racing a fork for a fresh id: same rule, and the loser never
    // sees a half-installed namespace.
    let contested = NamespaceId::parse("contested").expect("valid namespace id");
    let contested_fixture = NamespaceFixture::new(store.as_ref(), &contested, &context);
    let (created, forked) = tokio::join!(
        contested_fixture.create(),
        fork_namespace(store.as_ref(), &source, &contested, &second),
    );
    assert_eq!(
        usize::from(created.is_ok()) + usize::from(forked.is_ok()),
        1,
        "exactly one of create and fork may win: {created:?} {forked:?}"
    );
    let head = head_state(store.as_ref(), &contested).await;
    assert_eq!(
        head.status,
        loonfs_types::format::control::NamespaceStatus::Active {}
    );
    if created.is_ok() {
        assert!(head.fork_basis.is_none(), "the create won");
    } else {
        assert!(head.fork_basis.is_some(), "the fork won");
    }
}

#[tokio::test]
async fn fork_namespace_reads_inherited_content_and_isolates_metadata() {
    async fn upload_content<S: ObjectStore + ?Sized>(
        store: &S,
        namespace_id: &NamespaceId,
        bytes: &[u8],
        context: &WriterAt,
    ) -> loonfs_types::ContentRef {
        let live_context = loonfs_core::test_support::manifest_context(store, namespace_id).await;
        let engine = namespace_engine(store, namespace_id, context);
        let upload = engine
            .begin_upload(&live_context, &loonfs_test_support::test_actor())
            .await
            .expect("begin upload");
        let staged = engine
            .upload_content(
                &live_context,
                &upload.upload_id,
                bytes,
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("upload bytes");
        let completed = engine
            .complete_upload(
                &live_context,
                &upload.upload_id,
                loonfs_types::CompleteUploadBody::ServiceProxied {},
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("complete upload");
        assert_eq!(completed.response.content_ref(), staged.content_ref());
        staged.content_ref().expect("staged content").clone()
    }

    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::metadata_segments(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::content_blob(),
    )));
    let context = default_writer();
    let source_namespace_id = namespace_id("demo");
    let clone_namespace_id = NamespaceId::parse("clone").expect("valid namespace id");

    NamespaceFixture::new(&store, &source_namespace_id, &context)
        .create()
        .await
        .expect("bootstrap source");
    let source_ref = upload_content(&store, &source_namespace_id, b"base", &context).await;
    submit_operation(
        &store,
        &source_namespace_id,
        commit_id("seed-shared"),
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/docs/shared.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(source_ref),
            behavior: DestinationBehavior::Replace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
        &context,
    )
    .await
    .expect("seed shared file");
    namespace_engine(&store, &source_namespace_id, &context)
        .create_snapshot(
            &loonfs_core::test_support::administrator_of(&store, &source_namespace_id),
            Some("test-snapshot".to_owned()),
            None,
            namespace_fixture(&store, &source_namespace_id, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("create source snapshot before fork");

    let source_head = head_state(&store, &source_namespace_id).await;
    assert_eq!(source_head.seq, CommitSeq(1));
    store.reset();
    store.inner().reset();
    let forked = fork_namespace(&store, &source_namespace_id, &clone_namespace_id, &context)
        .await
        .expect("fork namespace");
    assert_eq!(forked.namespace_id, clone_namespace_id);
    assert_eq!(forked.head_seq, CommitSeq(1));
    assert_eq!(forked.retention_floor_seq, CommitSeq(1));
    assert_eq!(
        store.count(OperationSelector::Read),
        0,
        "fork should validate manifest descriptors without loading metadata segment payloads"
    );

    let clone_head = head_state(&store, &clone_namespace_id).await;
    let fork_basis = clone_head.fork_basis.clone().expect("fork basis");
    assert_eq!(
        namespace_keys(&store, &clone_namespace_id).await,
        vec![
            metadata_manifest_object(&clone_namespace_id, &ManifestNo(1)),
            metadata_manifest_object(&clone_namespace_id, &ManifestNo(2)),
            snapshot_record(&clone_namespace_id, &fork_basis.fork_point_snapshot_id),
        ],
        "a fork target writes only its own manifests and its fork point snapshot"
    );

    assert_eq!(clone_head.seq, CommitSeq(1));
    let clone_anchor = namespace_store(&store, &clone_namespace_id)
        .load_live_read_anchor(observed_now())
        .await
        .expect("clone anchor");
    assert_eq!(
        clone_anchor.current_manifest().retention_floor_seq(),
        CommitSeq(1),
        "a fork's active manifest starts its retention floor at the fork point"
    );
    assert_eq!(fork_basis.manifest.owner_namespace_id, source_namespace_id);
    assert_eq!(fork_basis.manifest.head_seq, CommitSeq(1));
    assert_eq!(
        fork_basis.source_snapshot_id.manifest_no(),
        fork_basis.manifest.manifest_no
    );

    let source_record =
        load_snapshot_record(&store, &source_namespace_id, &fork_basis.source_snapshot_id).await;
    assert_eq!(source_record.head_seq, CommitSeq(1));
    // The fork basis and the fork snapshot must use the same manifest.
    assert_eq!(source_record.manifest(), fork_basis.manifest);
    assert_matches!(
        &source_record.owner,
        SnapshotOwner::Fork {
            target_namespace_id,
            ..
        }
            if *target_namespace_id == clone_namespace_id,
        "fork record is owned by its target namespace"
    );

    let duplicate_error =
        fork_namespace(&store, &source_namespace_id, &clone_namespace_id, &context)
            .await
            .expect_err("duplicate fork target");
    assert_eq!(duplicate_error.code(), ErrorCode::NamespaceExists);

    let source_entry = resolve_path(&store, &source_namespace_id, "/docs/shared.txt")
        .await
        .expect("source stat");
    let clone_entry = resolve_path(&store, &clone_namespace_id, "/docs/shared.txt")
        .await
        .expect("clone stat");
    assert_eq!(source_entry.content_ref(), clone_entry.content_ref());
    let inherited_ref = source_entry.content_ref().expect("file content").clone();
    let source_boundary = boundary(&source_namespace_id);
    let source_manifests = metadata_manifest_prefix(&source_namespace_id);
    let guarded = FailStore::new(
        store.clone(),
        KeyPredicate::new(move |key| key == source_boundary || key.starts_with(&source_manifests)),
        OperationSelector::Read,
        InjectedError::Transport("source head must not be read".to_owned()),
    );
    guarded.fail_all();
    assert_eq!(
        read_file_bytes(&guarded, &clone_namespace_id, "/docs/shared.txt")
            .await
            .expect("read clone")
            .bytes,
        b"base"
    );
    assert_eq!(guarded.attempts(), 0);
    assert_eq!(store.inner().counts().puts, 0);
    assert_eq!(
        store.inner().take_get_keys(),
        vec![loonfs_objectstore::keys::content_blob(
            &forked.pool_id,
            &inherited_ref.content_id
        )]
    );
    let stale_clone_changes = list_changes_after(&store, &clone_namespace_id, CommitSeq(0))
        .await
        .expect_err("old cursor");
    assert_eq!(stale_clone_changes.code(), ErrorCode::BelowRetentionFloor);
    let empty_clone_changes = list_changes_after(&store, &clone_namespace_id, CommitSeq(1))
        .await
        .expect("empty changes");
    assert!(empty_clone_changes.changes.is_empty());

    NamespaceFixture::new(&store, &source_namespace_id, &context)
        .write_file_bytes(
            "/docs/shared.txt",
            b"source-after-fork",
            Some(&commit_id("source-after-fork")),
        )
        .await
        .expect("source replace");
    assert_eq!(
        read_file_bytes(&store, &clone_namespace_id, "/docs/shared.txt")
            .await
            .expect("read clone after source write")
            .bytes,
        b"base"
    );

    let uploaded_ref =
        upload_content(&store, &clone_namespace_id, b"clone-after-fork", &context).await;
    let clone_write = submit_operation(
        &store,
        &clone_namespace_id,
        commit_id("clone-after-fork"),
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/docs/shared.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(uploaded_ref.clone()),
            behavior: DestinationBehavior::Replace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
        &context,
    )
    .await
    .expect("clone replace");
    assert_eq!(clone_write.committed_seq, CommitSeq(2));
    // An upload in a fork is stored under the prefix of its source's pool,
    // so the fork's own prefix stores no content and no upload records.
    let pool_id = &forked.pool_id;
    assert!(store
        .head(&content_blob(pool_id, &uploaded_ref.content_id))
        .await
        .expect("pool content")
        .is_some());
    assert!(namespace_keys(&store, &clone_namespace_id)
        .await
        .iter()
        .all(|key| !key.contains("/content/") && !key.contains("/uploads/")));
    assert_eq!(
        read_file_bytes(&store, &source_namespace_id, "/docs/shared.txt")
            .await
            .expect("read source")
            .bytes,
        b"source-after-fork"
    );
    assert_eq!(
        read_file_bytes(&store, &clone_namespace_id, "/docs/shared.txt")
            .await
            .expect("read clone")
            .bytes,
        b"clone-after-fork"
    );

    let clone_changes = list_changes_after(&store, &clone_namespace_id, CommitSeq(1))
        .await
        .expect("clone changes");
    assert_eq!(clone_changes.changes.len(), 1);
    assert_eq!(clone_changes.changes[0].committed_seq, CommitSeq(2));

    // The target's own first fold inherits the source's segments by
    // reference and adds only its own delta run.
    namespace_engine(&store, &clone_namespace_id, &context)
        .fold_in_new_session()
        .await
        .expect("fold clone");
    let clone_root = namespace_store(&store, &clone_namespace_id)
        .load_current_manifest()
        .await
        .expect("clone metadata root");
    let clone_manifest_bytes = store
        .get(
            &metadata_manifest_object(&clone_namespace_id, &clone_root.manifest().manifest_no),
            None,
        )
        .await
        .expect("read clone manifest")
        .expect("clone manifest exists");
    let clone_manifest =
        decode_namespace_manifest_json(&clone_manifest_bytes).expect("decode clone manifest");
    assert!(
        clone_manifest
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .any(|descriptor| descriptor.owner_namespace_id == source_namespace_id),
        "the target keeps referencing source-owned metadata segments"
    );
    assert_eq!(
        read_file_bytes(&store, &clone_namespace_id, "/docs/shared.txt")
            .await
            .expect("read clone after its own fold")
            .bytes,
        b"clone-after-fork"
    );
    let engine = namespace_engine(&store, &clone_namespace_id, &context);
    let every_group_due = NamespaceFixture::new(&store, &clone_namespace_id, &context)
        .with_run_policy(loonfs_core::test_support::one_delta_run_policy());
    let mut revisions_compacted = false;
    for _ in 0..16 {
        let report = every_group_due
            .compact_from_current()
            .await
            .expect("compact clone");
        match report {
            loonfs_core::CompactionUnitOutcome::NotNeeded => break,
            loonfs_core::CompactionUnitOutcome::Published { group, .. } => {
                revisions_compacted |= group == loonfs_types::MetadataFamilyGroup::FileRevisions;
            }
            other => panic!("expected bounded compaction, got {other:?}"),
        }
    }
    assert!(revisions_compacted);
    let read_context = crate::common::read_context(&store, &clone_namespace_id).await;
    let revisions = engine
        .list_file_revisions_by_inode_page(
            clone_entry.inode_id,
            loonfs_types::PageRequest {
                limit: loonfs_test_support::ids::page_limit(10),
                cursor: None,
            },
            &read_context,
        )
        .await
        .expect("compacted history");
    assert_eq!(revisions.items.len(), 2);
    assert_eq!(revisions.items[1].content_ref, inherited_ref);
}

/// The inode rows that the current manifest's segments store.
async fn inode_rows<S: ObjectStore + ?Sized>(store: &S, namespace_id: &NamespaceId) -> u64 {
    namespace_store(store, namespace_id)
        .load_statistics()
        .await
        .expect("load the namespace's statistics")
        .inode_count
}

/// Checks that a fork's base compactions remove the rows of a deletion that
/// the fork inherited, before any commit in the fork, because the fork's
/// retention floor starts at its fork point, so every inherited deletion has
/// expired. The compactions run as the fork's writer, which claims the fork. The source keeps
/// its rows, and the fork's first write commits right after the fork point.
#[tokio::test]
async fn a_fork_removes_an_inherited_deletions_rows_in_its_writers_first_compaction() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let context = default_writer();
    let source_namespace_id = namespace_id("source");
    let fork_namespace_id = NamespaceId::parse("fork").expect("valid namespace id");
    NamespaceFixture::new(&store, &source_namespace_id, &context)
        .create()
        .await
        .expect("bootstrap source");
    // Each file is folded into a run of its own, so the fork inherits more
    // than one run of the inode and revision groups, and its compaction of
    // those groups has a window to compact.
    let source = namespace_engine(&store, &source_namespace_id, &context);
    for (path, commit) in [("/old/a.txt", "seed-old"), ("/kept.txt", "seed-kept")] {
        NamespaceFixture::new(&store, &source_namespace_id, &context)
            .write_file_bytes(path, b"body", Some(&commit_id(commit)))
            .await
            .expect("seed a file");
        source.fold_in_new_session().await.expect("fold the file");
    }
    submit_operation(
        &store,
        &source_namespace_id,
        commit_id("delete-old"),
        FilesystemOperation::DeletePath {
            path: AbsolutePath::parse("/old").expect("path"),
            behavior: loonfs_types::DeleteDirectoryBehavior::Recursive,
            expected_inode_id: None,
        },
        &context,
    )
    .await
    .expect("delete /old");
    source
        .fold_in_new_session()
        .await
        .expect("fold the deletion");
    fork_namespace(&store, &source_namespace_id, &fork_namespace_id, &context)
        .await
        .expect("fork");
    let fork_head = head_state(&store, &fork_namespace_id).await;
    let source_rows = inode_rows(&store, &source_namespace_id).await;
    let fork_rows = inode_rows(&store, &fork_namespace_id).await;
    assert_eq!(fork_rows, source_rows);

    loonfs_core::test_support::NamespaceFixture::new(
        &store,
        &fork_namespace_id,
        &loonfs_core::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
    assert_eq!(
        inode_rows(&store, &fork_namespace_id).await,
        fork_rows - 2,
        "the fork removes the rows of /old and /old/a.txt"
    );
    assert_eq!(
        inode_rows(&store, &source_namespace_id).await,
        source_rows,
        "the source keeps the rows of its deletion in the trash"
    );
    let after_compaction = head_state(&store, &fork_namespace_id).await;
    assert_eq!(after_compaction.seq, fork_head.seq);
    assert_eq!(
        after_compaction.writer_epoch.0,
        fork_head.writer_epoch.0 + 1,
        "the fork's compaction runs as the fork's writer, which claims the fork first"
    );

    let first_write = NamespaceFixture::new(&store, &fork_namespace_id, &context)
        .write_file_bytes("/new.txt", b"new", Some(&commit_id("fork-first-write")))
        .await
        .expect("the fork's first write");
    assert_eq!(first_write.committed_seq.0, fork_head.seq.0 + 1);
}

#[tokio::test]
async fn nested_fork_survives_ancestor_and_parent_delete_and_collection() {
    let temp_dir = tempdir().expect("tempdir");
    let ancestor = NamespaceId::parse("ancestor").expect("valid namespace id");
    let parent = NamespaceId::parse("parent").expect("valid namespace id");
    let descendant = NamespaceId::parse("descendant").expect("valid namespace id");
    let context = default_writer();
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    seed_source_namespace_for_fork(&store, &ancestor, &context).await;
    fork_namespace(&store, &ancestor, &parent, &context)
        .await
        .expect("fork parent");
    fork_namespace(&store, &parent, &descendant, &context)
        .await
        .expect("fork descendant");

    NamespaceFixture::new(&store, &descendant, &context)
        .write_file_bytes(
            "/docs/own.txt",
            b"own",
            Some(&commit_id("descendant-write")),
        )
        .await
        .expect("write descendant");
    let engine = namespace_engine(&store, &descendant, &context);
    engine.fold_in_new_session().await.expect("fold descendant");
    let (_, published) = loonfs_core::test_support::NamespaceFixture::new(
        &store,
        &descendant,
        &loonfs_core::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
    assert!(published > 0);

    namespace_engine(&store, &parent, &context)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &parent),
            loonfs_core::DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete parent");
    namespace_engine(&store, &ancestor, &context)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &ancestor),
            loonfs_core::DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete ancestor");

    let mut aged = context.clone();
    aged.now_ms = u64::MAX / 2;
    namespace_store(&store, &ancestor)
        .gc(&aged.clock())
        .await
        .expect("collect ancestor");

    assert_eq!(
        read_file_bytes(&store, &descendant, "/docs/shared.txt")
            .await
            .expect("descendant reads through its retained ancestry")
            .bytes,
        b"base"
    );
    let parent_deadline = namespace_store(&store, &parent)
        .load_read_state()
        .await
        .expect("parent tombstone")
        .status
        .deleted_at_ms()
        .expect("deletion stamp")
        + loonfs_core::limits::GC_GRACE_WINDOW_MS;
    let parent_waiting = namespace_store(&store, &parent)
        .gc(&aged.clock())
        .await
        .expect("parent waits");
    assert_eq!(parent_waiting.retires_at_ms, Some(parent_deadline));
    let ancestor_waiting = namespace_store(&store, &ancestor)
        .gc(&aged.clock())
        .await
        .expect("ancestor waits");
    assert_eq!(ancestor_waiting.deleted_snapshots_by_owner.fork, 0);
    namespace_engine(&store, &descendant, &aged)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &descendant),
            Default::default(),
        )
        .await
        .expect("delete descendant");
    aged.now_ms = namespace_store(&store, &descendant)
        .load_read_state()
        .await
        .expect("descendant tombstone")
        .status
        .deleted_at_ms()
        .expect("deletion stamp");
    let retired = namespace_store(&store, &descendant)
        .gc(&aged.clock())
        .await
        .expect("retire descendant");
    let descendant_deadline = retired
        .retires_at_ms
        .expect("descendant retired despite compaction");
    let waiting = namespace_store(&store, &parent)
        .gc(&aged.clock())
        .await
        .expect("wait for descendant grace");
    assert_eq!(waiting.deleted_snapshots_by_owner.fork, 0);
    aged.now_ms = descendant_deadline;
    namespace_store(&store, &descendant)
        .gc(&aged.clock())
        .await
        .expect("descendant releases its fork snapshot");
    let released = namespace_store(&store, &parent)
        .gc(&aged.clock())
        .await
        .expect("parent releases its fork snapshots");
    assert_eq!(released.deleted_snapshots_by_owner.fork, 2);
    assert_eq!(released.retires_at_ms, Some(parent_deadline));
    let released = namespace_store(&store, &ancestor)
        .gc(&aged.clock())
        .await
        .expect("collect ancestor after parent releases its snapshot");
    assert_eq!(released.deleted_snapshots_by_owner.fork, 0);
    assert!(released.retires_at_ms.is_some());
}

#[tokio::test]
async fn a_fork_survives_a_concurrent_collection() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let context = default_writer();
    let source = namespace_id("source");
    let clone = NamespaceId::parse("clone").expect("valid namespace id");
    seed_source_namespace_for_fork(store.as_ref(), &source, &context).await;

    // The fork waits at its put of the fork point snapshot, after manifest 1
    // and before the fork snapshot on the source exists. Meanwhile the
    // source folds a newer commit, which replaces the manifest that the
    // fork is built from, and runs a collection timed past the grace window
    // after every object was written: the temporary snapshot that the fork
    // is built from is then the only thing that keeps that manifest.
    let gate = BlockingStore::new(
        store.clone(),
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&clone)),
        OperationSelector::PutCreateIfAbsent,
    );
    gate.block_next();
    let source_store = namespace_store(store.as_ref(), &source);
    // The store's provider timestamps are the wall clock's, as the fork's
    // clock is, so the collection's clock is the wall clock's past the grace
    // window.
    let now_ms = loonfs_core::time::WallClock::now_ms(&loonfs_core::time::SystemWallClock);
    let aged = loonfs_core::test_support::writer_at(
        "writer-a",
        now_ms + loonfs_core::limits::GC_GRACE_WINDOW_MS + 60_000,
    );
    let (forked, collected) =
        tokio::join!(fork_namespace(&gate, &source, &clone, &context), async {
            gate.wait_until_blocked().await;
            let source_fixture = namespace_fixture(store.as_ref(), &source, &context);
            source_fixture
                .write_file_bytes("/docs/newer.txt", b"newer", None)
                .await
                .expect("the source's newer commit");
            source_fixture
                .folded_manifest()
                .await
                .expect("fold the newer commit");
            let collected = source_store.gc(&aged.clock()).await;
            gate.release();
            collected
        });
    forked.expect("the fork succeeds");
    collected.expect("the collection finishes");
    let built_from = head_state(store.as_ref(), &clone)
        .await
        .fork_basis
        .expect("a fork basis")
        .forked_from_snapshot_id
        .manifest_no();
    let present = |manifest_no: ManifestNo| {
        let key = metadata_manifest_object(&source, &manifest_no);
        let store = store.clone();
        async move {
            store
                .get(&key, None)
                .await
                .expect("read the source's manifest")
                .is_some()
        }
    };
    assert!(
        !present(ManifestNo(1)).await,
        "the collection deletes a replaced manifest that nothing keeps"
    );
    assert!(
        present(built_from).await,
        "the temporary snapshot keeps the replaced manifest {built_from}"
    );
    assert_eq!(
        head_state(store.as_ref(), &clone).await.status,
        loonfs_types::format::control::NamespaceStatus::Active {}
    );
    assert_eq!(
        read_file_bytes(store.as_ref(), &clone, "/docs/shared.txt")
            .await
            .expect("the target reads its inherited file")
            .bytes,
        b"base"
    );
}

#[tokio::test]
async fn fork_namespace_rejects_corrupt_source_manifest_descriptors() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let context = default_writer();
    let source_namespace_id = namespace_id("demo");
    let clone_namespace_id = NamespaceId::parse("clone").expect("valid namespace id");

    seed_source_namespace_for_fork(&store, &source_namespace_id, &context).await;
    let snapshot = namespace_engine(&store, &source_namespace_id, &context)
        .create_snapshot(
            &loonfs_core::test_support::administrator_of(&store, &source_namespace_id),
            Some("test-snapshot".to_owned()),
            None,
            namespace_fixture(&store, &source_namespace_id, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("create source snapshot");

    let source_record =
        load_snapshot_record(&store, &source_namespace_id, &snapshot.snapshot_id).await;
    let manifest_key = metadata_manifest_object(
        &source_namespace_id,
        &source_record.snapshot_id.manifest_no(),
    );
    let manifest_bytes = store
        .get(&manifest_key, None)
        .await
        .expect("read source manifest")
        .expect("source manifest exists");
    let mut manifest = decode_namespace_manifest_json(&manifest_bytes)
        .expect("decode source manifest")
        .into_payload();
    // Without its slot index, a run has fewer slot-index rows than
    // child-index rows.
    manifest.runs.iter_mut().for_each(|run| {
        run.segments
            .retain(|descriptor| descriptor.family != MetadataRowFamily::DirentryBindings);
    });
    let manifest = loonfs_types::format::manifest::encode_namespace_manifest_json(manifest)
        .expect("rebuild manifest checksum")
        .into_envelope();
    let corrupted = encode_namespace_manifest_json(manifest.payload().clone())
        .expect("encode corrupt manifest")
        .into_bytes();
    replace_object(&store, &manifest_key, Bytes::from(corrupted))
        .await
        .expect("overwrite source manifest");

    let error = fork_namespace(&store, &source_namespace_id, &clone_namespace_id, &context)
        .await
        .expect_err("corrupt source manifest should block fork");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt);
    assert!(
        namespace_keys(&store, &clone_namespace_id).await.is_empty(),
        "a failed fork leaves the target absent"
    );
}

#[tokio::test]
async fn fork_source_snapshot_failure_leaves_target_namespace_absent() {
    let temp_dir = tempdir().expect("tempdir");
    let source_namespace_id = namespace_id("demo");
    let clone_namespace_id = NamespaceId::parse("clone").expect("valid namespace id");
    let context = default_writer();
    let store = FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(format!(
            "namespaces/{}/snapshots/",
            source_namespace_id.as_str()
        )),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("injected source snapshot failure".to_owned()),
    );
    store.fail_next(1);
    seed_source_namespace_for_fork(&store, &source_namespace_id, &context).await;

    let error = fork_namespace(&store, &source_namespace_id, &clone_namespace_id, &context)
        .await
        .expect_err("source snapshot failure should abort fork before target publication");
    assert_eq!(error.code(), ErrorCode::StoragePermissionDenied);
    assert!(
        namespace_keys(&store, &clone_namespace_id).await.is_empty(),
        "the target has no manifest before the temporary snapshot keeps the source basis"
    );
    assert!(
        namespace_store(&store, &source_namespace_id)
            .load_current_manifest()
            .await
            .is_ok(),
        "the source is untouched"
    );
}

#[tokio::test]
async fn a_create_losing_to_a_foreign_head_reports_the_id_as_taken() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    let context = default_writer();
    let inner = LocalFsStore::new(temp_dir.path()).expect("store");
    // Another create's manifest 1 for the same ID, with another retention
    // window, already durable.
    let foreign = loonfs_types::format::manifest::NamespaceManifestPayload {
        retention_window_ms: loonfs_types::RetentionWindow::new(7 * 24 * 60 * 60 * 1_000).ok(),
        ..loonfs_types::format::manifest::NamespaceManifestPayload::initial(
            namespace_id.clone(),
            loonfs_types::PoolId::generate(),
            1_000,
            loonfs_test_support::test_actor(),
        )
    };
    let foreign_bytes =
        loonfs_types::format::manifest::encode_namespace_manifest_json(foreign.clone())
            .map(|encoded| encoded.into_bytes())
            .expect("encode foreign head");
    let store = LostCreateStore::new(
        inner,
        KeyPredicate::exact(metadata_manifest_object(
            &namespace_id,
            &loonfs_types::ManifestNo(1),
        )),
        foreign_bytes.clone(),
    );

    let error = NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect_err("another namespace owns the id");
    assert_eq!(error.code(), ErrorCode::NamespaceExists);
    assert_eq!(
        store
            .get(
                &metadata_manifest_object(&namespace_id, &loonfs_types::ManifestNo(1)),
                None
            )
            .await
            .expect("read head")
            .expect("head exists")
            .to_vec(),
        foreign_bytes,
        "the losing create must not touch the winner's head"
    );
}

#[tokio::test]
async fn namespace_delete_blocks_reads_writes_and_forks() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let context = default_writer();
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    let content = namespace_store(&store, &namespace_id)
        .store_bytes_as_content(b"will vanish")
        .await
        .expect("stage content");
    submit_operation(
        &store,
        &namespace_id,
        CommitId::parse("before-delete").expect("valid commit id"),
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/keep.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
        &context,
    )
    .await
    .expect("commit before delete");

    // A stale precondition deletes nothing.
    let engine = namespace_engine(&store, &namespace_id, &context);
    let stale = engine
        .delete_namespace(
            &loonfs_core::test_support::administrator(&engine),
            loonfs_core::DeleteNamespaceOptions {
                expected_head_seq: Some(CommitSeq(0)),
            },
        )
        .await
        .expect_err("stale precondition");
    assert_eq!(stale.code(), ErrorCode::StaleHead);

    let response = engine
        .delete_namespace(
            &loonfs_core::test_support::administrator(&engine),
            loonfs_core::DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete namespace");
    assert_eq!(response.head_seq, CommitSeq(1));

    // Reads, commits, status, repeat deletes, and forks observe the deleted
    // head. A read context can't be built from it.
    let anchor = namespace_store(&store, &namespace_id)
        .load_read_anchor(observed_now())
        .await
        .expect("load the deleted head");
    let read = loonfs_core::RuntimeReadContext::new(&anchor.held_basis(), None)
        .expect_err("read after delete");
    assert_eq!(read.code(), ErrorCode::NamespaceDeleted);
    let commit = submit_operation(
        &store,
        &namespace_id,
        CommitId::parse("after-delete").expect("valid commit id"),
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse("/late.txt").expect("path"),
            content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
            behavior: DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
        &context,
    )
    .await
    .expect_err("commit after delete");
    assert_eq!(commit.code(), ErrorCode::NamespaceDeleted);
    let again = engine
        .delete_namespace(
            &loonfs_core::test_support::administrator(&engine),
            loonfs_core::DeleteNamespaceOptions::default(),
        )
        .await
        .expect_err("repeat delete");
    assert_eq!(again.code(), ErrorCode::NamespaceDeleted);
    let fork_target = NamespaceId::parse("fork-of-deleted").expect("valid namespace id");
    let fork = fork_namespace(&store, &namespace_id, &fork_target, &context).await;
    assert_eq!(
        fork.expect_err("fork of deleted source").code(),
        ErrorCode::NamespaceDeleted
    );
}

#[tokio::test]
#[allow(
    clippy::disallowed_methods,
    reason = "verifies physical WAL object preservation and deletion under GC"
)]
async fn gc_preserves_unfolded_data_then_collects_the_retired_prefix() {
    let temp_dir = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let context = default_writer();
    let namespace_id = namespace_id("demo");
    NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect("bootstrap");
    NamespaceFixture::new(&store, &namespace_id, &context)
        .write_file_bytes("/keep.txt", b"keep me", Some(&commit_id("keep")))
        .await
        .expect("write");

    let mut aged = context.clone();
    aged.now_ms = u64::MAX / 2;
    let report = namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("gc a namespace with no root");
    assert_eq!(report.deleted.wal_objects, 0, "{report:?}");
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/keep.txt")
            .await
            .expect("still readable after gc")
            .bytes,
        b"keep me"
    );

    namespace_engine(&store, &namespace_id, &context)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &namespace_id),
            loonfs_core::DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete");
    let report = namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("gc the tombstone");
    assert!(report.deleted.wal_objects >= 1, "{report:?}");
    // The collection retired the eligible namespace, so the next collection
    // lists the namespace's prefix once, deletes the tombstone and its
    // segments, and keeps the boundary, the two fences and the two keys that
    // it doesn't recognize.
    let stray = format!("namespaces/{}/stray", namespace_id.as_str());
    let unnumbered = format!("{}latest.json.zst", metadata_manifest_prefix(&namespace_id));
    for key in [&stray, &unnumbered] {
        store
            .put_if_absent(key, Bytes::from_static(b"foreign key"))
            .await
            .expect("unrecognized key");
    }
    store.reset();
    let report = namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("collect the retired prefix");
    assert_eq!(report.deleted.manifests, 1, "{report:?}");
    assert!(report.deleted.metadata_segments >= 1, "{report:?}");
    assert_eq!(report.retained.unrecognized_key, 2, "{report:?}");
    assert_eq!(report.retained.fences, 2, "{report:?}");
    let listings = store
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::List { prefix } => Some(prefix),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(listings, [format!("namespaces/{}/", namespace_id.as_str())]);
    assert_matches!(
        namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await,
        Err(CoreError::NamespaceDeleted { .. })
    );
    let mut kept = vec![
        boundary(&namespace_id),
        wal_object(&namespace_id, &WalNo(1)),
        wal_object(&namespace_id, &WalNo(3)),
        stray,
        unnumbered,
    ];
    kept.sort();
    assert_eq!(namespace_keys(&store, &namespace_id).await, kept);
}

/// Returns the kind and key of each request in `operations` whose key is one
/// of `keys`, and `snapshot` for each put under `snapshots`.
fn request_order(
    operations: Vec<RecordedOperation>,
    keys: &[String],
    snapshots: &str,
) -> Vec<(&'static str, String)> {
    operations
        .into_iter()
        .filter_map(|operation| {
            let kind = match &operation {
                RecordedOperation::Put { key, .. } if key.starts_with(snapshots) => {
                    return Some(("put", "snapshot".to_owned()));
                }
                RecordedOperation::Put { .. } => "put",
                RecordedOperation::List { .. } => "list",
                RecordedOperation::Get { .. } | RecordedOperation::GetWithMetadata { .. } => "get",
                _ => return None,
            };
            keys.contains(&operation.key().to_owned())
                .then(|| (kind, operation.key().to_owned()))
        })
        .collect()
}

/// Checks that a create and a fork each look for the new namespace before
/// their first write, and then publish manifest 1 with its put and one read
/// of the manifest boundary, write the member entry, and publish manifest 2.
/// The fork writes the temporary snapshot before manifest 1 and its fork
/// snapshot after the member entry. A create or fork of a taken ID writes
/// nothing.
#[tokio::test]
async fn creation_and_fork_look_up_the_id_before_their_first_write() {
    let directory = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let context = default_writer();
    let source = namespace_id("source");
    let created = NamespaceFixture::new(&store, &source, &context)
        .create()
        .await
        .expect("bootstrap");
    let first_manifest = |namespace_id: &NamespaceId| {
        vec![
            ("get", boundary(namespace_id)),
            ("list", metadata_manifest_prefix(namespace_id)),
            ("get", boundary(namespace_id)),
        ]
    };
    let source_entry = pool_member(&created.pool_id, &source);
    let source_manifest = metadata_manifest_object(&source, &ManifestNo(1));
    let source_manifest_2 = metadata_manifest_object(&source, &ManifestNo(2));
    assert_eq!(
        request_order(
            store.take(),
            &[
                boundary(&source),
                metadata_manifest_prefix(&source),
                source_entry.clone(),
                source_manifest.clone(),
                source_manifest_2.clone(),
            ],
            &snapshot_prefix(&source),
        ),
        [
            first_manifest(&source),
            vec![
                ("put", source_manifest),
                ("get", boundary(&source)),
                ("put", source_entry),
                ("put", source_manifest_2),
                ("get", boundary(&source)),
            ],
        ]
        .concat()
    );
    store.reset();
    let target = namespace_id("target");
    fork_namespace(&store, &source, &target, &context)
        .await
        .expect("fork");
    let target_manifest = metadata_manifest_object(&target, &ManifestNo(1));
    let target_manifest_2 = metadata_manifest_object(&target, &ManifestNo(2));
    let target_entry = pool_member(&created.pool_id, &target);
    assert_eq!(
        request_order(
            store.take(),
            &[
                boundary(&target),
                metadata_manifest_prefix(&target),
                target_entry.clone(),
                target_manifest.clone(),
                target_manifest_2.clone(),
            ],
            &snapshot_prefix(&source),
        ),
        [
            first_manifest(&target),
            vec![
                ("put", "snapshot".to_owned()),
                ("put", target_manifest),
                ("get", boundary(&target)),
                ("put", target_entry),
                ("put", "snapshot".to_owned()),
                ("put", target_manifest_2),
                ("get", boundary(&target)),
            ],
        ]
        .concat()
    );

    store.reset();
    let error = fork_namespace(&store, &source, &target, &context)
        .await
        .expect_err("target exists");
    assert_eq!(error.code(), ErrorCode::NamespaceExists);
    // The fork finds the target before its first write, so it writes and
    // deletes nothing.
    assert_eq!(store.counts().create_if_absent_puts, 0);
    assert_eq!(store.counts().compare_and_swaps, 0);
    assert_eq!(store.counts().deletes, 0);

    for allow_existing in [false, true] {
        store.reset();
        let result = if allow_existing {
            NamespaceFixture::new(&store, &source, &context)
                .create_with_options(&loonfs_core::CreateNamespaceOptions {
                    allow_existing: true,
                    ..Default::default()
                })
                .await
        } else {
            NamespaceFixture::new(&store, &source, &context)
                .create()
                .await
        };
        if allow_existing {
            assert_eq!(result.expect("adopt source").namespace_id, source);
        } else {
            assert_eq!(
                result.expect_err("source exists").code(),
                ErrorCode::NamespaceExists
            );
        }
        // The create finds the namespace before its first write, so it
        // writes and deletes nothing and makes no request under `pools/`.
        let counts = store.counts();
        assert_eq!(
            (
                counts.create_if_absent_puts,
                counts.compare_and_swaps,
                counts.deletes
            ),
            (0, 0, 0)
        );
        assert!(store
            .take()
            .iter()
            .all(|operation| !operation.key().starts_with("pools/")));
    }
}

/// Checks that a create whose put of manifest 1 is written after another create's
/// namespace published a newer manifest and a collection deleted manifest 1
/// reports `namespace_exists`: the put succeeds, and the read of the manifest
/// boundary after it counts the put as lost. The namespace's newest manifest
/// stays the same, and a create that starts afterward writes nothing.
#[tokio::test]
async fn a_create_after_the_collection_of_manifest_one_reports_the_id_as_taken() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let context = default_writer();
    let namespace_id = namespace_id("demo");
    let manifest_one = metadata_manifest_object(&namespace_id, &ManifestNo(1));
    let blocked = BlockingStore::new(
        Arc::clone(&store),
        KeyPredicate::exact(&manifest_one),
        OperationSelector::PutCreateIfAbsent,
    );
    blocked.block_next();
    let late_fixture = NamespaceFixture::new(&blocked, &namespace_id, &context);
    let late = late_fixture.create();
    let other = async {
        blocked.wait_until_blocked().await;
        let fixture = NamespaceFixture::new(&store, &namespace_id, &context);
        fixture.create().await.expect("create");
        fixture
            .write_file_bytes("/keep.txt", b"keep me", Some(&commit_id("keep")))
            .await
            .expect("write");
        // A fold publishes a newer manifest, and a collection after the grace
        // window deletes manifest 1.
        fixture.folded_manifest().await.expect("fold the WAL tail");
        let mut aged = context.clone();
        aged.now_ms = u64::MAX / 2;
        for _ in 0..2 {
            namespace_store(&store, &namespace_id)
                .gc(&aged.clock())
                .await
                .expect("collect manifest 1");
        }
        assert!(store
            .head(&manifest_one)
            .await
            .expect("probe manifest 1")
            .is_none());
        blocked.release();
    };
    let namespace = namespace_store(&store, &namespace_id);
    let (late, ()) = tokio::join!(late, other);
    let current = namespace
        .load_current_manifest()
        .await
        .expect("current manifest")
        .manifest()
        .manifest_no;
    assert_eq!(
        late.expect_err("the ID has a namespace").code(),
        ErrorCode::NamespaceExists
    );
    // The late put created manifest 1 at the emptied number, below the
    // boundary.
    assert!(store
        .head(&manifest_one)
        .await
        .expect("probe manifest 1")
        .is_some());
    assert!(current > ManifestNo(1), "the fold published {current:?}");
    assert_eq!(
        namespace
            .load_current_manifest()
            .await
            .expect("current manifest")
            .manifest()
            .manifest_no,
        current
    );
    assert_eq!(
        read_file_bytes(&store, &namespace_id, "/keep.txt")
            .await
            .expect("still readable")
            .bytes,
        b"keep me"
    );

    store.reset();
    let error = NamespaceFixture::new(&store, &namespace_id, &context)
        .create()
        .await
        .expect_err("the ID has a namespace");
    assert_eq!(error.code(), ErrorCode::NamespaceExists);
    // The create finds the namespace before its first write.
    let counts = store.counts();
    assert_eq!(
        (
            counts.create_if_absent_puts,
            counts.compare_and_swaps,
            counts.deletes
        ),
        (0, 0, 0)
    );
}

#[tokio::test]
async fn a_creator_losing_manifest_one_leaves_no_extra_objects() {
    let directory = tempdir().expect("tempdir");
    let store = loonfs_test_support::stores::BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::exact(metadata_manifest_object(
            &namespace_id("demo"),
            &ManifestNo(1),
        )),
        OperationSelector::PutCreateIfAbsent,
    );
    let namespace_id = namespace_id("demo");
    let context = default_writer();
    store.block_next();
    let delayed_fixture = NamespaceFixture::new(&store, &namespace_id, &context);
    let delayed = delayed_fixture.create();
    let winner = async {
        store.wait_until_blocked().await;
        let result = NamespaceFixture::new(&store, &namespace_id, &context)
            .create()
            .await;
        store.release();
        result.expect("concurrent creator wins")
    };
    let (delayed, winner) = tokio::join!(delayed, winner);
    assert_eq!(
        delayed.expect_err("lost conditional write").code(),
        ErrorCode::NamespaceExists
    );
    assert_eq!(winner.namespace_id, namespace_id);
    assert_eq!(
        namespace_keys(&store, &namespace_id).await,
        vec![
            metadata_manifest_object(&namespace_id, &ManifestNo(1)),
            metadata_manifest_object(&namespace_id, &ManifestNo(2)),
        ]
    );
    assert_eq!(
        store.list_prefix("pools/").await.expect("member entries"),
        [pool_member(&winner.pool_id, &namespace_id)],
        "the losing create writes no member entry"
    );
}

/// Checks that a fork's retirement deletes no content, and that the pool's
/// collection collects the content that only a retired fork wrote, while the
/// content of live members stays.
#[tokio::test]
async fn retired_leaf_content_is_reclaimed_while_live_workspaces_keep_their_content() {
    let directory = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let setup = default_writer();
    let source = namespace_id("template");
    let sibling = namespace_id("sibling");
    let pool_id = NamespaceFixture::new(&store, &source, &setup)
        .create()
        .await
        .expect("bootstrap source namespace")
        .pool_id;
    let write = async |namespace_id: &NamespaceId, path, bytes, number| {
        NamespaceFixture::new(&store, namespace_id, &setup)
            .write_file_bytes_with_content_id(path, bytes, numbered_content_id(number))
            .await
            .expect("write a file");
    };
    write(&source, "/docs/shared.txt", b"base", 1).await;
    fork_namespace(&store, &source, &sibling, &setup)
        .await
        .expect("fork sibling");
    write(&sibling, "/docs/sibling.txt", b"sibling", 2).await;
    let source_file = read_file_bytes(&store, &source, "/docs/shared.txt")
        .await
        .expect("source");
    let source_ref = source_file.entry.content_ref().expect("source content");
    let source_key = content_blob(&pool_id, &source_ref.content_id);
    let sibling_file = read_file_bytes(&store, &sibling, "/docs/sibling.txt")
        .await
        .expect("sibling");
    let sibling_ref = sibling_file.entry.content_ref().expect("sibling content");
    let sibling_key = content_blob(&pool_id, &sibling_ref.content_id);
    let mut aged = setup.clone();
    aged.now_ms = u64::MAX / 4;
    for number in 0..4 {
        let leaf = namespace_id(&format!("leaf-{number}"));
        fork_namespace(&store, &source, &leaf, &setup)
            .await
            .expect("fork leaf");
        write(&leaf, "/docs/own.txt", b"leaf", 3 + number).await;
        submit_operation(
            &store,
            &leaf,
            CommitId::generate(),
            FilesystemOperation::CopyPath {
                source_path: AbsolutePath::parse("/docs/shared.txt").expect("source path"),
                destination_path: AbsolutePath::parse("/docs/copied.txt")
                    .expect("destination path"),
                precondition: Default::default(),
            },
            &setup,
        )
        .await
        .expect("publish inherited content in target");
        let leaf_file = read_file_bytes(&store, &leaf, "/docs/own.txt")
            .await
            .expect("leaf");
        let leaf_ref = leaf_file.entry.content_ref().expect("leaf content");
        // The leaf's content is stored under the prefix of its source's pool.
        let leaf_key = content_blob(&pool_id, &leaf_ref.content_id);
        assert!(namespace_keys(&store, &leaf)
            .await
            .iter()
            .all(|key| !key.contains("/content/")));
        namespace_engine(&store, &leaf, &setup)
            .delete_namespace(
                &loonfs_core::test_support::administrator_of(&store, &leaf),
                Default::default(),
            )
            .await
            .expect("delete leaf");
        store.reset();
        let report = namespace_store(&store, &leaf)
            .gc(&aged.clock())
            .await
            .expect("retire leaf");
        assert_eq!(report.deleted_snapshots_by_owner.fork, 2);
        assert_eq!(
            store
                .snapshot()
                .iter()
                .filter(|operation| operation.key().starts_with("pools/"))
                .map(|operation| operation.key().to_owned())
                .collect::<Vec<_>>(),
            [pool_member(&pool_id, &leaf)],
            "a fork's collection deletes its member entry and makes no other request under its pool's prefix"
        );
        assert!(store.head(&leaf_key).await.expect("leaf content").is_some());
        let report = pool_store(&store, &pool_id)
            .gc(None, &aged.clock())
            .await
            .expect("collect the pool's content");
        assert_eq!(report.deleted.content_objects, 1);
        assert!(store.head(&leaf_key).await.expect("leaf content").is_none());
        for key in [&source_key, &sibling_key] {
            assert!(store.head(key).await.expect("retained content").is_some());
        }
        assert_eq!(
            read_file_bytes(&store, &source, "/docs/shared.txt")
                .await
                .expect("source read")
                .bytes,
            b"base"
        );
        assert_eq!(
            read_file_bytes(&store, &sibling, "/docs/shared.txt")
                .await
                .expect("inherited read")
                .bytes,
            b"base"
        );
        assert_eq!(
            read_file_bytes(&store, &sibling, "/docs/sibling.txt")
                .await
                .expect("sibling read")
                .bytes,
            b"sibling"
        );
    }
    namespace_engine(&store, &source, &aged)
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &source),
            Default::default(),
        )
        .await
        .expect("delete source");
    let source_deadline = namespace_store(&store, &source)
        .load_read_state()
        .await
        .expect("source tombstone")
        .status
        .deleted_at_ms()
        .expect("deletion stamp")
        + loonfs_core::limits::GC_GRACE_WINDOW_MS;
    for _ in 0..3 {
        aged.now_ms += loonfs_core::limits::GC_GRACE_WINDOW_MS;
        let report = namespace_store(&store, &source)
            .gc(&aged.clock())
            .await
            .expect("collect deleted source");
        assert_eq!(report.retires_at_ms, Some(source_deadline));
        assert!(store
            .head(&source_key)
            .await
            .expect("source content")
            .is_some());
    }
    assert_eq!(
        read_file_bytes(&store, &sibling, "/docs/shared.txt")
            .await
            .expect("read deleted ancestor")
            .bytes,
        b"base"
    );
}

/// Creates `source` with a folded `/kept.txt`, and a WAL tail that puts
/// `/file.txt`, whose first revision is the content object of
/// `numbered_content_id(1)`, and replaces that revision.
async fn source_with_a_replaced_revision<S: ObjectStore>(store: &S, source: &NamespaceId) {
    let fixture = NamespaceFixture::new(store, source, &default_writer());
    fixture.create().await.expect("create the source");
    fixture
        .write_file_bytes("/kept.txt", b"kept", None)
        .await
        .expect("a folded file");
    fixture.folded_manifest().await.expect("fold the source");
    fixture
        .write_file_bytes_with_content_id("/file.txt", b"first", numbered_content_id(1))
        .await
        .expect("the first revision");
    fixture
        .write_file_bytes("/file.txt", b"second", None)
        .await
        .expect("the revision that replaces it in the tail");
}

/// Checks that the content of a revision that a commit in the source's tail
/// replaced before a fork of the source's head survives a pool collection
/// while the fork exists, after the current views of both namespaces dropped
/// it and the source's collection deleted the fork's expired temporary
/// snapshot, so only the fork's two fork snapshots keep it, and that
/// retiring the fork deletes both, after which the pool's collection deletes
/// the content.
#[tokio::test]
async fn a_forks_snapshots_keep_a_replaced_revisions_content_until_the_fork_retires() {
    let directory = tempdir().expect("tempdir");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let [source, fork] = ["source", "fork"].map(namespace_id);
    source_with_a_replaced_revision(&store, &source).await;
    let forked = fork_namespace(&store, &source, &fork, &default_writer())
        .await
        .expect("fork");
    let pool_id = forked.pool_id.clone();
    let basis = namespace_store(&store, &fork)
        .load_current_manifest()
        .await
        .expect("the fork's manifest")
        .payload()
        .fork_basis
        .clone()
        .expect("a fork basis");
    // Neither namespace's current view keeps the first revision: each one's
    // floor passes the replacement, and a compaction of its two runs removes
    // the revision.
    let source_fixture = namespace_fixture(&store, &source, &default_writer());
    source_fixture
        .folded_manifest()
        .await
        .expect("the source folds its tail");
    source_fixture
        .advance_retention_floor(RetentionTarget::Head {})
        .await
        .expect("advance the source's floor");
    for namespace_id in [&source, &fork] {
        loonfs_core::test_support::NamespaceFixture::new(
            &store,
            namespace_id,
            &loonfs_core::test_support::writer_at("test-writer", 0),
        )
        .compact_every_group()
        .await;
    }
    let mut aged = default_writer();
    aged.now_ms = u64::MAX / 4;
    let collected = namespace_store(&store, &source)
        .gc(&aged.clock())
        .await
        .expect("collect the source");
    assert_eq!(
        collected.deleted_snapshots_by_owner.user, 1,
        "the source's collection deletes the fork's expired temporary snapshot"
    );
    let first = content_blob(&pool_id, &numbered_content_id(1));
    pool_store(&store, &pool_id)
        .gc(None, &aged.clock())
        .await
        .expect("collect the pool");
    assert!(store.head(&first).await.expect("head").is_some());

    namespace_engine(&store, &fork, &default_writer())
        .delete_namespace(
            &loonfs_core::test_support::administrator_of(&store, &fork),
            Default::default(),
        )
        .await
        .expect("delete the fork");
    let retired = namespace_store(&store, &fork)
        .gc(&aged.clock())
        .await
        .expect("retire the fork");
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
    for key in [
        snapshot_record(&source, &basis.source_snapshot_id),
        snapshot_record(&fork, &basis.fork_point_snapshot_id),
    ] {
        assert!(store.head(&key).await.expect("head").is_none(), "{key}");
    }
    // The source's collection deletes its manifest at the fork point, which
    // no snapshot keeps any more.
    namespace_store(&store, &source)
        .gc(&aged.clock())
        .await
        .expect("collect the source");
    pool_store(&store, &pool_id)
        .gc(None, &aged.clock())
        .await
        .expect("collect the pool");
    assert!(store.head(&first).await.expect("head").is_none());
}
