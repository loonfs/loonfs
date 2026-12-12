//! User-visible snapshots.

use crate::common::*;
use loonfs::{
    CommitSeq, CreateSnapshotOptions, DownloadOptions, ErrorCode, ForkNamespaceOptions,
    ListChangesOptions, ListSnapshotsResponse, LoonFs, NamespaceId, ReadOnly, RevisionNo,
    SharedObjectStore, SnapshotRecordOwner,
};
use loonfs_objectstore::keys::snapshot_prefix;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{FailStore, InjectedError, KeyPredicate, OperationSelector};
use std::sync::Arc;
use tempfile::tempdir;

async fn list_snapshots(
    reader: &LoonFs<ReadOnly>,
    namespace_id: &NamespaceId,
) -> loonfs::Result<ListSnapshotsResponse> {
    let namespace = reader.namespace(namespace_id);
    let mut pager = namespace.list_snapshots();
    let mut response = pager.next().await.expect("first page")?;
    while let Some(page) = pager.next().await {
        let page = page?;
        response.snapshots.extend(page.snapshots);
        response.next_cursor = page.next_cursor;
    }
    Ok(response)
}

/// Checks that a created snapshot is listed with its name, expiry, and
/// captured sequence.
#[test]
fn a_created_snapshot_is_listed_with_its_expiry() {
    let temp_dir = tempdir().expect("tempdir");
    let now_ms = 1_750_000_000_000;
    let fs = open_runtime_with(store(temp_dir.path()), "snapshot-create-test", |builder| {
        builder.wall_clock(Arc::new(loonfs_test_support::clock::ManualClock::new(
            now_ms,
        )))
    });
    let namespace_id = namespace_id("demo");

    fs.create_namespace_blocking(&namespace_id)
        .expect("create namespace");
    let namespace = block_on(fs.writer.open_namespace(&namespace_id)).expect("open namespace");
    fs.put_file_blocking(&namespace_id, "/docs/hello.txt", b"hello")
        .expect("put file");

    let snapshot = block_on(
        namespace.create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("report-run".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        }),
    )
    .expect("create snapshot");
    assert_eq!(snapshot.name.as_deref(), Some("report-run"));
    let expires_at_ms = snapshot
        .expires_at_ms
        .expect("a snapshot with a TTL expires");
    assert_eq!(snapshot.created_at_ms, now_ms);
    assert_eq!(expires_at_ms, now_ms + 60_000);

    let listed = block_on(list_snapshots(&fs.reader, &namespace_id)).expect("list snapshots");
    let listed_snapshot = listed
        .snapshots
        .iter()
        .find(|listed| listed.snapshot_id == snapshot.snapshot_id.clone())
        .expect("the snapshot is in the snapshot listing");
    assert_eq!(listed_snapshot.name.as_deref(), Some("report-run"));
    assert_eq!(listed_snapshot.expires_at_ms, Some(expires_at_ms));
    assert_eq!(listed_snapshot.captured_seq, snapshot.captured_seq);
}

#[tokio::test]
async fn snapshot_create_recovers_a_record_write_with_an_ambiguous_outcome() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("snapshot-ambiguous-write");
    let store = Arc::new(
        FailStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::prefix(snapshot_prefix(&namespace_id)),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost snapshot write acknowledgement".to_owned()),
        )
        .apply_then_fail(),
    );
    let object_store: SharedObjectStore = store.clone();
    let fs = open_runtime_async(object_store, "snapshot-ambiguous-write").await;
    fs.create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = fs
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    store.fail_next(1);

    let snapshot = namespace
        .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
            name: Some("report-run".to_owned()),
            ..loonfs::CreateSnapshotOptions::default()
        })
        .await
        .expect("reconcile the durable snapshot record");

    assert_eq!(store.attempts(), 1);
    let listed = list_snapshots(&fs.reader, &namespace_id)
        .await
        .expect("list snapshots");
    assert_eq!(listed.snapshots.len(), 1);
    assert_eq!(
        listed.snapshots[0].snapshot_id,
        snapshot.snapshot_id.clone()
    );
}

#[tokio::test]
async fn snapshot_extension_recovers_a_record_write_with_an_ambiguous_outcome() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("snapshot-ambiguous-extension");
    let snapshot_key_prefix = snapshot_prefix(&namespace_id);
    let store = Arc::new(
        FailStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::prefix(snapshot_key_prefix),
            OperationSelector::CompareAndSwap,
            InjectedError::Transport("lost snapshot extension acknowledgement".to_owned()),
        )
        .apply_then_fail(),
    );
    let object_store: SharedObjectStore = store.clone();
    let fs = open_runtime_async(object_store, "snapshot-ambiguous-extension").await;
    fs.create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = fs
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let snapshot = namespace
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("report-run".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("create snapshot");
    store.fail_next(1);

    let extended = namespace
        .extend_snapshot(
            &snapshot.snapshot_id,
            std::num::NonZeroU64::new(3_600_000).expect("a nonzero ttl"),
        )
        .await
        .expect("reconcile the durable snapshot extension");

    assert!(extended.expires_at_ms > snapshot.expires_at_ms);
    assert_eq!(store.attempts(), 1);
}

/// Checks that a delete whose write acknowledgement is lost succeeds without a
/// second write, and that the deleted snapshot can't be read, retrieved, or
/// listed.
#[tokio::test]
async fn a_snapshot_delete_succeeds_after_an_uncertain_write() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("snapshot-ambiguous-delete");
    let store = Arc::new(
        FailStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::prefix(snapshot_prefix(&namespace_id)),
            OperationSelector::CompareAndSwap,
            InjectedError::Transport("lost snapshot delete acknowledgement".to_owned()),
        )
        .apply_then_fail(),
    );
    let object_store: SharedObjectStore = store.clone();
    let fs = open_runtime_async(object_store, "snapshot-ambiguous-delete").await;
    fs.create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = fs
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let snapshot = namespace
        .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
            name: Some("report-run".to_owned()),
            ..loonfs::CreateSnapshotOptions::default()
        })
        .await
        .expect("create snapshot");
    store.fail_next(1);

    let deleted = namespace
        .delete_snapshot(&snapshot.snapshot_id)
        .await
        .expect("a delete succeeds after an uncertain write");
    assert_eq!(deleted.snapshot_id, snapshot.snapshot_id);
    assert_eq!(store.attempts(), 1);

    let reader = fs.reader.namespace(&namespace_id);
    assert_core_error_kind(
        reader.read_view_at_snapshot(&snapshot.snapshot_id).await,
        ErrorCode::SnapshotNotFound,
    );
    assert_core_error_kind(
        reader.get_snapshot(&snapshot.snapshot_id).await,
        ErrorCode::SnapshotNotFound,
    );
    let listed = list_snapshots(&fs.reader, &namespace_id)
        .await
        .expect("list snapshots");
    assert!(listed.snapshots.is_empty());
}

/// Checks that after a namespace is deleted, the snapshot inventory still
/// lists its snapshot and fork snapshot, the snapshot can still be deleted, a
/// fork snapshot's ID returns `snapshot_not_found`, and a new snapshot and
/// the open of a writer session return `namespace_deleted`.
#[tokio::test]
async fn a_deleted_namespace_keeps_its_snapshot_inventory_and_snapshot_delete() {
    let temp_dir = tempdir().expect("tempdir");
    let store = store(temp_dir.path());
    let fs = open_runtime_async(store.clone(), "snapshot-tombstone-setup").await;
    let source = namespace_id("source");
    let target = namespace_id("target");

    fs.create_namespace(&source)
        .await
        .expect("create source namespace");
    fs.put_file(&source, "/docs/hello.txt", b"hello")
        .await
        .expect("put source file");
    fs.writer
        .fork_namespace(&source, &target)
        .await
        .expect("fork source namespace");
    let snapshot = fs
        .create_snapshot(&source)
        .await
        .expect("create a snapshot without an expiry");

    let before_delete = collect_snapshot_records(&fs.maintenance, &source)
        .await
        .expect("list snapshots before deletion");
    let fork_snapshot_id = before_delete
        .snapshots
        .iter()
        .find(|record| {
            matches!(
                &record.owner,
                SnapshotRecordOwner::Fork {
                    target_namespace_id
                } if target_namespace_id == &target
            )
        })
        .expect("fork-owned snapshot")
        .snapshot_id
        .clone();

    let deleter = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(
            "snapshot-tombstone-deleter",
        ))
        .build()
        .await
        .expect("build deleting writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace = deleter
        .open_namespace(&source)
        .await
        .expect("open namespace");
    namespace.delete().await.expect("delete source namespace");

    let observer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(
            "snapshot-tombstone-observer",
        ))
        .build()
        .await
        .expect("build post-delete runtime")
        .with_actor(loonfs_test_support::test_actor());
    let maintenance = observer.clone();
    let listed = collect_snapshot_records(&maintenance.maintenance(), &source)
        .await
        .expect("list snapshots on deleted namespace");
    // The user snapshot, the fork snapshot, and the fork's temporary snapshot.
    assert_eq!(listed.snapshots.len(), 3);
    assert!(listed
        .snapshots
        .iter()
        .any(|record| record.snapshot_id == snapshot.snapshot_id));
    assert!(listed
        .snapshots
        .iter()
        .any(|record| record.snapshot_id == fork_snapshot_id));

    let namespace = observer.namespace(&source);
    let deleted = namespace
        .delete_snapshot(&snapshot.snapshot_id)
        .await
        .expect("delete a snapshot on a deleted namespace");
    assert_eq!(deleted.snapshot_id, snapshot.snapshot_id);
    assert_core_error_kind(
        namespace.delete_snapshot(&fork_snapshot_id).await,
        ErrorCode::SnapshotNotFound,
    );
    assert_core_error_kind(
        maintenance.maintenance().diagnostics(&source).await,
        ErrorCode::NamespaceDeleted,
    );
    assert_core_error_kind(
        namespace
            .create_snapshot_if_folded_with_options(&loonfs::CreateSnapshotOptions {
                name: Some("after-delete".to_owned()),
                ..loonfs::CreateSnapshotOptions::default()
            })
            .await,
        ErrorCode::NamespaceDeleted,
    );
    assert_core_error_kind(
        observer.open_namespace(&source).await,
        ErrorCode::NamespaceDeleted,
    );
}

/// Checks that the snapshot retrieval and the snapshot listing of a deleted
/// namespace return `namespace_deleted`, in the runtime that deleted the
/// namespace and in a runtime that loads the tombstone, and that both return
/// `namespace_not_found` for a namespace that was never created.
#[tokio::test]
async fn snapshot_lookups_refuse_a_deleted_namespace_and_a_missing_one() {
    let temp_dir = tempdir().expect("tempdir");
    let store = store(temp_dir.path());
    let deleter = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(
            "snapshot-lookup-deleter",
        ))
        .build()
        .await
        .expect("build deleting writer")
        .with_actor(loonfs_test_support::test_actor());
    let source = namespace_id("source");
    deleter
        .create_namespace(&source)
        .await
        .expect("create namespace");
    let namespace = deleter
        .open_namespace(&source)
        .await
        .expect("open namespace");
    let snapshot = namespace
        .create_snapshot()
        .await
        .expect("create a snapshot");
    namespace.delete().await.expect("delete namespace");

    let observer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(
            "snapshot-lookup-observer",
        ))
        .build()
        .await
        .expect("build post-delete runtime")
        .with_actor(loonfs_test_support::test_actor());
    for runtime in [deleter.read_only(), observer.read_only()] {
        assert_core_error_kind(
            runtime
                .namespace(&source)
                .get_snapshot(&snapshot.snapshot_id)
                .await,
            ErrorCode::NamespaceDeleted,
        );
        assert_core_error_kind(
            list_snapshots(&runtime, &source).await,
            ErrorCode::NamespaceDeleted,
        );
        let missing = namespace_id("never-created");
        assert_core_error_kind(
            runtime
                .namespace(&missing)
                .get_snapshot(&snapshot.snapshot_id)
                .await,
            ErrorCode::NamespaceNotFound,
        );
        assert_core_error_kind(
            list_snapshots(&runtime, &missing).await,
            ErrorCode::NamespaceNotFound,
        );
    }
}

/// Checks that an expired snapshot can't be read, forked, or retrieved, that
/// the snapshot listing leaves it out, and that it stays in the snapshot
/// inventory with its past expiry.
#[tokio::test]
async fn an_expired_snapshot_is_not_found_and_not_listed_but_stays_in_the_inventory() {
    let temp_dir = tempdir().expect("tempdir");
    let clock = Arc::new(loonfs_test_support::clock::ManualClock::new(
        1_750_000_000_000,
    ));
    let writer = LoonFs::builder_with_store(store(temp_dir.path()), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("snapshot-expiry"))
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let source = namespace_id("expiring");
    writer
        .create_namespace(&source)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&source)
        .await
        .expect("open namespace");
    namespace
        .put_file("/file", b"captured")
        .await
        .expect("put file");
    let snapshot = namespace
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("short".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(1_000),
        })
        .await
        .expect("create snapshot");
    let expires_at_ms = snapshot.expires_at_ms.expect("an expiry");
    clock.set_ms(expires_at_ms);

    let reader = writer.read_only().namespace(&source);
    assert_core_error_kind(
        reader.read_view_at_snapshot(&snapshot.snapshot_id).await,
        ErrorCode::SnapshotNotFound,
    );
    assert_core_error_kind(
        reader
            .read_through_view_at_snapshot(&snapshot.snapshot_id, |view| async move {
                view.stat("/file").await
            })
            .await,
        ErrorCode::SnapshotNotFound,
    );
    assert_core_error_kind(
        writer
            .fork_namespace_with_options(
                &source,
                &namespace_id("expired-fork"),
                &ForkNamespaceOptions {
                    snapshot_id: Some(snapshot.snapshot_id.clone()),
                },
            )
            .await,
        ErrorCode::SnapshotNotFound,
    );
    assert_core_error_kind(
        namespace
            .extend_snapshot(
                &snapshot.snapshot_id,
                std::num::NonZeroU64::new(60_000).expect("a nonzero ttl"),
            )
            .await,
        ErrorCode::SnapshotNotFound,
    );

    let listed = list_snapshots(&writer.read_only(), &source)
        .await
        .expect("list snapshots");
    assert!(listed.snapshots.is_empty());
    assert_core_error_kind(
        reader.get_snapshot(&snapshot.snapshot_id).await,
        ErrorCode::SnapshotNotFound,
    );
    let maintenance = writer.clone();
    let snapshots = collect_snapshot_records(&maintenance.maintenance(), &source)
        .await
        .expect("list snapshots");
    assert_eq!(snapshots.snapshots.len(), 1);
    assert_eq!(snapshots.snapshots[0].expires_at_ms, Some(expires_at_ms));
    writer.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn shared_read_options_select_the_snapshot_for_paths_and_inodes() {
    let directory = tempdir().expect("directory");
    let writer = LoonFs::builder_with_store(
        Arc::new(LocalFsStore::new(directory.path()).expect("store")),
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("snapshot-options"))
    .build()
    .await
    .expect("writer")
    .with_actor(loonfs_test_support::test_actor());
    let namespace = namespace_id("options");
    writer
        .create_namespace(&namespace)
        .await
        .expect("namespace");
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    let replace = loonfs::PutFileOptions {
        behavior: loonfs::DestinationBehavior::Replace,
        ..Default::default()
    };
    // Two revisions before the snapshot, so the snapshot lists the second
    // revision's summary row.
    for bytes in [&b"first"[..], b"before"] {
        namespace_writer
            .put_file_with_options("/file", bytes, &replace)
            .await
            .expect("file");
    }
    let reader = writer.read_only();
    let namespace_reader = reader.namespace(&namespace);
    let root = namespace_reader.stat("/").await.expect("root");
    let before = namespace_reader.stat("/file").await.expect("file");
    let snapshot = namespace_writer
        .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
            name: Some("options".to_owned()),
            ..loonfs::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    // A later revision and a deletion don't change what the snapshot lists.
    namespace_writer
        .put_file_with_options("/file", b"after the snapshot", &replace)
        .await
        .expect("replace");
    namespace_writer.delete_path("/file").await.expect("delete");
    let view = namespace_reader
        .read_view_at_snapshot(&snapshot.snapshot_id)
        .await
        .expect("a view of the snapshot");
    assert_eq!(view.stat("/file").await.expect("snapshot path"), before);
    assert_eq!(
        view.stat_by_inode(before.inode_id)
            .await
            .expect("snapshot inode"),
        before
    );
    let paths = view.list("/").page().await.expect("snapshot paths");
    let inodes = view
        .list_by_inode(root.inode_id)
        .page()
        .await
        .expect("snapshot children");
    assert_eq!(paths.entries.len(), 1);
    assert_eq!(paths.entries[0].kind, before.kind);
    assert_eq!(paths.entries[0].revision_no(), Some(loonfs::RevisionNo(2)));
    assert_eq!(paths.entries, inodes.entries);
    assert_eq!(paths.head_seq, snapshot.captured_seq);
}

/// Checks that file reads, the change feed with options, and downloads
/// through a view of a snapshot read the state that the snapshot captured,
/// and that a revision download by inode finds its revision in the
/// snapshot.
#[tokio::test]
async fn reads_through_a_snapshot_view_read_the_captured_state() {
    let directory = tempdir().expect("directory");
    let writer = LoonFs::builder_with_store(
        Arc::new(LocalFsStore::new(directory.path()).expect("store")),
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("snapshot-file-options"))
    .build()
    .await
    .expect("writer")
    .with_actor(loonfs_test_support::test_actor());
    let namespace = namespace_id("file-options");
    writer
        .create_namespace(&namespace)
        .await
        .expect("namespace");
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    namespace_writer
        .put_file("/file", b"before")
        .await
        .expect("file");
    let snapshot = namespace_writer
        .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
            name: Some("file-options".to_owned()),
            ..loonfs::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    namespace_writer
        .append_file("/file", b" and after")
        .await
        .expect("append");
    let reader = writer.read_only().namespace(&namespace);
    let live = reader.read_file("/file").await.expect("live read");
    assert_eq!(live.bytes, b"before and after");

    let view = reader
        .read_view_at_snapshot(&snapshot.snapshot_id)
        .await
        .expect("a view of the snapshot");
    let captured = view.read_file("/file").await.expect("snapshot read");
    assert_eq!(captured.bytes, b"before");
    let inode_id = live.entry.inode_id;
    let by_inode = view
        .read_file_by_inode(inode_id)
        .await
        .expect("snapshot read by inode");
    assert_eq!(by_inode.bytes, b"before");
    let feed = view
        .list_changes_with_options(CommitSeq(0), &ListChangesOptions::default())
        .page()
        .await
        .expect("snapshot feed");
    assert_eq!(feed.head_seq, snapshot.captured_seq);
    assert_eq!(
        feed.changes.last().map(|change| change.committed_seq),
        Some(snapshot.captured_seq)
    );

    let download = DownloadOptions::default();
    let grant = view
        .create_download_with_options("/file", &download)
        .await
        .expect("snapshot grant");
    assert_eq!(grant.revision_no, RevisionNo(1));
    let grant = view
        .create_download_by_inode_with_options(inode_id, &download)
        .await
        .expect("snapshot grant by inode");
    assert_eq!(grant.revision_no, RevisionNo(1));
    // The inode revision download finds its revision in the snapshot, as the
    // inode revision content read does, so a revision committed after the
    // snapshot isn't found there.
    let grant = view
        .create_revision_download_by_inode_with_options(inode_id, RevisionNo(1), &download)
        .await
        .expect("snapshot revision grant by inode");
    assert_eq!(grant.revision_no, RevisionNo(1));
    let later = view
        .create_revision_download_by_inode_with_options(inode_id, RevisionNo(2), &download)
        .await
        .expect_err("a revision after the snapshot");
    assert_eq!(later.code(), loonfs::ErrorCode::RevisionNotFound);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a read of a fork through its fork point snapshot returns a
/// revision that a later commit in the source's unfolded WAL tail replaced,
/// after the source's retention floor and a compaction removed the revision
/// from the source's live history, and that a fork point snapshot's ID isn't a
/// user snapshot to fork from.
#[tokio::test]
async fn a_fork_point_snapshot_reads_a_revision_that_the_sources_tail_replaced() {
    let temp_dir = tempdir().expect("tempdir");
    let fs = open_compacting_runtime_with_async(
        store(temp_dir.path()),
        "fork-snapshot-reads",
        |builder| builder,
    )
    .await;
    let [source, fork] = ["source", "fork"].map(namespace_id);
    fs.create_namespace(&source)
        .await
        .expect("create source namespace");
    let replace = loonfs::PutFileOptions {
        behavior: loonfs::DestinationBehavior::Replace,
        ..Default::default()
    };
    for (bytes, options) in [
        (&b"forked"[..], loonfs::PutFileOptions::default()),
        (&b"replaced"[..], replace.clone()),
    ] {
        fs.put_file_with_options(&source, "/file.txt", bytes, &options)
            .await
            .expect("put a revision in the source's tail");
    }
    let forked = fs
        .writer
        .fork_namespace(&source, &fork)
        .await
        .expect("fork source namespace");
    let snapshot_id = forked
        .fork_basis
        .expect("fork basis")
        .fork_point_snapshot_id;
    // The source folds its tail, then a later revision, so the compaction
    // has two runs to combine.
    fs.namespace_writer(&source)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the source's tail");
    fs.put_file_with_options(&source, "/file.txt", b"later", &replace)
        .await
        .expect("put a later revision");
    // The floor advances to the folded head, so the later revision is folded
    // first, and the compaction keeps only that revision.
    fs.namespace_writer(&source)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the later revision");
    fs.advance_retention_floor(&source)
        .await
        .expect("advance the floor to the head");
    compact_until_done(&fs.namespace_writer(&source).await.expect("open namespace")).await;

    // A fresh reader reads the compacted manifest instead of a cached view.
    let reader = loonfs::test_support::fresh_reader(store(temp_dir.path())).await;
    let inode_id = reader
        .namespace(&source)
        .stat("/file.txt")
        .await
        .expect("stat")
        .inode_id;
    expect_code(
        reader
            .namespace(&source)
            .read_file_revision_stream_by_inode(inode_id, RevisionNo(1))
            .await
            .map(drop),
        ErrorCode::RevisionNotFound,
    );
    let mut stream = reader
        .namespace(&fork)
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("a view of the fork point snapshot")
        .read_file_revision_stream_by_inode_with_options(
            inode_id,
            RevisionNo(1),
            &loonfs::ReadFileStreamOptions::default(),
        )
        .await
        .expect("read the revision through the fork point snapshot");
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next_chunk().await.expect("verified chunk") {
        bytes.extend_from_slice(&chunk);
    }
    assert_eq!(bytes, b"forked");

    expect_code(
        fs.writer
            .fork_namespace_with_options(
                &fork,
                &namespace_id("again"),
                &ForkNamespaceOptions {
                    snapshot_id: Some(snapshot_id),
                },
            )
            .await,
        ErrorCode::SnapshotNotFound,
    );
}

/// Checks that a handle without a writer session creates a snapshot, runs
/// an upload's steps, and extends and deletes the snapshot, and that none of
/// them claims the namespace.
#[tokio::test]
async fn a_handle_without_a_session_uploads_and_edits_snapshots() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("changes-without-a-session");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create local-fs store"));
    let fs = open_runtime_async(store.clone(), "changes-without-a-session").await;
    fs.create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = fs.writer.namespace(&namespace_id);
    let snapshot = namespace
        .create_snapshot_if_folded_with_options(&CreateSnapshotOptions {
            name: None,
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("create snapshot")
        .expect("the created namespace's manifest covers its head");
    let upload = namespace.create_upload().await.expect("begin upload");
    let staged = namespace
        .put_upload_content(&upload.upload_id, b"bytes")
        .await
        .expect("put the upload's content");
    assert!(staged.content_ref().is_some());
    let extended = namespace
        .extend_snapshot(
            &snapshot.snapshot_id,
            std::num::NonZeroU64::new(3_600_000).expect("a nonzero ttl"),
        )
        .await
        .expect("extend the snapshot");
    assert!(extended.expires_at_ms > snapshot.expires_at_ms);
    namespace
        .delete_snapshot(&snapshot.snapshot_id)
        .await
        .expect("delete the snapshot");

    let manifest = loonfs_core::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest");
    assert!(
        manifest.payload().writer.is_none(),
        "no writer claimed the namespace"
    );
}

/// Checks that a handle without a writer session creates a snapshot of a
/// namespace whose manifest covers its head and claims nothing, and that it
/// returns `None` while the WAL tail has a commit, which only the writer
/// session's snapshot folds, and while a handle in its runtime has the
/// namespace's open session, whose lane takes the snapshot.
#[tokio::test]
async fn a_handle_without_a_session_snapshots_a_folded_head_only() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("snapshot-without-a-session");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create local-fs store"));
    let fs = open_runtime_async(store.clone(), "snapshot-without-a-session").await;
    fs.create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = fs.writer.namespace(&namespace_id);

    let idle = namespace
        .create_snapshot_if_folded()
        .await
        .expect("snapshot the idle namespace")
        .expect("the manifest covers the head");
    assert_eq!(idle.captured_seq, CommitSeq(0));
    let manifest = loonfs_core::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest");
    assert!(
        manifest.payload().writer.is_none(),
        "no writer claimed the namespace"
    );

    let writer = fs
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    writer.create_directory("/docs").await.expect("commit");
    assert!(
        namespace
            .create_snapshot_if_folded()
            .await
            .expect("check the tail")
            .is_none(),
        "the tail has a commit"
    );
    let folded = writer.create_snapshot().await.expect("fold and snapshot");
    assert_eq!(folded.captured_seq, CommitSeq(1));
    assert!(
        namespace
            .create_snapshot_if_folded()
            .await
            .expect("check the session")
            .is_none(),
        "a handle in the runtime has the namespace's session"
    );
    let other = open_runtime_async(store.clone(), "snapshot-without-a-session-other").await;
    let after = other
        .writer
        .namespace(&namespace_id)
        .create_snapshot_if_folded()
        .await
        .expect("snapshot the folded head")
        .expect("the fold's manifest covers the head");
    assert_eq!(after.captured_seq, CommitSeq(1));
    drop(writer);
    let released = namespace
        .create_snapshot_if_folded()
        .await
        .expect("snapshot the folded head")
        .expect("no handle has the session");
    assert_eq!(released.captured_seq, CommitSeq(1));
}
