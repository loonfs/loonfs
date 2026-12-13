//! Manifest activity and referenced storage observations.

use crate::common::*;
use loonfs_core::publish::{CommitIntent, FilesystemOperation, NamespaceCommitEngine};
use loonfs_core::test_support::{namespace_store, NamespaceFixture};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_test_support::ids::{commit_id, namespace_id};
use loonfs_test_support::stores::{
    replace_object, FailStore, InjectedError, KeyPredicate, OperationSelector, RecordedOperation,
    RecordingStore,
};
use loonfs_types::format::manifest::{ActivityCounter, ManifestActivity, MetadataRowFamily};
use loonfs_types::StdMonotonicTimer;
use loonfs_types::{
    AbsolutePath, CommitId, CommitSeq, DeleteDirectoryBehavior, DestinationBehavior,
};
use std::collections::BTreeMap;
use tempfile::tempdir;

/// Checks that a fold of a cached or a replayed tail counts each commit's
/// activity once, that the session's next fold publishes nothing and doesn't
/// count the activity twice, that a fresh engine's fold finds the activity
/// covered, and that reading the activity uses only manifests.
#[tokio::test]
async fn a_folds_activity_counts_each_commit_once_and_reads_use_only_manifests() {
    for cached in [false, true] {
        let dir = tempdir().expect("tempdir");
        let store = RecordingStore::new(
            LocalFsStore::new(dir.path()).expect("store"),
            KeyPredicate::any(),
        );
        let ns = namespace_id("activity");
        let context = default_writer();
        NamespaceFixture::new(&store, &ns, &context)
            .create()
            .await
            .expect("bootstrap");
        let initial = namespace_store(&store, &ns)
            .load_statistics()
            .await
            .expect("activity");
        assert_eq!(initial.activity, ManifestActivity::default());
        assert_eq!(
            initial.segments_by_family.len(),
            MetadataRowFamily::ALL.len()
        );
        assert!(initial.segments_by_family.values().all(|count| *count == 0));
        assert_eq!((initial.inode_count, initial.metadata_stored_bytes), (0, 0));
        let content = namespace_store(&store, &ns)
            .store_bytes_as_content(b"hello")
            .await
            .expect("content");
        let empty = namespace_store(&store, &ns)
            .store_bytes_as_content(b"")
            .await
            .expect("empty content");
        let operations = [
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse("/a/b").expect("path"),
                parents: true,
            },
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/a/b/file").expect("path"),
                content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/a/b/file").expect("path"),
                content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/a/b/empty").expect("path"),
                content: loonfs_types::FileContent::Ref(empty.content_ref().clone()),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ];
        let mut engine =
            NamespaceCommitEngine::new(namespace_store(&store, &ns), context.writer_id.clone());
        for (index, operation) in operations.into_iter().enumerate() {
            let request = CommitIntent::single(
                CommitId::parse(format!("activity-{index}")).expect("id"),
                loonfs_test_support::test_actor(),
                None,
                operation,
            );
            let candidate = prepared_candidate(&store, &ns, request).await;
            let first = engine
                .publish_batch_alone(vec![candidate.clone()], &context.clock())
                .await
                .results
                .remove(0)
                .expect("commit");
            let retry = engine
                .publish_batch_alone(vec![candidate], &context.clock())
                .await
                .results
                .remove(0)
                .expect("retry");
            assert_eq!(first, retry);
        }
        // Publishing commits and staging content do not advance folded activity.
        assert_eq!(
            namespace_store(&store, &ns)
                .load_statistics()
                .await
                .expect("unfolded")
                .activity,
            initial.activity
        );
        // The fold publishes in the lane of the session whose position it
        // folds from: the committing session's, or a new session's that
        // claims the namespace and loads the tail from the store.
        let mut new_session = (!cached).then(|| {
            NamespaceCommitEngine::new(namespace_store(&store, &ns), context.writer_id.clone())
        });
        let session = match new_session.as_mut() {
            Some(session) => {
                session
                    .load_position_alone()
                    .await
                    .expect("a new session's position");
                session
            }
            None => &mut engine,
        };
        let input = session.writer_position().expect("the position's tail");
        let lane = session.publication_lane();
        namespace_store(&store, &ns)
            .fold_wal_tail_in_lane(
                &input,
                &lane,
                &loonfs_core::time::OperationClock::start(
                    0,
                    std::sync::Arc::new(StdMonotonicTimer::default()),
                ),
            )
            .await
            .expect("fold");
        let expected = ManifestActivity {
            content_bytes: ActivityCounter::parse(10).expect("activity"),
            file_revisions: ActivityCounter::parse(3).expect("activity"),
            mutations: ActivityCounter::parse(5).expect("activity"),
        };
        let folded = namespace_store(&store, &ns)
            .load_statistics()
            .await
            .expect("folded activity");
        assert_eq!(folded.activity, expected);
        assert_eq!(folded.manifest.head_seq, CommitSeq(4));
        assert_eq!(folded.inode_count, 5); // Root, two directories, two files.

        // The session's next fold starts from its position, which the first
        // fold's manifest covers, so it publishes nothing and doesn't count
        // the activity twice. A new session's fold then finds the activity
        // covered.
        let repeated = namespace_store(&store, &ns)
            .fold_wal_tail_in_lane(
                &session.writer_position().expect("the session's position"),
                &lane,
                &loonfs_core::time::OperationClock::start(
                    0,
                    std::sync::Arc::new(StdMonotonicTimer::default()),
                ),
            )
            .await;
        assert_eq!(
            repeated.expect("the second fold").response.outcome,
            loonfs_core::FoldWalOutcome::AlreadyCurrent
        );
        namespace_engine(&store, &ns, &context)
            .fold_in_new_session()
            .await
            .expect("restart fold");
        store.reset();
        let current = namespace_store(&store, &ns)
            .load_current_manifest()
            .await
            .expect("manifest");
        let observed = current.statistics().expect("activity");
        assert_eq!(observed.activity, expected);
        let manifest_prefix = loonfs_objectstore::keys::metadata_manifest_prefix(&ns);
        // The load reads the manifest boundary and the newest manifest, and
        // lists the manifests.
        assert!(store.take().iter().all(|op| {
            matches!(op,
                RecordedOperation::Get { key, .. } | RecordedOperation::GetWithMetadata { key, .. }
                if key.ends_with("boundary.json") || key.starts_with(&manifest_prefix)
            ) || matches!(op, RecordedOperation::List { prefix } if *prefix == manifest_prefix)
        }));
        store.reset();
        assert_eq!(current.statistics().expect("loaded activity"), observed);
        assert!(store.take().is_empty());
        let mut stored_bytes = 0;
        for segment in current.payload().runs.iter().flat_map(|run| &run.segments) {
            let key = loonfs_objectstore::keys::metadata_segment_object_key(segment);
            stored_bytes += store
                .get(&key, None)
                .await
                .expect("segment")
                .expect("exists")
                .len() as u64;
        }
        assert_eq!(observed.metadata_stored_bytes, stored_bytes);
    }
}

#[tokio::test]
async fn forks_start_activity_at_zero_and_inherit_the_selected_snapshot_footprint() {
    let dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(dir.path()).expect("store");
    let parent = namespace_id("parent");
    let child = namespace_id("child");
    let grandchild = namespace_id("grandchild");
    let context = default_writer();
    NamespaceFixture::new(&store, &parent, &context)
        .create()
        .await
        .expect("bootstrap");
    NamespaceFixture::new(&store, &parent, &context)
        .write_file_bytes("/file", b"old", Some(&commit_id("old")))
        .await
        .expect("write");
    let engine = namespace_engine(&store, &parent, &context);
    let snapshot = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("baseline".to_owned()),
            Some(u64::MAX / 2),
            namespace_fixture(&store, &parent, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("snapshot");
    let baseline = namespace_store(&store, &parent)
        .load_snapshot_statistics(&snapshot.snapshot_id)
        .await
        .expect("snapshot activity");
    NamespaceFixture::new(&store, &parent, &context)
        .write_file_bytes("/file", b"newer", Some(&commit_id("newer")))
        .await
        .expect("write");
    let unavailable_wal = FailStore::new(
        LocalFsStore::new(dir.path()).expect("statistics store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::wal_prefix(&parent)),
        OperationSelector::Read,
        InjectedError::PermissionDenied("WAL unavailable".to_owned()),
    );
    unavailable_wal.fail_all();
    assert_eq!(
        namespace_store(&unavailable_wal, &parent)
            .load_snapshot_statistics(&snapshot.snapshot_id)
            .await
            .expect("snapshot statistics exclude newer WAL"),
        baseline
    );
    engine.fold_in_new_session().await.expect("fold parent");
    let layout_snapshot = engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("layout".to_owned()),
            Some(u64::MAX / 2),
            namespace_fixture(&store, &parent, &context)
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
        )
        .await
        .expect("layout snapshot");
    let current = namespace_store(&store, &parent)
        .load_current_manifest()
        .await
        .expect("manifest");
    assert_eq!(current.payload().runs.len(), 2);
    let written = store
        .get(&current.object_key, None)
        .await
        .expect("manifest bytes")
        .expect("manifest exists");
    // The same document at another compression level is a valid manifest of
    // another stored length, so the statistics report the bytes as read.
    let document = zstd::stream::decode_all(written.as_ref()).expect("decompress manifest");
    let manifest_bytes = zstd::stream::encode_all(document.as_slice(), 19).expect("compress");
    assert_ne!(manifest_bytes.len(), written.len());
    assert!(manifest_bytes.len() < document.len());
    let stored_length = manifest_bytes.len() as u64;
    replace_object(&store, &current.object_key, manifest_bytes.into())
        .await
        .expect("manifest at another compression level");
    let layout = namespace_store(&store, &parent)
        .load_statistics()
        .await
        .expect("layout statistics");
    assert_eq!(layout.manifest_bytes, stored_length);
    // The second write's run has the revision's summary row in the slot
    // index, and no binding event for the child index.
    assert_eq!(
        layout.segments_by_family,
        BTreeMap::from([
            (MetadataRowFamily::Inodes, 1),
            (MetadataRowFamily::DirentryBindings, 2),
            (MetadataRowFamily::DirentryBindingsByChild, 1),
            (MetadataRowFamily::FileRevisions, 2),
            (MetadataRowFamily::Tombstones, 0),
            (MetadataRowFamily::Trash, 0),
            (MetadataRowFamily::CommitReceipts, 2),
            (MetadataRowFamily::Commits, 2),
            (MetadataRowFamily::ContentLayouts, 2),
            (MetadataRowFamily::AttributesRevisions, 0),
            (MetadataRowFamily::AccessRevisions, 0),
            (MetadataRowFamily::Merges, 0),
        ])
    );
    assert_eq!(
        namespace_store(&store, &parent)
            .load_snapshot_statistics(&layout_snapshot.snapshot_id)
            .await
            .expect("snapshot layout statistics"),
        layout
    );
    engine
        .fork_namespace_at_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            engine
                .find_fork_target(&child)
                .await
                .expect("find the fork target"),
            &loonfs_test_support::test_actor(),
            &snapshot.snapshot_id,
        )
        .await
        .expect("fork old snapshot");
    let inherited = namespace_store(&store, &child)
        .load_statistics()
        .await
        .expect("child activity");
    assert_eq!(baseline.activity.content_bytes.get(), 3);
    assert_eq!(inherited.activity, ManifestActivity::default());
    assert_eq!(
        inherited.fork_basis.as_ref().expect("fork basis").manifest,
        baseline.manifest
    );
    assert_eq!(inherited.inode_count, baseline.inode_count);
    assert_eq!(
        inherited.metadata_stored_bytes,
        baseline.metadata_stored_bytes
    );
    NamespaceFixture::new(&store, &child, &context)
        .write_file_bytes("/file", b"child", Some(&commit_id("child-write")))
        .await
        .expect("child write");
    let child_engine = namespace_engine(&store, &child, &context);
    child_engine
        .fold_in_new_session()
        .await
        .expect("fold child");
    let observed = namespace_store(&store, &child)
        .load_statistics()
        .await
        .expect("first metered observation");
    assert_eq!(
        observed.activity,
        ManifestActivity {
            content_bytes: ActivityCounter::parse(5).expect("activity"),
            file_revisions: ActivityCounter::parse(1).expect("activity"),
            mutations: ActivityCounter::parse(1).expect("activity")
        }
    );
    child_engine
        .fork_namespace(
            &loonfs_core::test_support::administrator(&child_engine),
            namespace_fixture(&store, &child, &context)
                .fork_head(
                    child_engine
                        .find_fork_target(&grandchild)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("nested fork");
    let nested = namespace_store(&store, &grandchild)
        .load_statistics()
        .await
        .expect("nested activity");
    assert_eq!(nested.activity, ManifestActivity::default());
    assert_eq!(nested.inode_count, observed.inode_count);
    assert_eq!(nested.metadata_stored_bytes, observed.metadata_stored_bytes);
    assert_eq!(
        nested.fork_basis.as_ref().expect("fork basis").manifest,
        observed.manifest
    );
    assert_eq!(
        namespace_store(&store, &parent)
            .load_snapshot_statistics(&snapshot.snapshot_id)
            .await
            .expect("snapshot unchanged"),
        baseline
    );
}

#[tokio::test]
async fn deleting_and_restoring_a_subtree_preserves_retained_inodes() {
    let dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(dir.path()).expect("store");
    let ns = namespace_id("activity");
    let context = default_writer();
    NamespaceFixture::new(&store, &ns, &context)
        .create()
        .await
        .expect("bootstrap");
    create_directory_path(&store, &ns, "/dir", &context, None)
        .await
        .expect("directory");
    for path in ["/dir/a", "/dir/b"] {
        NamespaceFixture::new(&store, &ns, &context)
            .write_file_bytes(path, b"data", None)
            .await
            .expect("file");
    }
    let inode = resolve_path(&store, &ns, "/dir")
        .await
        .expect("directory")
        .inode_id;
    let engine = namespace_engine(&store, &ns, &context);
    engine.fold_in_new_session().await.expect("fold");
    let before = namespace_store(&store, &ns)
        .load_statistics()
        .await
        .expect("activity");
    let deleted = submit_operation(
        &store,
        &ns,
        CommitId::parse("delete").expect("id"),
        FilesystemOperation::DeletePath {
            path: AbsolutePath::parse("/dir").expect("path"),
            behavior: DeleteDirectoryBehavior::Recursive,
            expected_inode_id: None,
        },
        &context,
    )
    .await
    .expect("delete subtree");
    engine.fold_in_new_session().await.expect("fold delete");
    let during = namespace_store(&store, &ns)
        .load_statistics()
        .await
        .expect("activity");
    submit_operation(
        &store,
        &ns,
        CommitId::parse("restore_deleted").expect("id"),
        FilesystemOperation::RestoreDeleted {
            inode_id: inode,
            deletion_seq: deleted.committed_seq,
            destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
        },
        &context,
    )
    .await
    .expect("restore_deleted");
    engine.fold_in_new_session().await.expect("fold restore");
    let after = namespace_store(&store, &ns)
        .load_statistics()
        .await
        .expect("activity");
    assert_eq!(
        (before.inode_count, during.inode_count, after.inode_count),
        (4, 4, 4)
    );
    assert_eq!(
        after.activity,
        ManifestActivity {
            mutations: before.activity.mutations.checked_add(2).expect("mutations"),
            ..before.activity
        }
    );
}

#[tokio::test]
async fn namespace_deletion_requires_a_successful_final_fold() {
    let dir = tempdir().expect("tempdir");
    let store = FailStore::new(
        LocalFsStore::new(dir.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Put,
        InjectedError::PermissionDenied("fold unavailable".to_owned()),
    );
    let ns = namespace_id("activity");
    let context = default_writer();
    NamespaceFixture::new(&store, &ns, &context)
        .create()
        .await
        .expect("bootstrap");
    NamespaceFixture::new(&store, &ns, &context)
        .write_file_bytes("/file", b"final", None)
        .await
        .expect("file");
    let engine = namespace_engine(&store, &ns, &context);
    store.fail_all();
    engine
        .delete_namespace(
            &loonfs_core::test_support::administrator(&engine),
            Default::default(),
        )
        .await
        .expect_err("cannot delete with an unaccounted tail");
    assert!(!namespace_store(&store, &ns)
        .load_current_manifest()
        .await
        .expect("manifest")
        .payload()
        .status
        .is_deleted());
    assert_eq!(
        namespace_store(&store, &ns)
            .load_statistics()
            .await
            .expect("activity")
            .activity,
        ManifestActivity::default()
    );
    store.clear();
    engine
        .delete_namespace(
            &loonfs_core::test_support::administrator(&engine),
            Default::default(),
        )
        .await
        .expect("retry deletion");
    let final_manifest = namespace_store(&store, &ns)
        .load_current_manifest()
        .await
        .expect("deleted manifest");
    assert!(final_manifest.payload().status.is_deleted());
    assert_eq!(
        final_manifest
            .statistics()
            .expect("final activity")
            .activity,
        ManifestActivity {
            content_bytes: ActivityCounter::parse(5).expect("activity"),
            file_revisions: ActivityCounter::parse(1).expect("activity"),
            mutations: ActivityCounter::parse(1).expect("activity")
        }
    );
    assert_eq!(final_manifest.payload().head_seq, CommitSeq(1));
    assert!(!final_manifest.payload().runs.is_empty());
}

#[tokio::test]
async fn failed_and_unacknowledged_fold_publications_do_not_double_count() {
    for applied in [false, true] {
        let dir = tempdir().expect("tempdir");
        let ns = namespace_id("activity");
        let context = default_writer();
        let inner = LocalFsStore::new(dir.path()).expect("store");
        NamespaceFixture::new(&inner, &ns, &context)
            .create()
            .await
            .expect("bootstrap");
        NamespaceFixture::new(&inner, &ns, &context)
            .write_file_bytes("/file", b"data", None)
            .await
            .expect("write");
        // The fold's session claims the next manifest number first, so the
        // fault is armed on the number after it, which the fold puts.
        let written = namespace_store(&inner, &ns)
            .load_current_manifest()
            .await
            .expect("the written manifest")
            .payload()
            .manifest_no;
        let store = FailStore::new(
            inner,
            KeyPredicate::exact(loonfs_objectstore::keys::metadata_manifest_object(
                &ns,
                &loonfs_types::ManifestNo(written.0 + 2),
            )),
            OperationSelector::Put,
            if applied {
                InjectedError::Transport("acknowledgment lost".to_owned())
            } else {
                InjectedError::PermissionDenied("publication failed".to_owned())
            },
        );
        let store = if applied {
            store.apply_then_fail()
        } else {
            store
        };
        store.fail_next(1);
        let result = namespace_engine(&store, &ns, &context)
            .fold_in_new_session()
            .await;
        // A put whose acknowledgment is lost has an unknown outcome, and a
        // refused put returns the store's refusal.
        let Err(error) = result else {
            panic!("the fold's put fails");
        };
        assert_eq!(
            error.code(),
            if applied {
                loonfs_types::ErrorCode::OutcomeUnknown
            } else {
                loonfs_types::ErrorCode::StoragePermissionDenied
            },
            "{error:?}"
        );
        let observed = namespace_store(&store, &ns)
            .load_statistics()
            .await
            .expect("statistics");
        assert_eq!(
            observed.activity.content_bytes.get(),
            if applied { 4 } else { 0 }
        );
        store.clear();
        for _ in 0..2 {
            namespace_engine(&store, &ns, &context)
                .fold_in_new_session()
                .await
                .expect("restart and retry");
        }
        assert_eq!(
            namespace_store(&store, &ns)
                .load_statistics()
                .await
                .expect("statistics")
                .activity,
            ManifestActivity {
                content_bytes: ActivityCounter::parse(4).expect("activity"),
                file_revisions: ActivityCounter::parse(1).expect("activity"),
                mutations: ActivityCounter::parse(1).expect("activity"),
            }
        );
    }
}

/// Checks that the namespace metadata returns the activity and the inode
/// count of the statistics after a fold, and that a commit in the unfolded
/// tail moves the metadata's head and neither count.
#[tokio::test]
async fn namespace_metadata_returns_the_activity_and_inode_count_of_the_last_fold() {
    let dir = tempdir().expect("tempdir");
    let ns = namespace_id("metadata-counts");
    let context = default_writer();
    let store = LocalFsStore::new(dir.path()).expect("store");
    let fixture = NamespaceFixture::new(&store, &ns, &context);
    fixture.create().await.expect("bootstrap");
    fixture
        .write_file_bytes("/folded", b"data", None)
        .await
        .expect("write");
    namespace_engine(&store, &ns, &context)
        .fold_in_new_session()
        .await
        .expect("fold");
    let statistics = namespace_store(&store, &ns)
        .load_statistics()
        .await
        .expect("statistics");
    let folded = namespace_store(&store, &ns)
        .load_metadata()
        .await
        .expect("metadata");
    assert_eq!(
        (folded.activity, folded.inode_count),
        (statistics.activity.into(), statistics.inode_count)
    );
    assert_eq!(folded.activity.file_revisions, 1);
    assert_eq!(folded.inode_count, 2); // The root and one file.

    NamespaceFixture::new(&store, &ns, &context)
        .write_file_bytes("/unfolded", b"more", None)
        .await
        .expect("write");
    let unfolded = namespace_store(&store, &ns)
        .load_metadata()
        .await
        .expect("metadata");
    assert!(unfolded.head_seq > folded.head_seq);
    assert_eq!(
        (unfolded.activity, unfolded.inode_count),
        (folded.activity, folded.inode_count)
    );
}
