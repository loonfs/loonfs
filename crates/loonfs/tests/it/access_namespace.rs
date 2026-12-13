//! Namespace administration, and setting administrators in the service context.

use loonfs::publish::{CommitIntent, FilesystemOperation};
use loonfs::{CreateSnapshotOptions, LoonFs, SharedObjectStore, Writable};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_types::FilesystemEvent;
use loonfs_types::{
    AbsolutePath, AccessGrants, AccessRevisionNo, AccessRight, AccessRights, CommitId, CommitSeq,
    ErrorCode, NamespaceId, PrincipalId, PrincipalSet, Subject, ROOT_INODE_ID,
};
use std::assert_matches;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

fn subject(principal: &str) -> Subject {
    Subject {
        principals: PrincipalSet::new(BTreeSet::from([
            PrincipalId::parse(principal).expect("principal")
        ]))
        .expect("principals"),
    }
}

fn root_grants(administrator: bool) -> AccessGrants {
    let mut grants = BTreeMap::from([(
        PrincipalId::parse("team").expect("principal"),
        AccessRights::from_iter([AccessRight::Read, AccessRight::Create]),
    )]);
    if administrator {
        grants.insert(
            PrincipalId::parse("prn_root").expect("principal"),
            AccessRight::Admin.into(),
        );
    }
    AccessGrants::new(grants).expect("grants")
}

async fn create_namespace() -> (tempfile::TempDir, LoonFs<Writable>, NamespaceId) {
    create_namespace_with(loonfs::RuntimeConfig::default()).await
}

/// Creates a namespace whose root row makes `prn_root` an administrator,
/// from a writer runtime with `config` and no minimum interval between its
/// publications.
async fn create_namespace_with(
    config: loonfs::RuntimeConfig,
) -> (tempfile::TempDir, LoonFs<Writable>, NamespaceId) {
    let temp_dir = tempfile::tempdir().expect("tempdir");
    let writer = LoonFs::builder_with_store(
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")),
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("access-namespace"))
    .config(loonfs::RuntimeConfig {
        min_publish_interval_ms: 0,
        ..config
    })
    .build()
    .await
    .expect("writer")
    .with_actor(loonfs_test_support::test_actor());
    let namespace_id = namespace_id("access-namespace");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    loonfs::test_support::set_root_access(&writer, &namespace_id, root_grants(true)).await;
    (temp_dir, writer, namespace_id)
}

#[tokio::test]
async fn namespace_operations_need_an_administrator_or_the_service_context() {
    let (_temp_dir, writer, namespace) = create_namespace().await;
    let root = writer.with_context(subject("prn_root").into());
    let member = writer.with_context(subject("team").into());
    let fork = namespace_id("fork");
    let member_fork_namespace = member.namespace(&fork);
    assert_eq!(
        member
            .fork_namespace(&namespace, &fork,)
            .await
            .expect_err("member fork")
            .code(),
        ErrorCode::Forbidden
    );
    root.fork_namespace(&namespace, &fork)
        .await
        .expect("root fork");
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    let root_namespace_writer = root
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    let member_namespace_writer = member
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    member_fork_namespace
        .stat("/")
        .await
        .expect("inherited member grant");
    assert_eq!(
        member_namespace_writer
            .create_snapshot_with_options(&CreateSnapshotOptions {
                name: Some("snapshot".to_owned()),
                ttl_ms: std::num::NonZeroU64::new(60_000),
            })
            .await
            .expect_err("member snapshot")
            .code(),
        ErrorCode::Forbidden
    );
    let snapshot = root_namespace_writer
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("root snapshot");
    assert_eq!(
        member_namespace_writer
            .delete_snapshot(&snapshot.snapshot_id)
            .await
            .expect_err("member snapshot delete")
            .code(),
        ErrorCode::Forbidden
    );
    assert_eq!(
        member_namespace_writer
            .delete()
            .await
            .expect_err("member namespace delete")
            .code(),
        ErrorCode::Forbidden
    );
    namespace_writer
        .delete()
        .await
        .expect("service context delete");
}

async fn commit_as(
    writer: &LoonFs<Writable>,
    namespace: &NamespaceId,
    subject: Subject,
    operation: FilesystemOperation,
) -> Result<loonfs_types::Commit, loonfs::Error> {
    let namespace_writer = writer.open_namespace(namespace).await?;
    namespace_writer
        .commit(
            CommitIntent::single(
                CommitId::generate(),
                loonfs_test_support::test_actor(),
                None,
                operation,
            )
            .with_subject(subject),
        )
        .await
}

fn create_directory(path: &str) -> FilesystemOperation {
    FilesystemOperation::CreateDirectory {
        path: AbsolutePath::parse(path).expect("path"),
        parents: false,
    }
}

/// Checks that an `update_access` on the root in the service context sets the
/// namespace's administrators, after the last administrator removed itself,
/// and that a principal it names then has `admin`.
#[tokio::test]
async fn the_service_context_sets_the_administrators() {
    let (_temp_dir, writer, namespace) = create_namespace().await;
    let namespace_reader = writer.namespace(&namespace);
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    commit_as(
        &writer,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: root_grants(false),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("drop the administrator");
    assert_eq!(
        commit_as(
            &writer,
            &namespace,
            subject("prn_root"),
            create_directory("/docs")
        )
        .await
        .expect_err("no rights left")
        .code(),
        ErrorCode::PathNotFound
    );
    let restored = namespace_writer
        .update_access(
            "/",
            loonfs::AccessState {
                boundary: false,
                grants: root_grants(true),
            },
        )
        .await
        .expect("the service context sets the administrators");
    assert_eq!(restored.committed_seq, CommitSeq(3));
    commit_as(
        &writer,
        &namespace,
        subject("prn_root"),
        create_directory("/docs"),
    )
    .await
    .expect("administrator again");
    writer
        .with_context(subject("prn_root").into())
        .namespace(&namespace)
        .list_changes(CommitSeq(0))
        .page()
        .await
        .expect("an administrator reads the feed");
    let feed = namespace_reader
        .list_changes(CommitSeq(0))
        .page()
        .await
        .expect("feed");
    let root_rows: Vec<_> = feed
        .changes
        .iter()
        .flat_map(|commit| &commit.events)
        .filter_map(|event| match event {
            FilesystemEvent::AccessChanged {
                inode_id,
                access_revision_no,
                grants,
                ..
            } if *inode_id == ROOT_INODE_ID => Some((*access_revision_no, grants.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        root_rows,
        [
            (AccessRevisionNo(1), root_grants(true)),
            (AccessRevisionNo(2), root_grants(false)),
            (AccessRevisionNo(3), root_grants(true)),
        ]
    );
}

/// Checks that an administrator whom another writer revoked can't delete a
/// snapshot through the former writer's runtime, when that runtime checks
/// for a newer manifest on every read.
///
/// The deletion authorizes against the head that the former writer's reads
/// start from, its session's position. Only the manifest check finds the
/// new writer's claim, so with the default interval the revocation applies
/// in the former writer's runtime within one manifest check interval, and
/// with an interval of 0 it applies at once.
#[tokio::test]
async fn a_revoked_administrator_cannot_delete_a_snapshot_through_the_former_writer() {
    let (_temp_dir, writer, namespace) = create_namespace_with(loonfs::RuntimeConfig {
        manifest_revalidation_interval_ms: 0,
        ..loonfs::RuntimeConfig::default()
    })
    .await;
    let root = writer.with_context(subject("prn_root").into());
    let namespace_writer = root
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    let snapshot = namespace_writer
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("protected".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("create snapshot");
    let snapshot_id = snapshot.snapshot_id;
    let options = loonfs::PutFileOptions::default();
    namespace_writer
        .put_file_with_options("/file", b"private payload", &options)
        .await
        .expect("publish after snapshot creation");
    let peer = LoonFs::builder_with_store(writer.object_store(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("peer"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("peer")
        .with_actor(loonfs_test_support::test_actor());
    commit_as(
        &peer,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: AccessGrants::new(BTreeMap::from([(
                PrincipalId::parse("prn_new_root").expect("principal"),
                AccessRight::Admin.into(),
            )]))
            .expect("grants"),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("replace administrator");
    assert_eq!(
        namespace_writer
            .delete_snapshot(&snapshot_id)
            .await
            .expect_err("revoked administrator cannot delete the snapshot")
            .code(),
        ErrorCode::Forbidden
    );
    let reader =
        loonfs::LoonFs::builder_with_store(writer.object_store(), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("fresh reader");
    let namespace_reader = reader.namespace(&namespace);
    let _view = namespace_reader
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("snapshot still exists");
    peer.shutdown().await.expect("peer shutdown");
    writer.shutdown().await.expect("old writer shutdown");
}

#[tokio::test]
async fn a_scoped_writer_uses_its_subject_for_commits_and_the_actor_owns_its_uploads() {
    let (_directory, writer, namespace) = create_namespace().await;
    let scoped = writer.with_context(subject("prn_root").into());
    let scoped_namespace_writer = scoped
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    scoped_namespace_writer
        .put_file("/scoped", b"bytes")
        .await
        .expect("scoped commit");
    let upload = scoped_namespace_writer
        .create_upload()
        .await
        .expect("scoped upload");
    scoped_namespace_writer
        .get_upload(&upload.upload_id)
        .await
        .expect("same actor");
    assert_eq!(
        scoped_namespace_writer
            .with_actor(loonfs_types::ActorId::parse("usr_other").expect("actor id"))
            .get_upload(&upload.upload_id)
            .await
            .expect_err("another actor cannot read the session")
            .code(),
        ErrorCode::UploadNotFound
    );
}

async fn snapshot_after_administrator_change() -> (
    tempfile::TempDir,
    loonfs::LoonFs<loonfs::ReadOnly>,
    NamespaceId,
    loonfs_types::SnapshotId,
    loonfs_types::ContentRef,
) {
    let (directory, writer, namespace) = create_namespace().await;
    let root = writer.with_context(subject("prn_root").into());
    let namespace_reader = root.namespace(&namespace);
    let namespace_writer = root
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    namespace_writer
        .put_file("/file", b"snapshot payload")
        .await
        .expect("seed snapshot content");
    let content = namespace_reader
        .stat("/file")
        .await
        .expect("file")
        .content_ref()
        .expect("content reference")
        .clone();
    let snapshot = namespace_writer
        .create_snapshot_with_options(&CreateSnapshotOptions {
            name: Some("old-admin".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("snapshot");
    commit_as(
        &writer,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: AccessGrants::new(BTreeMap::from([(
                PrincipalId::parse("prn_new_root").expect("principal"),
                AccessRight::Admin.into(),
            )]))
            .expect("grants"),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("replace administrator");
    // A new runtime prevents stale-cache permission checks. The old ACL is
    // available only through the deliberately historical snapshot context.
    let reader =
        loonfs::LoonFs::builder_with_store(writer.object_store(), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("fresh reader");
    writer.shutdown().await.expect("shutdown writer");
    (directory, reader, namespace, snapshot.snapshot_id, content)
}

#[tokio::test]
async fn snapshot_admin_reads_reject_a_revoked_administrator() {
    let (_directory, reader, namespace, snapshot_id, content) =
        snapshot_after_administrator_change().await;
    let revoked = reader.with_context(subject("prn_root").into());
    let namespace_reader = revoked.namespace(&namespace);
    assert_eq!(
        namespace_reader
            .list_changes(CommitSeq(0))
            .page()
            .await
            .expect_err("live feed rejects the old administrator")
            .code(),
        ErrorCode::Forbidden
    );
    let view = namespace_reader
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("load historical view");
    assert_eq!(
        view.read_file("/file")
            .await
            .expect_err("ordinary snapshot reads use current authority")
            .code(),
        ErrorCode::PathNotFound
    );
    let changes = view
        .list_changes(CommitSeq(0))
        .page_limit(loonfs_types::EffectiveLimit::new(
            std::num::NonZeroU32::new(10).expect("limit"),
        ))
        .page()
        .await;
    let bytes = view.read_content(&content, 100).await;
    assert_matches!(
        &changes,
        Err(error) if error.code() == ErrorCode::Forbidden,
        "revoked snapshot administrator: changes={changes:?}, bytes={bytes:?}"
    );
    assert_matches!(
        &bytes,
        Err(error) if error.code() == ErrorCode::Forbidden,
        "revoked snapshot administrator: changes={changes:?}, bytes={bytes:?}"
    );
}

#[tokio::test]
async fn snapshot_admin_reads_accept_the_current_administrator() {
    let (_directory, reader, namespace, snapshot_id, content) =
        snapshot_after_administrator_change().await;
    let namespace_reader = reader
        .with_context(subject("prn_new_root").into())
        .namespace(&namespace);
    let view = namespace_reader
        .read_view_at_snapshot(&snapshot_id)
        .await
        .expect("load historical view");
    let changes = view
        .list_changes(CommitSeq(0))
        .page_limit(loonfs_types::EffectiveLimit::new(
            std::num::NonZeroU32::new(10).expect("limit"),
        ))
        .page()
        .await
        .expect("current administrator can read historical changes");
    // The root access row's commit and the file's.
    assert_eq!(changes.changes.len(), 2);
    assert_eq!(
        view.read_content(&content, 100)
            .await
            .expect("current administrator can read historical content"),
        b"snapshot payload"
    );
}

/// Checks that a snapshot through a handle without a writer session checks
/// the subject's rights at the head that it captures. The namespace's
/// administrator creates a snapshot. After a commit replaces the
/// administrator, the former administrator is refused, both while that
/// commit is in the WAL tail and after a fold, and the new administrator
/// creates a snapshot.
#[tokio::test]
async fn a_snapshot_without_a_session_checks_rights_at_the_head_it_captures() {
    let (_directory, writer, namespace) = create_namespace().await;
    let fold = || async {
        writer
            .open_namespace(&namespace)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the tail");
    };
    fold().await;
    let former = writer
        .with_context(subject("prn_root").into())
        .namespace(&namespace);
    former
        .create_snapshot_if_folded()
        .await
        .expect("the administrator's snapshot")
        .expect("the manifest covers the head");
    commit_as(
        &writer,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: AccessGrants::new(BTreeMap::from([(
                PrincipalId::parse("prn_new_root").expect("principal"),
                AccessRight::Admin.into(),
            )]))
            .expect("grants"),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("replace the administrator");

    let refused = |error: loonfs::Error| assert_eq!(error.code(), ErrorCode::Forbidden);
    refused(
        former
            .create_snapshot_if_folded()
            .await
            .expect_err("the commit in the tail replaced the administrator"),
    );
    fold().await;
    refused(
        former
            .create_snapshot_if_folded()
            .await
            .expect_err("the folded commit replaced the administrator"),
    );
    writer
        .with_context(subject("prn_new_root").into())
        .namespace(&namespace)
        .create_snapshot_if_folded()
        .await
        .expect("the new administrator's snapshot")
        .expect("the fold's manifest covers the head");
}

/// Checks that a snapshot without a session runs again from the newest
/// manifest when its check of the subject's rights finds the manifest that
/// it read collected. The snapshot's runtime keeps no manifest, so the check
/// reads the manifest again. The test parks that read while the writer
/// changes the retention window twice and a collection one grace window
/// later deletes the manifest.
#[tokio::test]
async fn a_snapshot_whose_rights_check_finds_its_manifest_collected_runs_again() {
    use loonfs_objectstore::ObjectStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (directory, writer, namespace) = create_namespace().await;
    let session = writer.open_namespace(&namespace).await.expect("open");
    session.fold_wal().await.expect("fold the tail");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let read = loonfs_core::test_support::namespace_store(store.clone(), &namespace)
        .load_current_manifest()
        .await
        .expect("the current manifest")
        .manifest()
        .manifest_no;
    let manifest = loonfs_objectstore::keys::metadata_manifest_object(&namespace, &read);
    let gets = AtomicUsize::new(0);
    let gate = Arc::new(BlockingStore::matching(store.clone(), {
        let manifest = manifest.clone();
        // The first GET is the snapshot's discovery, and the second is the
        // check of the subject's rights.
        move |operation| {
            operation.key() == manifest
                && OperationSelector::Get.matches(operation.kind())
                && gets.fetch_add(1, Ordering::SeqCst) == 1
        }
    }));
    let snapshotter =
        LoonFs::builder_with_store(gate.clone() as SharedObjectStore, loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("snapshotter"))
            .metadata_cache(
                loonfs::MetadataCache::builder()
                    .max_manifest_bytes(0)
                    .build(),
            )
            .build()
            .await
            .expect("snapshotter")
            .with_context(subject("prn_root").into());
    gate.block_next();
    let snapshot = tokio::spawn({
        let namespace = snapshotter.namespace(&namespace);
        async move { namespace.create_snapshot_if_folded().await }
    });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the check's read is parked");
    for windows in [2, 3] {
        let window = loonfs::RetentionWindow::new(windows * loonfs::GC_GRACE_WINDOW_MS);
        session
            .set_retention_window(Some(window.expect("a long enough window")))
            .await
            .expect("the writer changes the window");
    }
    loonfs::test_support::maintenance_past_the_grace_window(store.clone())
        .await
        .gc(&namespace)
        .await
        .expect("collect");
    assert!(store.head(&manifest).await.expect("HEAD").is_none());
    gate.release();
    let snapshot = bounded(Duration::from_secs(10), snapshot)
        .await
        .expect("the snapshot ends")
        .expect("join the snapshot")
        .expect("the snapshot runs again")
        .expect("the newest manifest covers the head");
    assert!(snapshot.snapshot_id.manifest_no() > read, "{snapshot:?}");
}

/// Checks that a writer session's snapshot whose second check of the
/// subject's rights finds its manifest collected settles the session's
/// position, which finds another writer's claim and returns
/// `writer_fenced`. The snapshot's runtime keeps no manifest, so the check
/// reads the manifest again. The test parks that read (the third GET of the
/// manifest, after the first check and the fold) while another writer claims
/// the namespace and a collection one grace window later deletes the
/// manifest.
#[tokio::test]
async fn a_writer_snapshot_whose_rights_check_finds_its_manifest_collected_is_fenced() {
    use loonfs_objectstore::ObjectStore;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (directory, _writer, namespace) = create_namespace().await;
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let gets = Arc::new(AtomicUsize::new(0));
    let parked = Arc::new(std::sync::OnceLock::<String>::new());
    let gate = Arc::new(BlockingStore::matching(store.clone(), {
        let (gets, parked) = (gets.clone(), parked.clone());
        move |operation| {
            parked.get().map(String::as_str) == Some(operation.key())
                && OperationSelector::Get.matches(operation.kind())
                && gets.fetch_add(1, Ordering::SeqCst) == 2
        }
    }));
    let snapshotter =
        LoonFs::builder_with_store(gate.clone() as SharedObjectStore, loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("snapshotter"))
            .metadata_cache(
                loonfs::MetadataCache::builder()
                    .max_manifest_bytes(0)
                    .build(),
            )
            .build()
            .await
            .expect("snapshotter")
            .with_context(subject("prn_root").into());
    let session = snapshotter.open_namespace(&namespace).await.expect("open");
    session.fold_wal().await.expect("fold the tail");
    let read = loonfs_core::test_support::namespace_store(store.clone(), &namespace)
        .load_current_manifest()
        .await
        .expect("the current manifest")
        .manifest()
        .manifest_no;
    let manifest = loonfs_objectstore::keys::metadata_manifest_object(&namespace, &read);
    parked.set(manifest.clone()).expect("the parked manifest");
    gate.block_next();
    let snapshot = tokio::spawn(async move { session.create_snapshot().await });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the second check's read is parked");
    loonfs::test_support::writer(store.clone(), "rival")
        .await
        .open_namespace(&namespace)
        .await
        .expect("the rival claims");
    loonfs::test_support::maintenance_past_the_grace_window(store.clone())
        .await
        .gc(&namespace)
        .await
        .expect("collect");
    assert!(store.head(&manifest).await.expect("HEAD").is_none());
    gate.release();
    let error = bounded(Duration::from_secs(10), snapshot)
        .await
        .expect("the snapshot ends")
        .expect("join the snapshot")
        .expect_err("the rival's claim fences the session");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
}

/// Checks that a writer session's snapshot checks the subject's rights at
/// the manifest that it captures.
///
/// The test parks a fold of the session at its manifest put, so the
/// snapshot that arrives next passes its first check, a strong read whose
/// head is pinned once the read of the manifest boundary is done, and then
/// waits for the parked fold. The session then commits a change that
/// replaces the subject as administrator. The parked fold took its input
/// before the snapshot arrived, so the snapshot folds again, its fold covers
/// the change, and the snapshot is refused at the manifest that it captures.
#[tokio::test]
async fn a_writer_sessions_snapshot_checks_rights_at_the_manifest_it_captures() {
    let (directory, _writer, namespace) = create_namespace().await;
    let gate = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace),
        OperationSelector::PutCreateIfAbsent,
    ));
    let recording = Arc::new(RecordingStore::new(gate.clone(), KeyPredicate::any()));
    let snapshotter = LoonFs::builder_with_store(
        recording.clone() as SharedObjectStore,
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("snapshotter"))
    .build()
    .await
    .expect("snapshotter")
    .with_actor(loonfs_test_support::test_actor());
    let root = snapshotter
        .with_context(subject("prn_root").into())
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    commit_as(
        &snapshotter,
        &namespace,
        subject("prn_root"),
        create_directory("/before"),
    )
    .await
    .expect("a commit for the parked fold");

    gate.block_next();
    let parked = tokio::spawn({
        let root = root.clone();
        async move { root.fold_wal().await }
    });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the fold is parked at its manifest put");
    recording.reset();
    let snapshot = tokio::spawn({
        let root = root.clone();
        async move { root.create_snapshot().await }
    });
    let boundary = loonfs_objectstore::keys::boundary(&namespace);
    crate::common::wait_for_operation(&recording, |operation| {
        matches!(
            operation,
            RecordedOperation::Get { key, .. } | RecordedOperation::GetWithMetadata { key, .. }
                if *key == boundary
        )
    })
    .await;
    let replaced = commit_as(
        &snapshotter,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: AccessGrants::new(BTreeMap::from([(
                PrincipalId::parse("prn_new_root").expect("principal"),
                AccessRight::Admin.into(),
            )]))
            .expect("grants"),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("replace the administrator");
    gate.release();
    parked
        .await
        .expect("join the parked fold")
        .expect("the parked fold publishes");

    let refused = bounded(Duration::from_secs(10), snapshot)
        .await
        .expect("the snapshot settles")
        .expect("join the snapshot")
        .expect_err("the fold's manifest has the new administrator");
    assert_eq!(refused.code(), ErrorCode::Forbidden);
    let manifest = loonfs_core::test_support::namespace_store(
        recording.clone() as SharedObjectStore,
        &namespace,
    )
    .load_current_manifest()
    .await
    .expect("the current manifest");
    assert_eq!(
        manifest.payload().head_seq,
        replaced.committed_seq,
        "the snapshot's fold covers the change, so the refusal comes at the manifest it captures"
    );
}

/// Checks that a fork of the head checks the subject's rights at the
/// manifest that its snapshot of the source captures, as a writer session's
/// snapshot does.
///
/// The test parks a fold of the source's session at its manifest put, so the
/// fork passes its first check, a strong read of the source, and its
/// snapshot then waits for the parked fold. The session then commits a
/// change that replaces the subject as administrator. The snapshot's fold
/// covers the change, so the fork is refused at the manifest that the
/// snapshot captures, and writes no snapshot record and no manifest of the
/// target.
#[tokio::test]
async fn a_fork_of_the_head_checks_rights_at_the_manifest_its_snapshot_captures() {
    let (directory, _writer, namespace) = create_namespace().await;
    let target = namespace_id("revoked-fork");
    let gate = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::manifest(&namespace),
        OperationSelector::PutCreateIfAbsent,
    ));
    let recording = Arc::new(RecordingStore::new(gate.clone(), KeyPredicate::any()));
    let forker = LoonFs::builder_with_store(
        recording.clone() as SharedObjectStore,
        loonfs::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("forker"))
    .build()
    .await
    .expect("forker")
    .with_actor(loonfs_test_support::test_actor());
    let root = forker
        .with_context(subject("prn_root").into())
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    commit_as(
        &forker,
        &namespace,
        subject("prn_root"),
        create_directory("/before"),
    )
    .await
    .expect("a commit for the parked fold");

    gate.block_next();
    let parked = tokio::spawn({
        let root = root.clone();
        async move { root.fold_wal().await }
    });
    bounded(Duration::from_secs(10), gate.wait_until_blocked())
        .await
        .expect("the fold is parked at its manifest put");
    recording.reset();
    let fork = tokio::spawn({
        let forker = forker.with_context(subject("prn_root").into());
        let (namespace, target) = (namespace.clone(), target.clone());
        async move { forker.fork_namespace(&namespace, &target).await }
    });
    let boundary = loonfs_objectstore::keys::boundary(&namespace);
    crate::common::wait_for_operation(&recording, |operation| {
        matches!(
            operation,
            RecordedOperation::Get { key, .. } | RecordedOperation::GetWithMetadata { key, .. }
                if *key == boundary
        )
    })
    .await;
    let replaced = commit_as(
        &forker,
        &namespace,
        subject("prn_root"),
        FilesystemOperation::UpdateAccess {
            path: AbsolutePath::root(),
            boundary: false,
            grants: AccessGrants::new(BTreeMap::from([(
                PrincipalId::parse("prn_new_root").expect("principal"),
                AccessRight::Admin.into(),
            )]))
            .expect("grants"),
            expected_inode_id: None,
            expected_access_revision_no: None,
        },
    )
    .await
    .expect("replace the administrator");
    gate.release();
    parked
        .await
        .expect("join the parked fold")
        .expect("the parked fold publishes");

    let refused = bounded(Duration::from_secs(10), fork)
        .await
        .expect("the fork settles")
        .expect("join the fork")
        .expect_err("the snapshot's manifest has the new administrator");
    assert_eq!(refused.code(), ErrorCode::Forbidden);
    let source = loonfs_core::test_support::namespace_store(
        recording.clone() as SharedObjectStore,
        &namespace,
    );
    let manifest = source
        .load_current_manifest()
        .await
        .expect("the current manifest");
    assert_eq!(
        manifest.payload().head_seq,
        replaced.committed_seq,
        "the snapshot's fold covers the change, so the refusal comes at the manifest it captures"
    );
    let store = LocalFsStore::new(directory.path()).expect("store");
    for prefix in [
        loonfs_objectstore::keys::snapshot_prefix(&namespace),
        loonfs_objectstore::keys::metadata_manifest_prefix(&target),
    ] {
        assert_eq!(
            loonfs_objectstore::ObjectStoreExtension::list_prefix(&store, &prefix)
                .await
                .expect("list"),
            Vec::<String>::new(),
            "the fork wrote nothing under {prefix}"
        );
    }
}
