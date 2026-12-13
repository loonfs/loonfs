//! Derived retirement deadlines and outstanding multipart uploads.

use super::*;
use crate::gc::families::CandidateFamily;
use crate::namespace::control::LoadedManifest;
use loonfs_types::format::control::ManifestBoundary;
use loonfs_types::options::CreateNamespaceOptions;

/// Returns the namespace's manifest boundary, or `None` when it has no
/// boundary object.
async fn boundary_of<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Option<ManifestBoundary> {
    crate::test_support::namespace_store(store, namespace_id)
        .load_boundary()
        .await
        .expect("boundary")
        .map(|loaded| loaded.state.boundary)
}

/// Returns the metadata that the namespace listing returns for a deleted
/// namespace.
async fn deleted_metadata<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Option<loonfs_types::NamespaceMetadata> {
    crate::test_support::namespace_store(store, namespace_id)
        .load_deleted_metadata()
        .await
        .expect("deleted metadata")
}

/// Returns the earliest provider timestamp among the objects that a
/// collection of a deleted namespace, whose current manifest is `tombstone`,
/// keeps only for their age: the manifests, data WAL objects and segments
/// under the namespace's prefix, without the tombstone, the segments that it
/// lists, and the fences. (A deleted namespace protects no data WAL object,
/// and a namespace without snapshots keeps no other manifest as a root.)
async fn oldest_unreferenced_candidate_at_ms<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    tombstone: &LoadedManifest,
) -> u64 {
    let referenced = crate::manifest::tests::segment_keys(tombstone);
    let entries: Vec<_> = store
        .list_entries_from_stream(
            &loonfs_objectstore::keys::namespace_prefix(namespace_id),
            None,
        )
        .collect()
        .await;
    entries
        .into_iter()
        .map(|entry| entry.expect("list namespace"))
        .filter(|entry| {
            entry.key != tombstone.object_key
                && !referenced.contains(&entry.key)
                && CandidateFamily::ALL
                    .into_iter()
                    .any(|family| family.recognizes(&entry.key) && !family.is_fence(entry))
        })
        .map(|entry| {
            entry
                .last_modified_at_ms
                .expect("local fs provides timestamps")
        })
        .min()
        .expect("the namespace has an unreferenced candidate")
}

#[tokio::test]
async fn deleted_namespace_uses_its_deletion_clock_without_publishing_a_manifest() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("retirement-clock").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (deadline, _, keys) = retired_content_namespace(&store, &namespace_id).await;
    let before = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("tombstone");
    let oldest_at_ms = oldest_unreferenced_candidate_at_ms(&store, &namespace_id, &before).await;
    store.reset();
    let waiting = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(deadline.now_ms - 1).clock())
        .await
        .expect("before deadline");
    assert_eq!(waiting.retires_at_ms, Some(1_000 + GC_GRACE_WINDOW_MS));
    assert_eq!(waiting.next_reclamation_at_ms, Some(deadline.now_ms));
    let reclaimed = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&deadline.clock())
        .await
        .expect("at deadline");
    // The provider's timestamps are later than the test's clock, so the
    // collection reports when the oldest object that it kept becomes old
    // enough, and no longer the deadline.
    assert_eq!(
        reclaimed.next_reclamation_at_ms,
        Some(oldest_at_ms + GC_GRACE_WINDOW_MS)
    );
    // A namespace created without a source has no fork snapshot, so its
    // retirement deletes only its member entry, and its content stays for the
    // pool's collection.
    assert_eq!(reclaimed.deleted_snapshots_by_owner, Default::default());
    assert_eq!(store.counts().deletes, 1);
    for key in &keys {
        assert!(store.head(key).await.expect("content").is_some());
    }
    // The retirement writes the boundary once, as retired, and the tombstone
    // stays.
    assert_eq!(store.counts().puts, 1);
    assert_eq!(
        boundary_of(&store, &namespace_id).await,
        Some(ManifestBoundary::Retired(Box::new(
            before
                .payload()
                .retired_namespace()
                .expect("inode count")
                .expect("a tombstone")
        )))
    );
    assert!(store
        .head(&before.object_key)
        .await
        .expect("tombstone")
        .is_some());
}

/// Checks that the retired boundary of a namespace with a retention window
/// and a committed file keeps the tombstone's fields, its activity and inode
/// count included, and that the deleted namespace's metadata is the same from
/// the tombstone and from the retired boundary. An active namespace has no
/// deleted metadata.
#[tokio::test]
async fn a_retired_boundary_keeps_the_tombstone_fields_of_a_namespace_with_a_window() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("retired-window").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    let created = fixture
        .create_with_options(&CreateNamespaceOptions {
            retention_window_ms: loonfs_types::RetentionWindow::new(2 * GC_GRACE_WINDOW_MS).ok(),
            ..CreateNamespaceOptions::default()
        })
        .await
        .expect("create");
    write_test_file(&fixture, "/kept.txt", "kept").await;
    fixture.folded_manifest().await.expect("fold");
    assert_eq!(deleted_metadata(&store, &namespace_id).await, None);
    let active = crate::test_support::namespace_store(&store, &namespace_id)
        .load_metadata()
        .await
        .expect("metadata");
    assert_eq!(active.retention_window_ms, Some(2 * GC_GRACE_WINDOW_MS));
    assert!(active.head_seq > created.head_seq);
    // The root and the file each have an inode row.
    assert_eq!(active.inode_count, 2);
    assert_eq!(active.activity.file_revisions, 1);
    assert_eq!(active.activity.content_bytes, 5);

    fixture
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");
    let tombstone = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("tombstone");
    let retired = tombstone
        .payload()
        .retired_namespace()
        .expect("inode count")
        .expect("a tombstone");
    assert_eq!(
        (retired.activity.into(), retired.inode_count),
        (active.activity, active.inode_count)
    );
    let from_tombstone = deleted_metadata(&store, &namespace_id)
        .await
        .expect("the tombstone's metadata");
    assert_eq!(
        from_tombstone,
        loonfs_types::NamespaceMetadata {
            deleted_at_ms: Some(retired.deleted_at_ms),
            ..active
        }
    );

    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&setup.clock())
        .await
        .expect("wait for the deadline");
    let deadline = context(report.retires_at_ms.expect("deadline"));
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&deadline.clock())
        .await
        .expect("retire");
    assert_eq!(
        boundary_of(&store, &namespace_id).await,
        Some(ManifestBoundary::Retired(Box::new(retired)))
    );
    assert_eq!(
        deleted_metadata(&store, &namespace_id).await,
        Some(from_tombstone)
    );
}

#[tokio::test]
async fn retired_fork_reclaims_without_reading_inherited_segments() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let source = NamespaceId::parse("source").expect("namespace");
    let target = NamespaceId::parse("target").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&inner, &source, &setup);
    fixture.create().await.expect("bootstrap source");
    let source_content = publish_owned_content(&inner, &source, 2).await;
    let pool_id = crate::test_support::load_pool_id(&inner, &source).await;
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&target)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork target");
    write_test_file(
        &crate::test_support::NamespaceFixture::new(&inner, &target, &setup),
        "/owned.txt",
        "target-write",
    )
    .await;
    let live_context = crate::test_support::manifest_context(&inner, &target).await;
    let upload = crate::test_support::NamespaceFixture::new(&inner, &target, &setup)
        .engine()
        .begin_upload(&live_context, &loonfs_test_support::test_actor())
        .await
        .expect("open upload");
    crate::test_support::NamespaceFixture::new(&inner, &target, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&inner, &target),
            Default::default(),
        )
        .await
        .expect("delete target");
    let tombstone = crate::test_support::namespace_store(&inner, &target)
        .load_current_manifest()
        .await
        .expect("target tombstone");
    let payload = tombstone.payload();
    let retired = payload
        .retired_namespace()
        .expect("inode count")
        .expect("a tombstone");
    assert!(retired.fork_basis.is_some());
    // The fork's write is its own activity, and its inode rows include the
    // source's rows that the fork lists.
    assert_eq!(retired.activity.file_revisions.get(), 1);
    assert!(retired.inode_count > 0);
    let from_tombstone = deleted_metadata(&inner, &target)
        .await
        .expect("the tombstone's metadata");
    assert!(from_tombstone.fork_basis.is_some());
    let source_snapshot = &payload
        .fork_basis
        .as_ref()
        .expect("fork basis")
        .source_snapshot_id;
    let source_segments = payload
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| segment.owner_namespace_id == source)
        .map(loonfs_objectstore::keys::metadata_segment_object_key)
        .collect::<Vec<_>>();
    assert!(!source_segments.is_empty());
    let store = RecordingStore::new(
        inner,
        KeyPredicate::new(|key| {
            key.starts_with("namespaces/source/segments/") || key.starts_with("pools/")
        }),
    );
    let first = crate::test_support::namespace_store(&store, &target)
        .gc(&context(setup.now_ms + GC_GRACE_WINDOW_MS).clock())
        .await
        .expect("release fork snapshot with retained session");
    // A fork's retirement deletes its two fork snapshots and its member
    // entry, and makes no other request under its pool's prefix.
    assert_eq!(first.deleted_snapshots_by_owner.fork, 2);
    assert_eq!(
        store.take(),
        [loonfs_test_support::stores::RecordedOperation::Delete {
            key: loonfs_objectstore::keys::pool_member(&pool_id, &target)
        }]
    );
    // The retired boundary keeps the tombstone's fields, fork basis included,
    // and the deleted metadata is the same as the tombstone's.
    assert_eq!(
        boundary_of(store.inner(), &target).await,
        Some(ManifestBoundary::Retired(Box::new(retired)))
    );
    assert_eq!(
        deleted_metadata(store.inner(), &target).await,
        Some(from_tombstone)
    );
    assert!(!snapshot_record_exists(&store, &source, source_snapshot).await);
    assert!(read_upload_session(&store, &pool_id, &upload.upload_id)
        .await
        .is_some());
    for key in source_content.iter().chain(&source_segments) {
        assert!(store
            .inner()
            .head(key)
            .await
            .expect("source object")
            .is_some());
    }
    for key in source_segments {
        store
            .inner()
            .delete(&key)
            .await
            .expect("collect source segment");
    }
    store.reset();
    let expired_at_ms = setup.now_ms + UPLOAD_SESSION_LEASE_MS + GC_GRACE_WINDOW_MS;
    let repeated = crate::test_support::namespace_store(&store, &target)
        .gc(&context(expired_at_ms).clock())
        .await
        .expect("repeat retirement after source collection");
    assert_eq!(repeated.deleted_snapshots_by_owner.fork, 0);
    assert!(store
        .snapshot()
        .iter()
        .all(|operation| { !operation.key().starts_with("namespaces/source/") }));
    // The pool's collection, not the fork's, collects the fork's session.
    assert!(read_upload_session(&store, &pool_id, &upload.upload_id)
        .await
        .is_some());
}

#[tokio::test]
async fn open_direct_upload_outlives_retirement_and_still_gets_provider_cleanup() {
    use crate::limits::DIRECT_TRANSFER_URL_TTL_MS;
    use loonfs_test_support::{clock::ManualClock, stores::FakeMultipartStore};

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("retired-multipart").expect("namespace");
    let inner = FakeMultipartStore::new(LocalFsStore::new(directory.path()).expect("store"));
    let clock = ManualClock::new(1_000);
    let setup = context(clock.now_ms());
    crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");
    let live_context = crate::test_support::manifest_context(&inner, &namespace_id).await;
    let upload = crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup)
        .engine()
        .begin_direct_multipart_upload_target(
            &live_context,
            &loonfs_test_support::test_actor(),
            Default::default(),
        )
        .await
        .expect("open multipart upload");
    let targets = crate::test_support::NamespaceFixture::new(
        &inner,
        &namespace_id,
        &crate::test_support::writer_at("test-writer", clock.now_ms()),
    )
    .engine()
    .direct_multipart_part_targets(
        &live_context,
        &upload.session.upload_id,
        &[loonfs_types::UploadPartChecksumClaim {
            part_number: 1,
            checksum: loonfs_types::Checksum::crc64nvme(b"part"),
        }],
        &loonfs_test_support::test_actor(),
    )
    .await
    .expect("prepare capability");
    let expires_at_ms = clock.now_ms() + DIRECT_TRANSFER_URL_TTL_MS;
    let pool_id = crate::test_support::load_pool_id(&inner, &namespace_id).await;
    let store = RecordingStore::new(
        inner,
        KeyPredicate::prefix(loonfs_objectstore::keys::content_prefix(&pool_id)),
    );
    clock.advance_ms(1);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(clock.now_ms()))
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");
    store
        .inner()
        .upload_part(&targets.provider_upload_id, 1, b"part")
        .expect("issued capability still writes after deletion");
    let collect_pool = |now_ms: u64| {
        let pool = crate::test_support::pool_store(&store, &pool_id);
        async move {
            pool.gc(None, &context(now_ms).clock())
                .await
                .expect("pool collection")
        }
    };
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(clock.now_ms()).clock())
        .await
        .expect("retire");
    let deadline = report.retires_at_ms.expect("deadline");
    assert_eq!(deadline, clock.now_ms() + GC_GRACE_WINDOW_MS);
    assert!(deadline > expires_at_ms);
    clock.advance_ms(deadline - clock.now_ms() - 1);
    let before = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(clock.now_ms()).clock())
        .await
        .expect("before deadline");
    assert_eq!(before.next_reclamation_at_ms, Some(deadline));
    // The namespace's collections list nothing under the pool's prefix. The
    // pool's collection lists the content prefix once, and the deleted first
    // member's tombstone keeps it from deleting anything.
    assert_eq!(store.counts().lists, 0);
    collect_pool(clock.now_ms()).await;
    assert_eq!(store.counts().lists, 1);
    assert_eq!(store.counts().deletes, 0);
    clock.advance_ms(1);
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(clock.now_ms()).clock())
        .await
        .expect("retirement");
    collect_pool(clock.now_ms()).await;
    assert_eq!(store.counts().lists, 2);
    assert_eq!(store.inner().open_uploads(), 1);
    assert_eq!(store.inner().aborts(), 0);
    let open_session = read_upload_session(&store, &pool_id, &upload.session.upload_id)
        .await
        .expect("open session");
    assert_eq!(open_session.outcome, None);
    clock.advance_ms(setup.now_ms + UPLOAD_SESSION_LEASE_MS + GC_GRACE_WINDOW_MS - clock.now_ms());
    collect_pool(clock.now_ms()).await;
    assert_eq!(store.inner().aborts(), 1);
    assert_eq!(store.inner().open_uploads(), 0);
    clock.advance_ms(GC_GRACE_WINDOW_MS);
    let reaped = collect_pool(clock.now_ms()).await;
    assert_eq!(reaped.deleted.upload_sessions, 1);
    assert_eq!(store.inner().aborts(), 2);
    assert!(
        read_upload_session(&store, &pool_id, &upload.session.upload_id)
            .await
            .is_none()
    );
}

/// A key under a deleted fork's snapshots prefix that isn't a snapshot record is
/// kept, is reported as unrecognized, and keeps the fork from retirement.
#[tokio::test]
async fn an_unrecognized_snapshot_key_is_kept_and_blocks_retirement() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let source = NamespaceId::parse("source").expect("namespace");
    let target = NamespaceId::parse("target").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
    fixture.create().await.expect("bootstrap source");
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&target)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork target");
    crate::test_support::NamespaceFixture::new(&store, &target, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &target),
            Default::default(),
        )
        .await
        .expect("delete target");
    let unrecognized = format!("{}notes.txt", snapshot_prefix(&target));
    store
        .put_if_absent(&unrecognized, Bytes::from_static(b"foreign key"))
        .await
        .expect("unrecognized key");
    let retirement = context(setup.now_ms + GC_GRACE_WINDOW_MS);
    let listed_bytes = core_listed_bytes(&store, &target).await;
    let kept = crate::test_support::namespace_store(&store, &target)
        .gc(&retirement.clock())
        .await
        .expect("kept collection");
    assert_eq!(kept.retained.unrecognized_key, 1);
    assert_eq!(kept.listed_bytes, listed_bytes);
    assert_eq!(kept.deleted_snapshots_by_owner.fork, 0);
    assert!(store.head(&unrecognized).await.expect("head").is_some());
    store.delete(&unrecognized).await.expect("remove the key");
    let retired = crate::test_support::namespace_store(&store, &target)
        .gc(&retirement.clock())
        .await
        .expect("retirement");
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
}
