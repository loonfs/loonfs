//! Behavior tests for namespace GC.

use crate::commit::engine::{CommitCandidate, NamespaceCommitEngine};
use crate::error::CoreError;
use crate::in_flight::{STORE_READS_IN_FLIGHT, STORE_WRITES_IN_FLIGHT};
use crate::limits::{COMPLETED_CONTENT_GRACE_MS, GC_GRACE_WINDOW_MS, UPLOAD_SESSION_LEASE_MS};
use crate::manifest::tests::{compact_a_family_group, create_snapshot, write_test_file, writer_at};
use crate::path::write::{CommitIntent, FilesystemOperation};
use crate::test_support::WriterAt;
use crate::upload::records::UploadSessionState;
use futures::StreamExt;
use loonfs_objectstore::keys::{
    metadata_manifest_object, metadata_manifest_prefix, metadata_segment, metadata_segment_prefix,
    snapshot_prefix, wal_prefix,
};
use loonfs_objectstore::ObjectStore;
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_test_support::clock::ManualClock;
use loonfs_types::format::control::{
    decode_control_object, ControlObjectKind, ManifestBoundary, SnapshotOwner, SnapshotPayload,
    UploadOutcome, UploadOutcomePayload,
};
use loonfs_types::format::wal::WalObjectBody;
use loonfs_types::RetentionTarget;
use loonfs_types::{ContentRef, ManifestNo, NamespaceId, SnapshotId, UploadId};
use loonfs_types::{GcResponse, PoolGcResponse, PoolId};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

use bytes::Bytes;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::PutMode;
use loonfs_test_support::ids::numbered_content_id;
use loonfs_test_support::stores::{
    replace_object, BlockingStore, ConcurrencyWatchStore, FailStore, InjectedError, KeyPredicate,
    MetadataMapStore, OperationContext, OperationKind, OperationSelector, RecordingStore,
};
use loonfs_types::options::AttributeInclusion;
use loonfs_types::options::DeleteNamespaceOptions;
use std::assert_matches;
use tempfile::tempdir;

mod boundary;
mod build_results;
mod cached_manifests;
mod concurrent_retirement;
mod extension_segments;
mod fork_chain;
mod initializing;
mod listings;
mod many_snapshots;
mod member_entries;
mod one_read_at_a_time;
mod pool_content;
mod pool_members;
mod pool_uploads;
mod replaced_manifests;
mod retirement;
mod session_cache;
mod shared_bases;
mod upload_records;

fn context(now_ms: u64) -> WriterAt {
    writer_at("gc-test", now_ms)
}

async fn snapshot_record_exists<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    snapshot_id: &SnapshotId,
) -> bool {
    crate::test_support::namespace_store(store, namespace_id)
        .load_snapshot_record(snapshot_id)
        .await
        .expect("read snapshot")
        .is_some()
}

/// Derives "now" from durable object ages so the tests never touch a
/// wall clock: `offset_ms` past the newest object under the namespace.
async fn now_after_newest_object<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    offset_ms: u64,
) -> u64 {
    // Every pool's objects count, so the helper doesn't read a manifest that
    // a test may have corrupted.
    let mut keys = store
        .list_prefix(&loonfs_objectstore::keys::namespace_prefix(namespace_id))
        .await
        .expect("list namespace");
    keys.extend(store.list_prefix("pools/").await.expect("list pools"));
    let mut newest = 0;
    for key in keys {
        let modified = store
            .head(&key)
            .await
            .expect("head object")
            .expect("object exists")
            .last_modified_at_ms
            .expect("local fs provides timestamps");
        newest = newest.max(modified);
    }
    assert!(newest > 0, "namespace tree must not be empty");
    newest + offset_ms
}

/// Sums the listed sizes of the objects under the namespace prefix that a
/// collection lists: every object except the manifest boundary and extension objects.
async fn core_listed_bytes<S: ObjectStore + ?Sized>(store: &S, namespace_id: &NamespaceId) -> u64 {
    use futures::{future, TryStreamExt};
    let prefix = loonfs_objectstore::keys::namespace_prefix(namespace_id);
    let extensions = format!("{prefix}extensions/");
    let boundary = loonfs_objectstore::keys::boundary(namespace_id);
    store
        .list_entries_from_stream(&prefix, None)
        .try_filter(|entry| {
            future::ready(entry.key != boundary && !entry.key.starts_with(&extensions))
        })
        .try_fold(0, |total, entry| future::ok(total + entry.size_bytes))
        .await
        .expect("list namespace")
}

/// Sums the listed sizes of the objects under the pool prefix, which a pool's
/// collection lists, member entries included.
async fn pool_listed_bytes<S: ObjectStore + ?Sized>(store: &S, pool_id: &PoolId) -> u64 {
    use futures::{future, TryStreamExt};
    store
        .list_entries_from_stream(&loonfs_objectstore::keys::pool_prefix(pool_id), None)
        .try_fold(0, |total, entry| future::ok(total + entry.size_bytes))
        .await
        .expect("list pool")
}

/// Runs one collection of `pool_id` at the time of `context`.
async fn collect_pool<S: ObjectStore>(
    store: S,
    pool_id: &PoolId,
    context: &WriterAt,
) -> PoolGcResponse {
    crate::test_support::pool_store(store, pool_id)
        .gc(None, &context.clock())
        .await
        .expect("pool collection")
}

/// Runs one collection of `namespace_id` at the time of `context`.
async fn collect<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> GcResponse {
    crate::test_support::namespace_store(store, namespace_id)
        .gc(&context.clock())
        .await
        .expect("collection")
}

/// Returns a fixture of `namespace_id` whose writer is `setup`'s, and whose
/// wall clock is the returned clock, which starts at `setup`'s time, so a test
/// advances the floor through the writer session that committed, as a
/// runtime's retention tests do.
fn adjustable_fixture<S: ObjectStore + Clone>(
    store: S,
    namespace_id: &NamespaceId,
    setup: &WriterAt,
) -> (crate::test_support::NamespaceFixture<S>, Arc<ManualClock>) {
    let clock = Arc::new(ManualClock::new(setup.now_ms));
    let fixture = crate::test_support::NamespaceFixture::writer(
        crate::test_support::namespace_store_with_wall_clock(store, namespace_id, clock.clone()),
        setup.writer_id.clone(),
    );
    (fixture, clock)
}

/// Moves `clock`, the wall clock of `fixture`, one grace window on, and
/// advances the retention floor to the head through `fixture`'s writer
/// session.
async fn advance_floor_past<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
    clock: &ManualClock,
) {
    clock.advance_ms(crate::limits::GC_GRACE_WINDOW_MS);
    fixture
        .advance_retention_floor(RetentionTarget::Head {})
        .await
        .expect("advance floor");
}

async fn stat_root<S: ObjectStore>(store: &S, namespace_id: &NamespaceId) {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("load latest view")
        .resolve_path(
            "/",
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("resolve root");
}

async fn stage_upload<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> (UploadId, ContentRef) {
    let live_context = crate::test_support::manifest_context(store, namespace_id).await;
    let begin = crate::test_support::NamespaceFixture::new(store, namespace_id, context)
        .engine()
        .begin_upload(&live_context, &loonfs_test_support::test_actor())
        .await
        .expect("begin upload");
    let staged = crate::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &crate::test_support::writer_at("test-writer", context.now_ms),
    )
    .engine()
    .upload_content(
        &live_context,
        &begin.upload_id,
        b"racing upload\n",
        &loonfs_test_support::test_actor(),
    )
    .await
    .expect("stage upload");
    (
        begin.upload_id.clone(),
        staged.content_ref().expect("staged content").clone(),
    )
}

/// Reads an upload session's records under the prefix of `pool_id`, or
/// returns `None` once its session record is gone. The records are read
/// without the namespace's manifest, which a retired namespace doesn't have.
async fn read_upload_session<S: ObjectStore + ?Sized>(
    store: &S,
    pool_id: &PoolId,
    upload_id: &UploadId,
) -> Option<UploadSessionState> {
    let outcome = crate::upload::records::load_upload_outcome(store, pool_id, upload_id)
        .await
        .expect("read upload outcome")
        .map(|record| record.outcome);
    let session = crate::upload::records::load_upload_session_record(store, pool_id, upload_id)
        .await
        .expect("read upload session")?;
    Some(UploadSessionState { session, outcome })
}

/// Checks that a deleted namespace keeps its tombstone and segments until its
/// retirement, and that after the retirement a collection past the grace
/// window empties the prefix except the boundary and an unrecognized key,
/// and a later collection deletes an object written late under the prefix
/// once that object is older than the grace window.
#[tokio::test]
async fn a_retired_namespace_keeps_its_boundary_fences_and_unrecognized_keys() {
    let temp_dir = tempdir().expect("tempdir");
    let store = RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let (fixture, clock) = adjustable_fixture(&store, &namespace_id, &setup);
    let pool_id = fixture.create().await.expect("bootstrap").pool_id;
    let mut content_keys = publish_owned_content(&store, &namespace_id, 2).await;
    content_keys.sort();
    let unreferenced_key =
        loonfs_objectstore::keys::content_blob(&pool_id, &numbered_content_id(3));
    store
        .put_if_absent(&unreferenced_key, Bytes::from_static(b"unreferenced"))
        .await
        .expect("unreferenced object");
    create_snapshot(&fixture).await.expect("user snapshot");
    advance_floor_past(&fixture, &clock).await;
    fixture
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete namespace");
    // The WAL objects that no collection deletes: the fences of the writer
    // sessions.
    let commit_keys = crate::test_support::commit_wal_keys(&store, &namespace_id).await;
    let kept_wal = store
        .list_prefix(&wal_prefix(&namespace_id))
        .await
        .expect("list the WAL")
        .into_iter()
        .filter(|key| !commit_keys.contains(key))
        .collect::<BTreeSet<_>>();
    for key in &kept_wal {
        let bytes = store
            .get(key, None)
            .await
            .expect("get a WAL object")
            .expect("WAL object");
        let payload = loonfs_types::format::wal::decode_wal_object_envelope_zstd(&bytes)
            .expect("decode a WAL object")
            .into_payload();
        assert_eq!(payload.body, WalObjectBody::Fence, "{key} is a fence");
    }
    assert!(kept_wal.len() > 1, "{kept_wal:?}");

    let final_activity = crate::test_support::namespace_store(&store, &namespace_id)
        .load_statistics()
        .await
        .expect("final statistics")
        .activity;
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    // The pool of a deleted member that a snapshot keeps from retirement
    // still sweeps the content that no view refers to.
    assert_eq!(
        collect_pool(&store, &pool_id, &aged)
            .await
            .deleted
            .content_objects,
        1
    );
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("collection");
    // The deleted namespace's collection deletes the commit objects and
    // keeps the fences.
    assert_eq!(report.deleted.wal_objects, commit_keys.len() as u64);
    assert_eq!(report.retained.fences, kept_wal.len() as u64);
    assert_eq!(report.deleted.metadata_segments, 0);
    assert!(report.deleted.manifests > 0);
    assert_eq!(report.deleted_snapshots_by_owner.user, 1);
    assert!(store
        .head(&unreferenced_key)
        .await
        .expect("unreferenced object")
        .is_none());
    let reaped = context(aged.now_ms + GC_GRACE_WINDOW_MS);
    store.reset();
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&reaped.clock())
        .await
        .expect("collection after the grace window");
    assert_eq!(
        report.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );
    assert_eq!(report.deleted.metadata_segments, 0);
    assert!(report.deleted.manifests >= 1);
    // The retired member leaves the pool without members, so the pool's
    // collection deletes the aged content.
    assert_eq!(
        collect_pool(&store, &pool_id, &reaped)
            .await
            .deleted
            .content_objects,
        content_keys.len() as u64
    );
    let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    let mut deleted_content = store
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            loonfs_test_support::stores::RecordedOperation::Delete { key, .. }
                if key.starts_with(&content_prefix) =>
            {
                Some(key)
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    deleted_content.sort();
    assert_eq!(deleted_content, content_keys);
    for key in &content_keys {
        assert!(store.head(key).await.expect("reclaimed content").is_none());
    }

    assert!(crate::test_support::commit_wal_keys(&store, &namespace_id)
        .await
        .is_empty());
    assert!(store
        .list_prefix(&snapshot_prefix(&namespace_id))
        .await
        .expect("list")
        .is_empty());
    // The retirement raised the boundary to retired and left the tombstone,
    // which is still younger than the grace window, as it was.
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    assert_matches!(
        namespace
            .load_boundary()
            .await
            .expect("boundary")
            .map(|loaded| loaded.state.boundary),
        Some(ManifestBoundary::Retired(_))
    );
    let manifests = store
        .list_prefix(&metadata_manifest_prefix(&namespace_id))
        .await
        .expect("manifests");
    let [tombstone_key] = manifests.as_slice() else {
        panic!("one tombstone: {manifests:?}");
    };
    let tombstone = namespace
        .load_manifest_by_no(
            loonfs_objectstore::layout::manifest_no_of(tombstone_key).expect("manifest number"),
        )
        .await
        .expect("load the tombstone")
        .expect("tombstone");
    assert!(tombstone.payload().status.is_deleted());
    assert_eq!(tombstone.payload().activity, final_activity);
    assert!(!store
        .list_prefix(&metadata_segment_prefix(&namespace_id))
        .await
        .expect("segments")
        .is_empty());

    let unrecognized = format!("{}notes.txt", metadata_manifest_prefix(&namespace_id));
    store
        .put_if_absent(&unrecognized, Bytes::from_static(b"foreign key"))
        .await
        .expect("unrecognized key");
    let again =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &again).await;
    assert_eq!(report.deleted.manifests, 1);
    assert!(report.deleted.metadata_segments > 0);
    assert_eq!(report.retained.unrecognized_key, 1);
    assert_eq!(report.retained.fences, kept_wal.len() as u64);
    assert_eq!(report.retires_at_ms, None);
    // Retirement deleted the member entry and the pool's collection deleted
    // the content, so nothing is under the pool's prefix.
    assert_matches!(
        crate::test_support::pool_store(&store, &pool_id)
            .gc(None, &again.clock())
            .await,
        Err(CoreError::PoolNotFound { .. })
    );
    let mut remaining = BTreeSet::from([
        loonfs_objectstore::keys::boundary(&namespace_id),
        unrecognized,
    ]);
    remaining.extend(kept_wal);
    let keys = || async {
        store
            .list_prefix(&loonfs_objectstore::keys::namespace_prefix(&namespace_id))
            .await
            .expect("list the prefix")
            .into_iter()
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(keys().await, remaining);

    let late = metadata_manifest_object(&namespace_id, &ManifestNo(1_000));
    store
        .put_if_absent(&late, Bytes::from_static(b"late"))
        .await
        .expect("late write");
    // The late object's age is one millisecond short of the grace window.
    let within_window =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS - 1).await);
    let young = collect(&store, &namespace_id, &within_window).await;
    assert_eq!(young.deleted.manifests, 0);
    assert_eq!(young.retained.within_grace_window, 1);
    // The late object's provider age reaches the grace window one
    // millisecond later, and a collection at that time deletes it.
    let reclaimable_at_ms = within_window.now_ms + 1;
    assert_eq!(young.next_reclamation_at_ms, Some(reclaimable_at_ms));
    let reclaimed = collect(&store, &namespace_id, &context(reclaimable_at_ms)).await;
    assert_eq!(reclaimed.deleted.manifests, 1);
    assert_eq!(reclaimed.next_reclamation_at_ms, None);
    assert_eq!(keys().await, remaining);
}

#[tokio::test]
async fn fork_protected_bases_survive_source_deletion_until_the_target_dies() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let source = NamespaceId::parse("source").expect("namespace id");
    let clone = NamespaceId::parse("clone").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/shared.txt", "gc-shared").await;
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&clone)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork");
    fixture
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &source),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete source");

    // The deleted source keeps exactly what the living clone needs.
    let fork_record = read_fork_record(&store, &source).await;
    let basis_key = metadata_manifest_object(&source, &fork_record.snapshot_id.manifest_no());
    let aged = context(now_after_newest_object(&store, &source, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &source, &aged).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 0);
    assert!(
        store.head(&basis_key).await.expect("head basis").is_some(),
        "fork basis must survive while the clone lives"
    );
    assert!(report.deleted.wal_objects > 0);
    let namespace = crate::test_support::namespace_store(&store, &clone);
    let clone_view = namespace
        .load_current_metadata_view()
        .await
        .expect("load clone view");
    let bytes = clone_view
        .read_file_bytes(
            "/docs/shared.txt",
            None,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("clone reads after source collection");
    assert_eq!(bytes.bytes, b"body\n");

    crate::test_support::NamespaceFixture::new(&store, &clone, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &clone),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete clone");
    let retired = collect(&store, &clone, &aged).await;
    let deadline = retired.retires_at_ms.expect("clone retired");

    let aged = context(deadline);
    collect(&store, &clone, &aged).await;
    assert!(!snapshot_record_exists(&store, &source, &fork_record.snapshot_id).await);

    let again = context(now_after_newest_object(&store, &source, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &source, &again).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 0);
    assert_eq!(report.deleted.manifests, 1);
    assert!(store
        .head(&basis_key)
        .await
        .expect("basis after release")
        .is_none());
}

/// Completes a staged session against the content it staged.
async fn complete_staged_upload<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    upload_id: &UploadId,
    context: &WriterAt,
) {
    let live_context = crate::test_support::manifest_context(store, namespace_id).await;
    crate::test_support::NamespaceFixture::new(store, namespace_id, context)
        .engine()
        .complete_upload(
            &live_context,
            upload_id,
            loonfs_types::CompleteUploadBody::ServiceProxied {},
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("complete upload");
}

/// Completes an upload and returns the state needed by content GC tests.
async fn complete_upload_for_gc<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    bytes: &[u8],
    context: &WriterAt,
) -> (UploadId, ContentRef) {
    let live_context = crate::test_support::manifest_context(store, namespace_id).await;
    let begin = crate::test_support::NamespaceFixture::new(store, namespace_id, context)
        .engine()
        .begin_upload(&live_context, &loonfs_test_support::test_actor())
        .await
        .expect("begin upload");
    let staged = crate::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &crate::test_support::writer_at("test-writer", context.now_ms),
    )
    .engine()
    .upload_content(
        &live_context,
        &begin.upload_id,
        bytes,
        &loonfs_test_support::test_actor(),
    )
    .await
    .expect("stage upload");
    complete_staged_upload(store, namespace_id, &begin.upload_id, context).await;
    (
        begin.upload_id.clone(),
        staged.content_ref().expect("staged content").clone(),
    )
}

/// Stages `bytes` as a content object and publishes it at `path`, replacing
/// any file there.
async fn put_file_content<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    path: &str,
    bytes: &[u8],
) -> ContentRef {
    put_file_content_with_id(
        store,
        namespace_id,
        path,
        bytes,
        loonfs_types::ContentId::generate(),
    )
    .await
}

async fn put_file_content_with_id<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    path: &str,
    bytes: &[u8],
    content_id: loonfs_types::ContentId,
) -> ContentRef {
    let live_context = crate::test_support::namespace_store(store, namespace_id)
        .load_manifest_context()
        .await
        .expect("read context");
    let stored = crate::storage::content_staging::stage_bytes_under_content_id(
        store,
        &live_context.read_basis().head().pool_id,
        content_id,
        bytes,
        crate::storage::content_staging::ContentKeyOwner::FreshIdentity,
    )
    .await
    .expect("content");
    let content_ref = stored.content_ref().clone();
    NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, namespace_id),
        context(1_000).writer_id.clone(),
    )
    .publish_batch_alone(
        vec![CommitCandidate::prepared(
            CommitIntent::single(
                loonfs_types::CommitId::generate(),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::PutFile {
                    path: loonfs_types::AbsolutePath::parse(path).expect("path"),
                    content: loonfs_types::FileContent::Ref(content_ref.clone()),
                    behavior: loonfs_types::DestinationBehavior::Replace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            ),
            vec![crate::storage::content::prepare_stored_content(
                &live_context,
                stored,
            )],
        )],
        &context(1_000).clock(),
    )
    .await
    .results
    .pop()
    .expect("one result")
    .expect("published");
    content_ref
}

/// Returns the bytes that [`publish_inline`] writes in `namespace_id`: the
/// namespace's name, repeated past the default inline threshold, so that a
/// fold writes them to a span object, which these tests collect.
fn inline_bytes(namespace_id: &NamespaceId) -> Vec<u8> {
    let name = namespace_id.as_str().as_bytes();
    name.repeat(crate::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES / name.len() + 1)
}

/// Publishes `/owned-{index}` with its bytes inline in the WAL and returns
/// the content ID of its chain, whose span objects a fold or a direct
/// download writes.
async fn publish_inline(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    index: usize,
    setup: &WriterAt,
) -> loonfs_types::ContentId {
    let value = crate::storage::inline_content::InlineContent::new(
        loonfs_types::ContentId::generate(),
        Bytes::from(inline_bytes(namespace_id)),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let request = CommitIntent::single(
        loonfs_types::CommitId::parse(format!("write-{index}")).expect("commit"),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: loonfs_types::AbsolutePath::parse(format!("/owned-{index}")).expect("path"),
            content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
            behavior: loonfs_types::DestinationBehavior::NoReplace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    );
    let candidate = CommitCandidate::with_inline_content(request, Vec::new(), vec![value]);
    let commit = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(store, namespace_id),
        setup.writer_id.clone(),
    )
    .publish_batch_alone([candidate], &setup.clock())
    .await
    .results
    .pop()
    .expect("result")
    .expect("publish inline")
    .into_commit();
    match &commit.events[..] {
        [loonfs_types::FilesystemEvent::FileCreated { content_ref, .. }] => {
            content_ref.content_id.clone()
        }
        events => panic!("expected one created file, got {events:?}"),
    }
}

#[tokio::test]
async fn gc_retains_everything_inside_the_grace_window() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let (fixture, clock) = adjustable_fixture(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    create_snapshot(&fixture).await.expect("snapshot");
    advance_floor_past(&fixture, &clock).await;

    let orphan = metadata_segment(&namespace_id, &loonfs_types::MetadataSegmentId::generate());
    store
        .put_if_absent(&orphan, Bytes::from_static(b"unused"))
        .await
        .expect("young orphan");
    let young = context(now_after_newest_object(&store, &namespace_id, 0).await);
    let listed_bytes = core_listed_bytes(&store, &namespace_id).await;
    let report = collect(&store, &namespace_id, &young).await;

    assert_eq!(report.deleted.wal_objects, 0);
    assert_eq!(report.deleted.metadata_segments, 0);
    assert_eq!(report.deleted.manifests, 0);
    assert_eq!(report.listed_bytes, listed_bytes);
    assert!(report.retained.total() > 0);
    // Everything unreachable here is simply young, and the collection says so
    // rather than leaving the operator to guess between age and reachability.
    assert!(report.retained.within_grace_window > 0);
    assert_eq!(report.retained.no_provider_timestamp, 0);
    stat_root(&store, &namespace_id).await;
}

#[tokio::test]
async fn published_compaction_segments_are_referenced_and_kept() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    for index in 0..4 {
        write_test_file(
            &fixture,
            &format!("/docs/{index}.txt"),
            &format!("gc-body-{index}"),
        )
        .await;
        // Folds rather than creating snapshots: a snapshot keeps the manifest it
        // published, and a snapshot's manifest protects its segments forever, which
        // would leave this collection nothing to reap and nothing to prove.
        fixture.folded_manifest().await.expect("fold wal");
    }
    let staged = compact_a_family_group(&store, &namespace_id).await;

    // Far past every window this collector knows, including the staging one.
    let long_after =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS * 4).await);
    let report = collect(&store, &namespace_id, &long_after).await;
    assert!(
        report.deleted.metadata_segments > 0,
        "the collection must have reaped the runs the job replaced, or it proves nothing"
    );
    for key in &staged {
        assert!(
            store
                .head(key)
                .await
                .expect("head a output segment")
                .is_some(),
            "a published job's segment must survive every window"
        );
    }
}

#[tokio::test]
async fn a_publication_during_a_collection_never_costs_the_job_its_segments() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let seed = LocalFsStore::new(temp_dir.path()).expect("store");
    let fixture = crate::test_support::NamespaceFixture::new(&seed, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    for index in 0..4 {
        write_test_file(
            &fixture,
            &format!("/docs/{index}.txt"),
            &format!("gc-body-{index}"),
        )
        .await;
        fixture.folded_manifest().await.expect("fold wal");
    }
    // One clock for the job and the collection: the job stamps its lease at the same
    // instant the collection reads it by, which is what a running job's lease looks
    // like to a collector.
    let collection_clock =
        context(now_after_newest_object(&seed, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let (policy, spec) =
        crate::manifest::tests::plan_a_family_group_compaction(&seed, &namespace_id).await;

    // The collection parks at its first listing, which is after it has collected the
    // roots and long before it reaches the compaction prefix. Everything the
    // job does happens in that gap, on a store the gate does not hold.
    let gated = BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::List,
    );
    gated.block_next();
    let namespace = crate::test_support::namespace_store(&gated, &namespace_id);
    let clock = collection_clock.clock();
    let (report, staged) = tokio::join!(namespace.gc(&clock), async {
        gated.wait_until_blocked().await;
        crate::manifest::tests::publish_planned_compaction(&seed, &namespace_id, policy, &spec)
            .await;
        let staged =
            crate::manifest::tests::segment_keys_of_the_current_manifest(&seed, &namespace_id)
                .await;
        gated.release();
        staged
    });
    report.expect("the collection must finish");

    for key in &staged {
        assert!(
            seed.head(key)
                .await
                .expect("head a output segment")
                .is_some(),
            "a segment the manifest names must survive a collection whose live set predates it"
        );
    }
}

#[tokio::test]
async fn a_collection_names_a_snapshot_it_could_not_advance() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    create_snapshot(&fixture).await.expect("snapshot");

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS * 2).await);
    let report = collect(&store, &namespace_id, &aged).await;

    assert_eq!(
        report.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );
    assert_eq!(report.retained.snapshot_not_deletable, 1);
}

#[tokio::test]
async fn gc_never_deletes_the_live_replay_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let (fixture, clock) = adjustable_fixture(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    write_test_file(&fixture, "/docs/before-floor.txt", "before-floor").await;
    create_snapshot(&fixture).await.expect("snapshot");
    advance_floor_past(&fixture, &clock).await;
    // A commit past the floor: its WAL object is the live replay gap.
    write_test_file(&fixture, "/docs/two.txt", "gc-two").await;

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;

    // The two folded commit objects go. The fence of the writer's one
    // session stays.
    assert_eq!(report.deleted.wal_objects, 2);
    assert_eq!(report.retained.fences, 1);
    // Latest reads replay the retained tail over the manifest basis.
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("load view");
    view.resolve_path(
        "/docs/two.txt",
        AttributeInclusion::Omit,
        &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
    )
    .await
    .expect("tail commit stays readable");
}

/// Checks that an active namespace's collection keeps the fences at or
/// below `folded_wal_no` that are older than the grace window, and deletes
/// the commit objects beside them, a padded one included.
#[tokio::test]
async fn a_collection_keeps_folded_fences_and_deletes_commit_objects() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/one.txt", "one").await;
    // A commit that creates one directory is small enough to be padded.
    NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&store, &namespace_id),
        setup.writer_id.clone(),
    )
    .publish_batch_alone(
        vec![CommitCandidate::new(
            crate::test_support::create_directory_request("small", "a"),
        )],
        &setup.clock(),
    )
    .await
    .results
    .pop()
    .expect("one result")
    .expect("create a directory");
    // The floor advances over folded commits, and a later writer's fold
    // covers its own fence.
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    namespace.fold_as_test_writer().await.expect("fold the WAL");
    crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &crate::test_support::writer_at(
            "test-writer",
            crate::test_support::grace_elapsed_after(setup.now_ms),
        ),
    )
    .advance_retention_floor(RetentionTarget::Head {})
    .await
    .expect("advance floor");
    namespace
        .fold_as_test_writer()
        .await
        .expect("fold the WAL again");

    let commit_keys = crate::test_support::commit_wal_keys(&store, &namespace_id).await;
    assert!(!commit_keys.is_empty());
    let mut padded_commits = 0;
    for key in &commit_keys {
        let bytes = store.get(key, None).await.expect("get").expect("commit");
        let document = zstd::stream::decode_all(bytes.as_ref()).expect("decompress");
        padded_commits += u64::from(document.windows(8).any(|text| text == b"\x67padding"));
    }
    assert!(padded_commits > 0, "a small commit object is padded");
    let wal_keys = store
        .list_prefix(&wal_prefix(&namespace_id))
        .await
        .expect("list the WAL");
    let kept_wal = wal_keys
        .iter()
        .filter(|key| !commit_keys.contains(key))
        .cloned()
        .collect::<Vec<_>>();
    for key in &kept_wal {
        let bytes = store
            .get(key, None)
            .await
            .expect("get")
            .expect("WAL object");
        let payload = loonfs_types::format::wal::decode_wal_object_envelope_zstd(&bytes)
            .expect("decode a WAL object")
            .into_payload();
        assert_eq!(payload.body, WalObjectBody::Fence, "{key} is a fence");
    }
    assert!(kept_wal.len() > 1, "{kept_wal:?}");
    let folded_wal_no = namespace
        .load_current_manifest()
        .await
        .expect("current manifest")
        .payload()
        .folded_wal_no;
    for key in &wal_keys {
        let wal_no = loonfs_objectstore::layout::wal_no_of(key).expect("WAL number");
        assert!(wal_no <= folded_wal_no, "{key} is folded");
    }

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;
    assert_eq!(report.deleted.wal_objects, commit_keys.len() as u64);
    assert_eq!(report.retained.fences, kept_wal.len() as u64);
    assert_eq!(
        store
            .list_prefix(&wal_prefix(&namespace_id))
            .await
            .expect("list the WAL"),
        kept_wal
    );
    let again = collect(&store, &namespace_id, &aged).await;
    assert_eq!(again.deleted.wal_objects, 0);
    assert_eq!(again.retained.fences, kept_wal.len() as u64);
}

async fn assert_basis_reaped(
    store: &LocalFsStore,
    namespace_id: &NamespaceId,
    manifest_number: &ManifestNo,
) {
    crate::manifest::load_namespace_manifest_envelope(store, namespace_id, manifest_number)
        .await
        .expect_err("the reaped basis manifest should be gone");
}

#[tokio::test]
async fn gc_retains_unrecognized_manifest_keys() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap");

    let manifest_prefix = metadata_manifest_prefix(&namespace_id);
    let foreign_objects = [
        (
            format!("{manifest_prefix}notes.txt"),
            b"foreign key".as_slice(),
        ),
        (
            format!("{manifest_prefix}invalid.manifest.json.zst"),
            b"invalid manifest number".as_slice(),
        ),
    ];
    for (key, bytes) in &foreign_objects {
        store
            .put_if_absent(key, Bytes::copy_from_slice(bytes))
            .await
            .expect("write foreign manifest-prefix object");
    }

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;

    // The create's initializing manifest 1 is the only replaced manifest.
    assert_eq!(report.deleted.manifests, 1);
    for (key, expected) in foreign_objects {
        let actual = store
            .get(&key, None)
            .await
            .expect("get foreign manifest-prefix object")
            .expect("unrecognized object is retained");
        assert_eq!(actual.as_ref(), expected);
    }
}

/// Checks that a collection of an active namespace keeps the objects under
/// the WAL prefix whose keys don't parse as WAL objects, while it deletes the
/// folded WAL objects beside them.
#[tokio::test]
async fn gc_retains_unrecognized_wal_keys() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/file", "data").await;
    fixture.folded_manifest().await.expect("fold wal");

    let prefix = wal_prefix(&namespace_id);
    // A WAL key has a twenty-digit number above zero.
    let foreign_objects = [
        (format!("{prefix}notes.txt"), b"foreign key".as_slice()),
        (
            format!("{prefix}00000000000000000000.cbor.zst"),
            b"WAL number zero".as_slice(),
        ),
        (
            format!("{prefix}1.cbor.zst"),
            b"short WAL number".as_slice(),
        ),
    ];
    for (key, bytes) in &foreign_objects {
        store
            .put_if_absent(key, Bytes::copy_from_slice(bytes))
            .await
            .expect("write foreign WAL-prefix object");
    }

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;

    assert_eq!(report.deleted.wal_objects, 1);
    assert_eq!(report.retained.unrecognized_key, 3);
    for (key, expected) in foreign_objects {
        let actual = store
            .get(&key, None)
            .await
            .expect("get foreign WAL-prefix object")
            .expect("unrecognized object is retained");
        assert_eq!(actual.as_ref(), expected);
    }
}

/// Checks that a collection of an active namespace keeps the objects under
/// the segment prefix whose keys don't parse as metadata segments, one of
/// which has a segment's suffix on a name that isn't a segment ID, while it
/// deletes an aged segment beside them that no root lists.
#[tokio::test]
async fn gc_retains_unrecognized_segment_keys() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/file", "data").await;
    fixture.folded_manifest().await.expect("fold wal");

    let prefix = metadata_segment_prefix(&namespace_id);
    let foreign_keys = [format!("{prefix}notes.txt"), format!("{prefix}hint.sst")];
    let orphan = metadata_segment(&namespace_id, &loonfs_types::MetadataSegmentId::generate());
    for key in foreign_keys.iter().chain([&orphan]) {
        store
            .put_if_absent(key, Bytes::from_static(b"unused"))
            .await
            .expect("write a segment-prefix object");
    }

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;

    assert_eq!(report.deleted.metadata_segments, 1, "{report:?}");
    assert_eq!(report.retained.unrecognized_key, 2, "{report:?}");
    assert!(store.head(&orphan).await.expect("orphan").is_none());
    for key in foreign_keys {
        assert!(store.head(&key).await.expect("foreign").is_some(), "{key}");
    }
}

#[tokio::test]
async fn gc_reclaims_manifests_superseded_by_wal_folds() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    for round in 0..3 {
        write_test_file(
            &fixture,
            &format!("/docs/file-{round}.txt"),
            &format!("gc-adv-{round}"),
        )
        .await;
        fixture.folded_manifest().await.expect("fold wal");
    }

    // Record-less maintenance: nothing accumulates under `snapshots/`.
    assert!(
        store
            .list_prefix(&snapshot_prefix(&namespace_id))
            .await
            .expect("list snapshots")
            .is_empty(),
        "a wal fold must not create snapshots"
    );

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &namespace_id, &aged).await;

    // The create's two manifests, the claim manifest of the writer's one
    // session, and every fold's manifest but the last are replaced; only the
    // current manifest is reachable. Its segments are all still referenced
    // (a fold only appends delta runs).
    assert_eq!(report.deleted.manifests, 5);
    let manifests_left = store
        .list_prefix(&metadata_manifest_prefix(&namespace_id))
        .await
        .expect("list manifests");
    assert_eq!(manifests_left.len(), 1, "only the current manifest stays");

    // Compaction rewrites the delta runs into fresh base segments; the
    // superseded run segments then age out on the next collection.
    crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &crate::test_support::writer_at("test-writer", 0),
    )
    .compact_every_group()
    .await;
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let after_compaction = collect(&store, &namespace_id, &aged).await;
    assert!(
        after_compaction.deleted.metadata_segments > 0,
        "compacted-away run segments become collectable"
    );

    stat_root(&store, &namespace_id).await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("load view");
    for round in 0..3 {
        view.resolve_path(
            &format!("/docs/file-{round}.txt"),
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("file readable after sweep");
    }
}

#[tokio::test]
async fn gc_keeps_a_basis_kept_by_another_owner_after_one_release() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let first = namespace
        .create_snapshot_record(
            SnapshotOwner::User {
                name: Some("keeper".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            fixture.folded_manifest().await.expect("fold the WAL tail"),
            &setup.clock(),
        )
        .await
        .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
        .expect("first owner");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let second = namespace
        .create_snapshot_record(
            SnapshotOwner::User {
                name: Some("releaser".to_owned()),
                expires_at_ms: None,
                deleted_at_ms: None,
            },
            fixture.folded_manifest().await.expect("fold the WAL tail"),
            &setup.clock(),
        )
        .await
        .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
        .expect("second owner");
    assert_ne!(first.snapshot_id, second.snapshot_id);
    assert_eq!(first.manifest_no, second.manifest_no);
    write_test_file(&fixture, "/docs/two.txt", "gc-two").await;
    create_snapshot(&fixture)
        .await
        .expect("advance past the shared basis");

    crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &crate::test_support::writer_at("test-writer", 0),
    )
    .engine()
    .delete_snapshot(
        &crate::test_support::administrator_of(&store, &namespace_id),
        &second.snapshot_id,
    )
    .await
    .expect("release one owner");
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let first_collection = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("first collection");
    assert_eq!(
        first_collection.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner {
            user: 1,
            ..Default::default()
        }
    );

    let second_collection = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("second collection");
    assert_eq!(second_collection.deleted.manifests, 0);
    assert_eq!(
        second_collection.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );

    let keeper = crate::test_support::namespace_store(&store, &namespace_id)
        .load_snapshot_record(&first.snapshot_id)
        .await
        .expect("read keeper record")
        .expect("the surviving owner's record stays")
        .state;
    assert!(
        crate::manifest::load_namespace_manifest_envelope(
            &store,
            &namespace_id,
            &keeper.snapshot_id.manifest_no(),
        )
        .await
        .is_ok(),
        "shared basis survives while any owner remains"
    );
}

/// Reads the single fork-owned record a fork left under the source.
async fn read_fork_record(store: &LocalFsStore, source: &NamespaceId) -> SnapshotPayload {
    for key in store
        .list_prefix(&snapshot_prefix(source))
        .await
        .expect("list snapshots")
    {
        let bytes = store
            .get(&key, None)
            .await
            .expect("get record")
            .expect("record exists");
        let record = decode_control_object::<SnapshotPayload>(&bytes, ControlObjectKind::Snapshot)
            .expect("decode record")
            .into_payload();
        // A source that's a fork also has its own fork point snapshot.
        if matches!(&record.owner, SnapshotOwner::Fork { target_namespace_id } if target_namespace_id != source)
        {
            return record;
        }
    }
    panic!("fork leaves one fork-owned record");
}

#[tokio::test]
async fn retired_targets_release_their_source_snapshots_and_retry_failed_deletes() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let source = NamespaceId::parse("source").expect("namespace id");
    let clone = NamespaceId::parse("clone").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&clone)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork");
    let target_snapshot = create_snapshot(&crate::test_support::NamespaceFixture::new(
        &store, &clone, &setup,
    ))
    .await
    .expect("materialize target manifest");
    crate::test_support::namespace_store(&store, &clone)
        .delete_snapshot_record(&target_snapshot.snapshot_id)
        .await
        .expect("release target snapshot");
    let fork_record = read_fork_record(&store, &source).await;
    // Advance the source manifest past the fork basis so the basis is
    // reachable only through the fork-owned record.
    write_test_file(&fixture, "/docs/two.txt", "gc-two").await;
    create_snapshot(&fixture)
        .await
        .expect("advance manifest past the fork basis");

    let before = context(now_after_newest_object(&store, &source, GC_GRACE_WINDOW_MS + 1).await);
    let report = collect(&store, &source, &before).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 0);

    crate::test_support::NamespaceFixture::new(&store, &clone, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &clone),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("terminal delete of the fork target");
    let aged = context(setup.now_ms + GC_GRACE_WINDOW_MS - 1);

    let waiting = collect(&store, &source, &aged).await;
    assert_eq!(waiting.deleted_snapshots_by_owner.fork, 0);
    let retired = collect(&store, &clone, &aged).await;
    let deadline = retired.retires_at_ms.expect("target retired");
    let waiting = collect(&store, &source, &context(deadline - 1)).await;
    assert_eq!(waiting.deleted_snapshots_by_owner.fork, 0);
    assert!(snapshot_record_exists(&store, &source, &fork_record.snapshot_id).await);
    let aged = context(deadline);

    let snapshot_key = loonfs_objectstore::keys::snapshot_record(&source, &fork_record.snapshot_id);
    let store = RecordingStore::new(
        FailStore::new(
            store,
            KeyPredicate::exact(&snapshot_key),
            OperationSelector::Delete,
            InjectedError::Transport("fork snapshot delete failed".to_owned()),
        ),
        KeyPredicate::exact(&snapshot_key),
    );
    store.inner().fail_next(1);
    crate::test_support::namespace_store(&store, &clone)
        .gc(&aged.clock())
        .await
        .expect_err("a failed fork snapshot delete should fail the collection");
    assert!(snapshot_record_exists(&store, &source, &fork_record.snapshot_id).await);
    let released = collect(&store, &clone, &aged).await;
    // The fork snapshot on the source and the clone's fork point snapshot.
    assert_eq!(released.deleted_snapshots_by_owner.fork, 2);
    assert!(!snapshot_record_exists(&store, &source, &fork_record.snapshot_id).await);
    // The repeated collection finds the clone retired and sends no delete.
    let repeated = collect(&store, &clone, &aged).await;
    assert_eq!(repeated.deleted_snapshots_by_owner.fork, 0);
    assert_eq!(store.counts().deletes, 2);
    assert!(store
        .head(&metadata_manifest_object(
            &source,
            &fork_record.snapshot_id.manifest_no()
        ))
        .await
        .expect("manifest")
        .is_some());
    let store = store.inner().inner();
    let aged = context(now_after_newest_object(store, &source, GC_GRACE_WINDOW_MS + 1).await);
    collect(store, &source, &aged).await;
    assert_basis_reaped(store, &source, &fork_record.snapshot_id.manifest_no()).await;
    stat_root(store, &source).await;
}

#[tokio::test]
async fn gc_never_releases_a_fork_record_while_its_target_lives() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let source = NamespaceId::parse("source").expect("namespace id");
    let clone = NamespaceId::parse("clone").expect("namespace id");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&clone)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork");
    let fork_record = read_fork_record(&store, &source).await;
    assert!(
        fork_record.owner.expires_at_ms().is_none(),
        "fork snapshots carry no lease"
    );
    // Only the fork-owned record can protect the basis after this.
    write_test_file(&fixture, "/docs/two.txt", "gc-two").await;
    create_snapshot(&fixture)
        .await
        .expect("advance manifest past the fork basis");

    let grace_deadline = fork_record.created_at_ms + GC_GRACE_WINDOW_MS;
    let mut deleted_user_snapshots = 0;
    for now_ms in [
        now_after_newest_object(&store, &source, GC_GRACE_WINDOW_MS + 1).await,
        grace_deadline,
        grace_deadline + GC_GRACE_WINDOW_MS,
        u64::MAX / 2,
    ] {
        let report = collect(&store, &source, &context(now_ms)).await;
        assert_eq!(report.deleted_snapshots_by_owner.fork, 0, "at {now_ms}");
        deleted_user_snapshots += report.deleted_snapshots_by_owner.user;
        assert!(
            snapshot_record_exists(&store, &source, &fork_record.snapshot_id).await,
            "a live target keeps its snapshot at {now_ms}"
        );
    }
    // Only the fork's temporary snapshot expires.
    assert_eq!(deleted_user_snapshots, 1);
    assert!(crate::manifest::load_namespace_manifest_envelope(
        &store,
        &source,
        &fork_record.snapshot_id.manifest_no(),
    )
    .await
    .is_ok());
    crate::test_support::namespace_store(&store, &clone)
        .load_current_metadata_view()
        .await
        .expect("target readable after every collection")
        .resolve_path(
            "/docs/one.txt",
            AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("forked file readable");
}

#[tokio::test]
async fn a_corrupt_snapshot_and_an_unreadable_one_both_fail_the_collection() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(snapshot_prefix(&namespace_id)),
        OperationSelector::Read,
        InjectedError::Transport("snapshot read timed out".to_owned()),
    );
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    create_snapshot(&fixture).await.expect("snapshot");

    let record_key = store
        .inner()
        .list_prefix(&snapshot_prefix(&namespace_id))
        .await
        .expect("list snapshots")
        .first()
        .expect("the snapshot wrote a record")
        .clone();
    let before = namespace_keys(store.inner(), &namespace_id).await;
    let aged = context(setup.now_ms);

    store.fail_all();
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect_err("a record the store will not read fails the collection");
    assert_eq!(error.code(), crate::error::ErrorCode::ServerError);
    assert!(
        error.to_string().contains(&record_key),
        "the error names the object: {error}"
    );
    assert_eq!(
        namespace_keys(store.inner(), &namespace_id).await,
        before,
        "a failed collection deletes nothing"
    );

    store.clear();
    replace_object(&store, &record_key, Bytes::from_static(b"not json"))
        .await
        .expect("corrupt record");
    let aged = context(setup.now_ms);
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect_err("a corrupt record fails the collection");
    assert_eq!(error.code(), crate::error::ErrorCode::NamespaceCorrupt);
    assert!(
        error.to_string().contains(&record_key),
        "the error names the object: {error}"
    );
    assert_eq!(
        namespace_keys(store.inner(), &namespace_id).await,
        before,
        "a failed collection deletes nothing"
    );
}

#[tokio::test]
async fn a_corrupt_or_unreadable_current_manifest_fails_the_collection() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let store = FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
        OperationSelector::Read,
        InjectedError::Transport("manifest read timed out".to_owned()),
    );
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    create_snapshot(&fixture).await.expect("snapshot");

    let manifest_keys = store
        .inner()
        .list_prefix(&metadata_manifest_prefix(&namespace_id))
        .await
        .expect("list manifests");
    assert!(
        !manifest_keys.is_empty(),
        "the snapshot published a manifest"
    );
    let before = namespace_keys(store.inner(), &namespace_id).await;
    let aged = context(
        now_after_newest_object(store.inner(), &namespace_id, GC_GRACE_WINDOW_MS + 1).await,
    );

    store.fail_all();
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect_err("discovery read fails closed");
    assert_eq!(error.code(), crate::error::ErrorCode::ServerError);
    assert_eq!(
        namespace_keys(store.inner(), &namespace_id).await,
        before,
        "a degraded collection reclaims nothing in the affected families"
    );

    store.clear();
    for key in &manifest_keys {
        replace_object(&store, key, Bytes::from_static(b"not json"))
            .await
            .expect("corrupt manifest");
    }
    let aged = context(
        now_after_newest_object(store.inner(), &namespace_id, GC_GRACE_WINDOW_MS + 1).await,
    );
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect_err("a corrupt manifest fails the collection");
    assert_eq!(error.code(), crate::error::ErrorCode::NamespaceCorrupt);
    assert!(
        manifest_keys
            .iter()
            .any(|key| error.to_string().contains(key)),
        "the error names the object: {error}"
    );
    assert_eq!(
        namespace_keys(store.inner(), &namespace_id).await,
        before,
        "a failed collection deletes nothing"
    );
}

#[tokio::test]
async fn gc_retains_everything_without_provider_timestamps() {
    let temp_dir = tempdir().expect("tempdir");
    // Rule 1 treats missing provider timestamps as young, so nothing ages out.
    let store = MetadataMapStore::without_last_modified(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let setup = context(1_000);
    let (fixture, clock) = adjustable_fixture(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one.txt", "gc-one").await;
    create_snapshot(&fixture).await.expect("snapshot");
    advance_floor_past(&fixture, &clock).await;

    // Far past any window by wall clock, but no object carries a
    // provider timestamp.
    let aged = context(
        now_after_newest_object(store.inner(), &namespace_id, GC_GRACE_WINDOW_MS + 1).await,
    );
    let report = collect(&store, &namespace_id, &aged).await;

    assert_eq!(report.deleted.wal_objects, 0);
    assert_eq!(report.deleted.metadata_segments, 0);
    assert_eq!(report.deleted.manifests, 0);
    assert_eq!(
        report.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );
    assert!(report.retained.total() > 0);
    stat_root(&store, &namespace_id).await;
}

#[tokio::test]
async fn gc_of_an_absent_namespace_lists_only_its_manifests_and_reports_it_missing() {
    let temp_dir = tempdir().expect("tempdir");
    let inner = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("orphan").expect("namespace id");
    let store = RecordingStore::new(inner, KeyPredicate::any());

    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(u64::MAX).clock())
        .await
        .expect_err("gc absent namespace");
    assert_eq!(error.code(), crate::error::ErrorCode::NamespaceNotFound);
    let lists: Vec<_> = store
        .snapshot()
        .into_iter()
        .filter(|operation| {
            matches!(
                operation,
                loonfs_test_support::stores::RecordedOperation::List { .. }
            )
        })
        .collect();
    assert_eq!(
        lists,
        vec![loonfs_test_support::stores::RecordedOperation::List {
            prefix: metadata_manifest_prefix(&namespace_id)
        }]
    );
    assert_eq!(store.counts().deletes, 0);
}

async fn namespace_keys(store: &LocalFsStore, namespace_id: &NamespaceId) -> BTreeSet<String> {
    store
        .list_prefix(&loonfs_objectstore::keys::namespace_prefix(namespace_id))
        .await
        .expect("list namespace")
        .into_iter()
        .filter(|key| !key.starts_with(&format!("namespaces/{namespace_id}/gc/")))
        .collect()
}

/// Creates a namespace with three content objects and deletes it, and returns
/// the time of its retirement deadline, its pool, and the content keys.
async fn retired_content_namespace<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
) -> (WriterAt, PoolId, Vec<String>) {
    let setup = context(1_000);
    let pool_id = crate::test_support::NamespaceFixture::new(store, namespace_id, &setup)
        .create()
        .await
        .expect("bootstrap")
        .pool_id;
    let keys = publish_owned_content(store, namespace_id, 3).await;
    crate::test_support::NamespaceFixture::new(store, namespace_id, &setup)
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(store, namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");
    let report = crate::test_support::namespace_store(store, namespace_id)
        .gc(&setup.clock())
        .await
        .expect("retire");
    (
        context(report.retires_at_ms.expect("deadline")),
        pool_id,
        keys,
    )
}

async fn publish_owned_content<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    count: usize,
) -> Vec<String> {
    let pool_id = crate::test_support::load_pool_id(store, namespace_id).await;
    let mut keys = Vec::new();
    for number in 0..count {
        let content_ref = put_file_content_with_id(
            store,
            namespace_id,
            &format!("/file-{number}"),
            b"content",
            numbered_content_id(number + 1),
        )
        .await;
        keys.push(loonfs_objectstore::keys::content_blob(
            &pool_id,
            &content_ref.content_id,
        ));
        if (number + 1) % 32 == 0 {
            crate::test_support::namespace_store(store, namespace_id)
                .fold_as_test_writer()
                .await
                .expect("fold published content");
        }
    }
    keys
}

#[tokio::test]
async fn completed_upload_waits_for_namespace_retirement_then_reclaims() {
    for first_run_ms in [1_000, GC_GRACE_WINDOW_MS] {
        let directory = tempdir().expect("tempdir");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let namespace_id = NamespaceId::parse("completed-retired").expect("namespace");
        let setup = context(1_000);
        let pool_id = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
            .create()
            .await
            .expect("bootstrap")
            .pool_id;
        let (upload_id, content) =
            complete_upload_for_gc(&store, &namespace_id, b"content", &setup).await;
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup)
            .engine()
            .delete_namespace(
                &crate::test_support::administrator_of(&store, &namespace_id),
                Default::default(),
            )
            .await
            .expect("delete");
        let listed_bytes = core_listed_bytes(&store, &namespace_id).await;
        let unretired = context(first_run_ms);
        let report = crate::test_support::namespace_store(&store, &namespace_id)
            .gc(&unretired.clock())
            .await
            .expect("unretired run");
        assert_eq!(report.listed_bytes, listed_bytes);
        let listed_bytes = pool_listed_bytes(&store, &pool_id).await;
        let pool_report = collect_pool(&store, &pool_id, &unretired).await;
        assert_eq!(pool_report.listed_bytes, listed_bytes);
        assert_eq!(pool_report.deleted.upload_sessions, 0);
        assert_eq!(
            pool_report.retained.upload_session_undecided
                + pool_report.retained.upload_session_window,
            1
        );
        let key = loonfs_objectstore::keys::content_blob(&pool_id, &content.content_id);
        assert!(store.head(&key).await.expect("object").is_some());
        let retired = context(
            now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1)
                .await
                .max(report.retires_at_ms.expect("retired")),
        );
        crate::test_support::namespace_store(&store, &namespace_id)
            .gc(&retired.clock())
            .await
            .expect("retired run");
        let listed_bytes = pool_listed_bytes(&store, &pool_id).await;
        let report = collect_pool(&store, &pool_id, &retired).await;
        assert_eq!(report.listed_bytes, listed_bytes);
        assert_eq!(report.deleted.upload_sessions, 1);
        // The listed session protected its content in the collection that
        // deleted the session, so the next collection deletes the content.
        assert_eq!(report.deleted.content_objects, 0);
        let report = collect_pool(&store, &pool_id, &retired).await;
        assert_eq!(report.deleted.content_objects, 1);
        assert!(store.head(&key).await.expect("object").is_none());
        assert!(store
            .head(&loonfs_objectstore::keys::upload_session(
                &pool_id, &upload_id
            ))
            .await
            .expect("session")
            .is_none());
    }
}

#[tokio::test]
async fn gc_keeps_only_the_snapshot_and_current_manifests() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/one", "one").await;
    let snapshot = create_snapshot(&fixture).await.expect("snapshot");
    for index in 2..=3 {
        write_test_file(
            &fixture,
            &format!("/file-{index}"),
            &format!("write-{index}"),
        )
        .await;
        fixture.folded_manifest().await.expect("fold");
    }
    write_test_file(&fixture, "/four", "four").await;
    fixture.folded_manifest().await.expect("fold");
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("current");
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&aged.clock())
        .await
        .expect("collect");
    // The create's two manifests, the claim manifest of the writer's one
    // session, and the folds' manifests between the snapshot's and the
    // current one go.
    assert_eq!(report.deleted.manifests, 5);
    assert_eq!(
        store
            .list_prefix(&metadata_manifest_prefix(&namespace_id))
            .await
            .expect("list for assertion"),
        vec![
            metadata_manifest_object(&namespace_id, &snapshot.manifest_no),
            metadata_manifest_object(&namespace_id, &current.manifest().manifest_no),
        ]
    );
    assert_eq!(
        crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("discovery after sweep"),
        current
    );
}

#[tokio::test]
async fn concurrent_collectors_keep_snapshot_and_current_roots_and_young_objects() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("concurrent").expect("namespace");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/one", "one").await;
    let snapshot = create_snapshot(&fixture).await.expect("snapshot");
    write_test_file(&fixture, "/two", "two").await;
    fixture.folded_manifest().await.expect("fold");
    let protected: BTreeSet<_> = inner
        .list_prefix(&metadata_segment_prefix(&namespace_id))
        .await
        .expect("segments")
        .into_iter()
        .collect();
    let old = metadata_segment(
        &namespace_id,
        &loonfs_types::MetadataSegmentId::parse("seg_00000000000000000000000001").expect("segment"),
    );
    let young = metadata_segment(
        &namespace_id,
        &loonfs_types::MetadataSegmentId::parse("seg_00000000000000000000000002").expect("segment"),
    );
    for key in [&old, &young] {
        inner
            .put_if_absent(key, Bytes::from_static(b"unused"))
            .await
            .expect("orphan");
    }
    let store = BlockingStore::new(
        MetadataMapStore::aged(inner, KeyPredicate::exact(&old)),
        KeyPredicate::exact(&old),
        OperationSelector::Delete,
    );
    store.block_next();
    let clock = context(GC_GRACE_WINDOW_MS + 1).clock();
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let (first, second) = tokio::join!(namespace.gc(&clock), async {
        store.wait_until_blocked().await;
        let result = crate::test_support::namespace_store(store.inner(), &namespace_id)
            .gc(&clock)
            .await;
        store.release();
        result
    });
    assert_eq!(first.expect("first collector").deleted.metadata_segments, 1);
    assert_eq!(
        second.expect("second collector").deleted.metadata_segments,
        1
    );
    assert!(store.head(&old).await.expect("old segment").is_none());
    assert!(store.head(&young).await.expect("young segment").is_some());
    for key in protected {
        assert!(store.head(&key).await.expect("protected segment").is_some());
    }
    assert!(store
        .head(&metadata_manifest_object(
            &namespace_id,
            &snapshot.manifest_no
        ))
        .await
        .expect("snapshot manifest")
        .is_some());
    stat_root(&store, &namespace_id).await;
}

#[tokio::test]
async fn unreferenced_segments_are_deleted_concurrently_within_the_write_wave() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("delete-wave").expect("namespace");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&inner, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/one", "one").await;
    fixture.folded_manifest().await.expect("fold");
    let protected = inner
        .list_prefix(&metadata_segment_prefix(&namespace_id))
        .await
        .expect("segments");
    let orphans: BTreeSet<_> = (1..=2 * STORE_WRITES_IN_FLIGHT + 1)
        .map(|number| {
            metadata_segment(
                &namespace_id,
                &loonfs_types::MetadataSegmentId::parse(format!("seg_{number:026}"))
                    .expect("segment"),
            )
        })
        .collect();
    for key in &orphans {
        inner
            .put_if_absent(key, Bytes::from_static(b"unused"))
            .await
            .expect("orphan");
    }
    let watched = KeyPredicate::new({
        let orphans = orphans.clone();
        move |key| orphans.contains(key)
    });
    let store = ConcurrencyWatchStore::new(MetadataMapStore::aged(inner, watched.clone()), watched);
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(GC_GRACE_WINDOW_MS + 1).clock())
        .await
        .expect("collection");
    let deletes = store.deletes();
    assert!(deletes.peak_in_flight > 1);
    assert!(deletes.peak_in_flight <= STORE_WRITES_IN_FLIGHT);
    assert_eq!(deletes.total, orphans.len());
    assert_eq!(report.deleted.metadata_segments, orphans.len() as u64);
    for key in &orphans {
        assert!(store.head(key).await.expect("orphan").is_none());
    }
    for key in &protected {
        assert!(store.head(key).await.expect("protected segment").is_some());
    }
}

/// Checks that the pool's collection deletes the content of a pool whose only
/// member was retired under the age rule, retries a failed delete, and
/// deletes a late write and an orphaned outcome record, and that retirement
/// deleted the member entry.
#[tokio::test]
async fn a_pool_without_members_retries_deletes_and_collects_late_writes() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("owner-sweep").expect("namespace");
    let inner = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (deadline, pool_id, keys) = retired_content_namespace(&inner, &namespace_id).await;
    let store = RecordingStore::new(
        FailStore::new(
            inner,
            KeyPredicate::exact(&keys[0]),
            OperationSelector::Delete,
            InjectedError::Transport("delete failed".to_owned()),
        ),
        KeyPredicate::any(),
    );
    let early = context(deadline.now_ms - 1);
    let before = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&early.clock())
        .await
        .expect("before deadline");
    assert_eq!(before.next_reclamation_at_ms, Some(deadline.now_ms));
    let before = collect_pool(&store, &pool_id, &early).await;
    assert_eq!(before.deleted.content_objects, 0);
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&deadline.clock())
        .await
        .expect("retire the member");
    store.inner().fail_next(1);
    match crate::test_support::pool_store(&store, &pool_id)
        .gc(None, &deadline.clock())
        .await
    {
        Err(CoreError::Store { object_key, .. }) => assert_eq!(object_key, keys[0]),
        other => panic!("expected the failed delete's store error, got {other:?}"),
    }
    assert!(store.head(&keys[0]).await.expect("failed delete").is_some());
    let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    let remaining = store
        .list_prefix(&content_prefix)
        .await
        .expect("remaining content");
    let retried = collect_pool(&store, &pool_id, &deadline).await;
    assert_eq!(retried.deleted.content_objects, remaining.len() as u64);
    assert!(store
        .list_prefix(&content_prefix)
        .await
        .expect("content after the retry")
        .is_empty());
    store
        .put_if_absent(&keys[0], Bytes::from_static(b"late write"))
        .await
        .expect("late content");
    let outcome = crate::test_support::proxied_upload_session(&namespace_id, deadline.now_ms);
    let outcome_key = loonfs_objectstore::keys::upload_outcome(&pool_id, &outcome.upload_id);
    store
        .put_if_absent(&outcome_key, Bytes::from_static(b"late outcome"))
        .await
        .expect("orphaned outcome record");
    let late = collect_pool(&store, &pool_id, &deadline).await;
    assert_eq!(late.deleted.content_objects, 1);
    assert_eq!(late.deleted.upload_sessions, 1);
    assert!(store.head(&outcome_key).await.expect("outcome").is_none());
    assert!(store
        .head(&loonfs_objectstore::keys::pool_member(
            &pool_id,
            &namespace_id
        ))
        .await
        .expect("member entry")
        .is_none());
    assert_matches!(
        crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await,
        Err(CoreError::NamespaceDeleted { .. })
    );
}

/// Checks that expiry deletes user snapshots without a released state.
#[tokio::test]
async fn expiry_deletes_snapshots_without_a_released_state() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("snapshot-grace").expect("namespace");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    let mut snapshots = Vec::new();
    for owner in [
        SnapshotOwner::User {
            name: Some("permanent".to_owned()),
            expires_at_ms: None,
            deleted_at_ms: None,
        },
        SnapshotOwner::User {
            name: Some("expiring".to_owned()),
            expires_at_ms: Some(2_000),
            deleted_at_ms: None,
        },
        SnapshotOwner::User {
            name: Some("snapshot".to_owned()),
            expires_at_ms: Some(2_000),
            deleted_at_ms: None,
        },
    ] {
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        snapshots.push(
            namespace
                .create_snapshot_record(
                    owner,
                    fixture.folded_manifest().await.expect("fold the WAL tail"),
                    &setup.clock(),
                )
                .await
                .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
                .expect("snapshot"),
        );
    }
    let before_expiry = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(2_000 + GC_GRACE_WINDOW_MS - 1).clock())
        .await
        .expect("before expiry grace");
    assert_eq!(
        before_expiry.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner::default()
    );
    let expired = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(2_000 + GC_GRACE_WINDOW_MS).clock())
        .await
        .expect("expiry grace");
    assert_eq!(expired.deleted_snapshots_by_owner.user, 2);
    assert!(snapshot_record_exists(&store, &namespace_id, &snapshots[0].snapshot_id).await);
    assert!(!snapshot_record_exists(&store, &namespace_id, &snapshots[1].snapshot_id).await);
    assert!(!snapshot_record_exists(&store, &namespace_id, &snapshots[2].snapshot_id).await);
    create_snapshot(&fixture)
        .await
        .expect("second permanent snapshot");
    let deleted_at = 3_000 + GC_GRACE_WINDOW_MS;
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context(deleted_at))
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(&store, &namespace_id),
            Default::default(),
        )
        .await
        .expect("delete");
    let deadline = deleted_at + GC_GRACE_WINDOW_MS;
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let kept = namespace
        .gc(&context(deadline - 1).clock())
        .await
        .expect("before retirement");
    assert_eq!(kept.deleted_snapshots_by_owner.user, 0);
    assert_eq!(kept.next_reclamation_at_ms, Some(deadline));
    let retired = namespace
        .gc(&context(deadline).clock())
        .await
        .expect("at retirement");
    assert_eq!(
        retired.deleted_snapshots_by_owner,
        loonfs_types::DeletedSnapshotsByOwner {
            user: 2,
            ..Default::default()
        }
    );
    assert_eq!(retired.retires_at_ms, Some(deleted_at + GC_GRACE_WINDOW_MS));
}

/// Checks that a fork snapshot whose manifest is missing fails the collection
/// before it deletes anything, because its manifest is protected from the
/// snapshot's creation. (A user snapshot without its manifest is an unverified
/// candidate, which `snapshot_cleanup` tests.)
#[tokio::test]
async fn a_fork_snapshot_naming_an_absent_manifest_is_corruption_before_sweeping() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("missing-manifest").expect("namespace");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let initial = namespace
        .create_snapshot_record(
            SnapshotOwner::Fork {
                target_namespace_id: NamespaceId::parse("fork").expect("namespace"),
            },
            fixture.folded_manifest().await.expect("fold the WAL tail"),
            &setup.clock(),
        )
        .await
        .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
        .expect("snapshot");
    write_test_file(&fixture, "/file", "new").await;
    fixture.folded_manifest().await.expect("fold");
    store
        .delete(&metadata_manifest_object(
            &namespace_id,
            &initial.manifest_no,
        ))
        .await
        .expect("delete manifest");
    store.reset();
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(GC_GRACE_WINDOW_MS * 3).clock())
        .await
        .expect_err("missing snapshot manifest");
    assert_eq!(error.code(), loonfs_types::ErrorCode::NamespaceCorrupt);
    assert!(error
        .to_string()
        .contains(&loonfs_objectstore::keys::snapshot_record(
            &namespace_id,
            &initial.snapshot_id
        )));
    assert_eq!(store.counts().puts, 0);
    assert_eq!(store.counts().deletes, 0);
}

/// Checks that a collection of the source keeps every fork snapshot and
/// sends no request under any target's prefix.
#[tokio::test]
async fn a_source_collection_keeps_every_fork_snapshot_and_reads_no_target() {
    let directory = tempdir().expect("directory");
    let root = NamespaceId::parse("root").expect("root");
    let source = NamespaceId::parse("source").expect("source");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix("namespaces/target-"),
    );
    let setup = context(1_000);
    crate::test_support::NamespaceFixture::new(&store, &root, &setup)
        .create()
        .await
        .expect("bootstrap");
    // A fork's collection reads no other member's roots, so a read under a
    // target's prefix would come from snapshot cleanup.
    let fixture = crate::test_support::NamespaceFixture::new(&store, &root, &setup);
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(&source)
                        .await
                        .expect("find the fork target"),
                )
                .await
                .expect("snapshot the head"),
            &loonfs_test_support::test_actor(),
        )
        .await
        .expect("fork the source");
    for number in 0..6 {
        let target = NamespaceId::parse(format!("target-{number}")).expect("target");
        let fixture = crate::test_support::NamespaceFixture::new(&store, &source, &setup);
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
            .expect("fork");
    }
    store.reset();
    let report = collect(&store, &source, &context(setup.now_ms + 1)).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 0);
    assert_eq!(store.snapshot(), Vec::new());
    assert_eq!(
        store
            .inner()
            .list_prefix(&snapshot_prefix(&source))
            .await
            .expect("fork snapshots")
            .len(),
        // The fork snapshots of six targets, six temporary snapshots, and
        // the source's own fork point snapshot.
        13
    );
}

#[tokio::test]
async fn create_on_a_deleted_id_fails_before_and_after_content_reclamation() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let namespace_id = NamespaceId::parse("terminal").expect("namespace");
    let (deadline, pool_id, keys) = retired_content_namespace(&store, &namespace_id).await;
    for reclaimed in [false, true] {
        for allow_existing in [false, true] {
            store.reset();
            let error =
                crate::test_support::NamespaceFixture::new(&store, &namespace_id, &deadline)
                    .engine()
                    .bootstrap_namespace(
                        &loonfs_test_support::test_actor(),
                        &loonfs_types::options::CreateNamespaceOptions {
                            allow_existing,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect_err("deleted id");
            assert_eq!(error.code(), loonfs_types::ErrorCode::NamespaceDeleted);
            // The create finds the tombstone before its first write, and
            // writes and deletes nothing.
            assert_eq!(store.counts().create_if_absent_puts, 0);
            assert_eq!(store.counts().compare_and_swaps, 0);
            assert_eq!(store.counts().deletes, 0);
        }
        for key in &keys {
            assert_eq!(store.head(key).await.expect("content").is_none(), reclaimed);
        }
        if !reclaimed {
            crate::test_support::namespace_store(&store, &namespace_id)
                .gc(&deadline.clock())
                .await
                .expect("retire");
            let aged = context(
                now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await,
            );
            let report = collect_pool(&store, &pool_id, &aged).await;
            assert_eq!(report.deleted.content_objects, keys.len() as u64);
        }
    }
}

async fn folded_namespace_with_two_files(store: &LocalFsStore, namespace_id: &NamespaceId) {
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(store, namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    for (number, path) in [(1, "/docs/one.txt"), (2, "/docs/two.txt")] {
        put_file_content_with_id(
            store,
            namespace_id,
            path,
            b"body\n",
            numbered_content_id(number),
        )
        .await;
    }
    create_snapshot(&fixture).await.expect("snapshot");
}

#[tokio::test]
async fn a_collection_charges_its_roots_to_its_own_budget_and_releases_them() {
    use crate::gc::charged_set::CollectionMemory;

    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    folded_namespace_with_two_files(&store, &namespace_id).await;

    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let memory = CollectionMemory::new(namespace_id.to_string(), 64 * 1024 * 1024);
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc_within(&aged.clock(), memory.clone())
        .await
        .expect("collection");
    assert!(memory.peak_bytes() > 0, "the roots were charged");
    assert_eq!(
        memory.held_bytes(),
        0,
        "the collection released what it held"
    );

    let pool_id = crate::test_support::load_pool_id(&store, &namespace_id).await;
    let memory = CollectionMemory::new(pool_id.to_string(), 64 * 1024 * 1024);
    let report = crate::test_support::pool_store(&store, &pool_id)
        .gc_within(None, &aged.clock(), memory.clone())
        .await
        .expect("pool collection");
    assert_eq!(report.deleted.content_objects, 0);
    assert!(memory.peak_bytes() > 0, "the pool's roots were charged");
    assert_eq!(
        memory.held_bytes(),
        0,
        "the pool's collection released what it held"
    );
}

#[tokio::test]
async fn a_collection_fails_when_its_snapshot_manifests_do_not_fit_its_budget() {
    use crate::gc::charged_set::CollectionMemory;

    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    folded_namespace_with_two_files(&store, &namespace_id).await;
    // Each rooted manifest charges its object keys and its snapshot's record, so
    // the most that a collection with one snapshot's manifest holds fits one
    // snapshot's manifest but not ten.
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let measured = CollectionMemory::new(namespace_id.to_string(), 64 * 1024 * 1024);
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc_within(&aged.clock(), measured.clone())
        .await
        .expect("measure one snapshot's manifest");
    let budget = measured.peak_bytes();
    crate::test_support::namespace_store(&store, &namespace_id)
        .gc_within(
            &aged.clock(),
            CollectionMemory::new(namespace_id.to_string(), budget),
        )
        .await
        .expect("one snapshot's manifest fits the budget");

    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    for index in 0..9 {
        let (path, commit_id) = (
            format!("/docs/snapshot-{index}.txt"),
            format!("gc-snapshot-{index}"),
        );
        write_test_file(&fixture, &path, &commit_id).await;
        create_snapshot(&fixture).await.expect("snapshot");
    }
    let aged =
        context(now_after_newest_object(&store, &namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    let memory = CollectionMemory::new(namespace_id.to_string(), budget);
    let error = crate::test_support::namespace_store(&store, &namespace_id)
        .gc_within(&aged.clock(), memory.clone())
        .await
        .expect_err("ten snapshots' manifests do not fit the budget");
    let CoreError::LiveSetExceedsCollectionMemory { limit, .. } = error else {
        panic!("expected LiveSetExceedsCollectionMemory, got {error:?}");
    };
    assert_eq!(limit, budget);
    assert_eq!(
        memory.held_bytes(),
        0,
        "the failed collection released what it held"
    );
    let pool_id = crate::test_support::load_pool_id(&store, &namespace_id).await;
    let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
    let mut listing = store.list_prefix_stream(&content_prefix);
    let mut content_objects = 0;
    while let Some(key) = listing.next().await {
        key.expect("listed key");
        content_objects += 1;
    }
    assert_eq!(content_objects, 11, "the failed collection deleted nothing");
}
