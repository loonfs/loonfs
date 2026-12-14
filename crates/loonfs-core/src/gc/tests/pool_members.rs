//! The pool's collection, which protects content with the roots of every member
//! of the pool.

use super::*;
use crate::cache::CompletedUploadSessionCache;
use crate::in_flight::POOL_MEMBER_READS_IN_FLIGHT;
use crate::limits::POOL_ROOTS_READ_BUDGET_MS;
use crate::manifest::tests::{
    build_namespace_manifest_from_metadata_state, write_namespace_manifest, ManifestMetadataSource,
};
use crate::metadata::MetadataStateBuilder;
use crate::namespace::state::NamespaceReadState;
use crate::segment::MetadataRunPolicy;
use crate::time::OperationClock;
use loonfs_objectstore::keys::{
    content_blob, content_prefix, metadata_segment_object_key, pool_member, upload_outcome,
    upload_session,
};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{OneReadAtATimeStore, RecordedOperation, KEYS_PER_PAGE};
use loonfs_types::format::control::UploadSessionPayload;
use loonfs_types::format::manifest::{ContentLayoutRecord, MetadataRowFamily};
use loonfs_types::{
    ChecksumAlgorithm, CommitSeq, ContentExtent, ContentId, ContentLayout, ExtentObject,
    GcSkippedWork,
};

/// Creates `names[0]`, then forks each later name from the one before it,
/// and returns the pool and the namespace IDs.
async fn pool<S: ObjectStore + Clone>(store: S, names: &[&str]) -> (PoolId, Vec<NamespaceId>) {
    let setup = context(1_000);
    let members = names
        .iter()
        .map(|name| NamespaceId::parse(*name).expect("namespace"))
        .collect::<Vec<_>>();
    let pool_id = crate::test_support::NamespaceFixture::new(store.clone(), &members[0], &setup)
        .create()
        .await
        .expect("create the namespace without a source")
        .pool_id;
    for pair in members.windows(2) {
        fork(store.clone(), &pair[0], &pair[1]).await;
    }
    (pool_id, members)
}

async fn fork<S: ObjectStore + Clone>(store: S, source: &NamespaceId, target: &NamespaceId) {
    let fixture = crate::test_support::NamespaceFixture::new(store, source, &context(1_000));
    fixture
        .engine()
        .fork_namespace(
            &crate::test_support::administrator(&fixture.engine()),
            fixture
                .fork_head(
                    fixture
                        .engine()
                        .find_fork_target(target)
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

/// Writes a content object under the prefix of `pool_id` and returns its key.
async fn plant<S: ObjectStore>(store: &S, pool_id: &PoolId, content_id: &ContentId) -> String {
    let key = content_blob(pool_id, content_id);
    store
        .put_if_absent(&key, Bytes::from_static(b"x"))
        .await
        .expect("content object");
    key
}

/// Publishes the next manifest of `namespace_id` with one more delta run,
/// whose layout row, created by `namespace_id`, refers to the object of
/// `content_id` under the prefix of its pool.
///
/// The test writes the row directly, so a planted object is the only object
/// that the member's view refers to.
async fn publish_layout<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    content_id: &ContentId,
) {
    let current = crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("current manifest");
    let mut head = NamespaceReadState::from(current.payload());
    head.seq = CommitSeq(head.seq.0 + 1);
    let mut state = MetadataStateBuilder::default();
    state.push_content_layout(ContentLayoutRecord {
        content_id: content_id.clone(),
        size_bytes: 1,
        committed_seq: head.seq,
        layout: ContentLayout {
            creator_namespace_id: namespace_id.clone(),
            inline_extent_bytes: 0,
            extents: vec![ContentExtent {
                content_id: content_id.clone(),
                object: ExtentObject::Whole {},
                object_bytes: 1,
                object_checksum: loonfs_types::Checksum::crc64nvme(b"x"),
                offset: 0,
                length: 1,
            }],
        },
        inline_extent: bytes::Bytes::new(),
    });
    let manifest_no = current.manifest().manifest_no;
    let manifest = build_namespace_manifest_from_metadata_state(
        store,
        namespace_id,
        ManifestMetadataSource {
            head: &head,
            basis_manifest_no: Some(manifest_no),
            retention_floor_seq: current.payload().retention_floor_seq,
            metadata_state: &state.build(),
        },
        MetadataRunPolicy::default(),
        ManifestNo(manifest_no.0 + 1),
    )
    .await
    .expect("manifest");
    write_namespace_manifest(store, manifest.payload().clone())
        .await
        .expect("write the manifest");
}

/// Returns a context that's one grace window past the newest object of
/// every namespace in `members`.
async fn aged_context<S: ObjectStore>(store: &S, members: &[NamespaceId]) -> WriterAt {
    let mut now_ms = 0;
    for namespace_id in members {
        now_ms =
            now_ms.max(now_after_newest_object(store, namespace_id, GC_GRACE_WINDOW_MS + 1).await);
    }
    context(now_ms)
}

async fn exists<S: ObjectStore>(store: &S, key: &str) -> bool {
    store.head(key).await.expect("head").is_some()
}

/// Runs the collection of `namespace_id` at `now_ms`.
async fn collect<S: ObjectStore>(store: &S, namespace_id: &NamespaceId, now_ms: u64) -> GcResponse {
    crate::test_support::namespace_store(store, namespace_id)
        .gc(&context(now_ms).clock())
        .await
        .expect("collection")
}

/// Runs the collection of `pool_id` at `now_ms`.
async fn collect_pool_at<S: ObjectStore>(
    store: &S,
    pool_id: &PoolId,
    now_ms: u64,
) -> PoolGcResponse {
    collect_pool(store, pool_id, &context(now_ms)).await
}

async fn delete_namespace<S: ObjectStore>(store: &S, namespace_id: &NamespaceId, now_ms: u64) {
    crate::test_support::NamespaceFixture::new(store, namespace_id, &context(now_ms))
        .engine()
        .delete_namespace(
            &crate::test_support::administrator_of(store, namespace_id),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete the namespace");
}

/// Writes the records of a session that `namespace_id` created and that
/// expires at `expires_at_ms`, with `outcome`'s record when it's set, under
/// the prefix of `pool_id`.
async fn plant_session<S: ObjectStore>(
    store: &S,
    pool_id: &PoolId,
    namespace_id: &NamespaceId,
    expires_at_ms: u64,
    outcome: Option<UploadOutcome>,
) -> UploadSessionPayload {
    let session = crate::test_support::proxied_upload_session(namespace_id, expires_at_ms);
    crate::test_support::write_upload_records(store, pool_id, &session, outcome).await;
    session
}

/// Returns the outcome of a session completed at `completed_at_ms`.
fn completed(completed_at_ms: u64) -> UploadOutcome {
    UploadOutcome::Completed {
        completed_at_ms,
        content_ref: ContentRef::blob_v1(ContentId::generate(), b"x", ChecksumAlgorithm::Crc64nvme),
    }
}

/// Returns whether the session record of `session` exists under the prefix
/// of `pool_id`.
async fn session_exists<S: ObjectStore>(
    store: &S,
    pool_id: &PoolId,
    session: &UploadSessionPayload,
) -> bool {
    exists(store, &upload_session(pool_id, &session.upload_id)).await
}

/// Runs the collection of `pool_id` with a live set of at most
/// `limit_bytes`.
async fn gc_within<S: ObjectStore>(
    store: &S,
    pool_id: &PoolId,
    limit_bytes: usize,
    clock: &OperationClock,
) -> crate::error::Result<PoolGcResponse> {
    crate::test_support::pool_store(store, pool_id)
        .gc_within(
            None,
            clock,
            crate::gc::charged_set::CollectionMemory::new(pool_id.to_string(), limit_bytes),
        )
        .await
}

#[tokio::test]
async fn content_that_only_a_member_view_refers_to_stays_through_every_generation() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix("namespaces/fork/"),
    );
    let (pool_id, members) = pool(&store, &["first", "fork", "grandchild"]).await;
    let mut referenced = Vec::new();
    for (member, number) in members[1..].iter().zip(1..) {
        let content_id = numbered_content_id(number);
        referenced.push(plant(&store, &pool_id, &content_id).await);
        publish_layout(&store, member, &content_id).await;
    }
    let unreferenced = plant(&store, &pool_id, &numbered_content_id(3)).await;
    let aged = aged_context(&store, &members).await;
    store.reset();
    let report = collect_pool(&store, &pool_id, &aged).await;
    // A member's roots cost one listing of its manifests, to find its newest
    // manifest, and one snapshot listing, and the pool's collection lists
    // nothing else under the member's prefix.
    let listings = store
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::List { prefix } => Some(prefix),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        listings,
        [
            metadata_manifest_prefix(&members[1]),
            snapshot_prefix(&members[1])
        ]
    );
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    for key in &referenced {
        assert!(exists(&store, key).await, "`{key}`");
    }
}

/// Checks that a pool's collection takes the manifest number of each snapshot
/// from its key: it lists the member's snapshots once, reads no snapshot
/// record, and keeps the content that only the snapshots' manifests refer to.
#[tokio::test]
async fn a_pool_collection_reads_no_snapshot_record() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix("namespaces/snapshots/snapshots/"),
    );
    let (pool_id, members) = pool(&store, &["snapshots"]).await;
    let member = &members[0];
    assert_eq!(snapshot_prefix(member), "namespaces/snapshots/snapshots/");
    let setup = context(1_000);
    let mut referenced = Vec::new();
    // Two snapshots keep the first manifest, and one snapshot keeps each of
    // the next two.
    for (number, snapshots) in [(1, 2), (2, 1), (3, 1)] {
        let content_id = numbered_content_id(number);
        referenced.push(plant(&store, &pool_id, &content_id).await);
        publish_layout(&store, member, &content_id).await;
        for _ in 0..snapshots {
            create_snapshot(&crate::test_support::NamespaceFixture::new(
                &store, member, &setup,
            ))
            .await
            .expect("snapshot");
        }
    }
    // The current manifest refers to none of the snapshots' content.
    let current = numbered_content_id(4);
    referenced.push(plant(&store, &pool_id, &current).await);
    publish_layout(&store, member, &current).await;
    let unreferenced = plant(&store, &pool_id, &numbered_content_id(5)).await;
    let aged = aged_context(&store, &members).await;
    store.reset();
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(
        store.take(),
        [RecordedOperation::List {
            prefix: snapshot_prefix(member)
        }]
    );
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    for key in &referenced {
        assert!(exists(&store, key).await, "`{key}`");
    }
}

#[tokio::test]
async fn content_that_only_a_fork_tail_refers_to_stays() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    // The fork's upload is stored under the pool's prefix.
    let content_ref = put_file_content(&store, &members[1], "/tail", b"tail").await;
    let referenced = content_blob(&pool_id, &content_ref.content_id);
    assert!(exists(&store, &referenced).await);
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    assert!(exists(&store, &referenced).await);
}

/// Checks that the content that only a deleted fork's view refers to stays
/// until the fork's retirement deadline, and is deleted at the deadline before
/// the fork's own collection retires the fork.
#[tokio::test]
async fn content_that_only_a_deleted_fork_refers_to_stays_until_the_forks_deadline() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let fork = &members[1];
    let content_id = ContentId::generate();
    let referenced = plant(&store, &pool_id, &content_id).await;
    publish_layout(&store, fork, &content_id).await;
    let aged = aged_context(&store, &members).await;
    delete_namespace(&store, fork, aged.now_ms).await;
    let deadline_ms = collect(&store, fork, aged.now_ms)
        .await
        .retires_at_ms
        .expect("the fork's deadline");
    let report = collect_pool_at(&store, &pool_id, deadline_ms - 1).await;
    assert_eq!(report.deleted.content_objects, 0);
    assert!(exists(&store, &referenced).await);
    let report = collect_pool_at(&store, &pool_id, deadline_ms).await;
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &referenced).await);
    assert!(exists(&store, &pool_member(&pool_id, fork)).await);
    let retired = collect(&store, fork, deadline_ms).await;
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
    assert!(!exists(&store, &pool_member(&pool_id, fork)).await);
}

/// Checks that the collection doesn't read a fork whose member entry isn't
/// listed yet, as for a fork installed during the collection: the fork's
/// content is the content of the source manifest that the source's snapshot
/// keeps.
#[tokio::test]
async fn a_fork_installed_during_the_collection_is_not_read() {
    let directory = tempdir().expect("directory");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let first = &members[0];
    let pending = NamespaceId::parse("pending").expect("namespace");
    let namespace = crate::test_support::namespace_store(&store, first);
    namespace
        .create_snapshot_record(
            SnapshotOwner::Fork {
                target_namespace_id: pending.clone(),
            },
            crate::test_support::NamespaceFixture::new(&store, first, &context(1_000))
                .folded_manifest()
                .await
                .expect("fold the WAL tail"),
            &context(1_000).clock(),
        )
        .await
        .expect("fork snapshot");
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let recording = RecordingStore::new(
        Arc::clone(&store),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&pending)),
    );
    let report = collect_pool(&recording, &pool_id, &aged).await;
    assert_eq!(recording.count(OperationSelector::Any), 0);
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
}

#[tokio::test]
async fn an_unreadable_member_skips_the_content_sweep() {
    for corrupt in [0, 1, 2] {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let (pool_id, members) = pool(&store, &["first", "fork", "grandchild"]).await;
        let current = crate::test_support::namespace_store(&store, &members[corrupt])
            .load_current_manifest()
            .await
            .expect("current manifest");
        replace_object(&store, &current.object_key, Bytes::from_static(b"not json"))
            .await
            .expect("corrupt the member's manifest");
        let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
        let aged = aged_context(&store, &members).await;
        let report = collect_pool(&store, &pool_id, &aged).await;
        assert_eq!(report.deleted.content_objects, 0, "`{}`", members[corrupt]);
        assert_eq!(
            report.skipped,
            [GcSkippedWork::ContentDeletionUnreadableMember]
        );
        assert!(exists(&store, &unreferenced).await);
    }
}

/// Checks which member snapshots whose manifest is missing make the member
/// unreadable. A user snapshot doesn't, because it's a candidate that was
/// never verified, and neither does a deleted member's own fork point
/// snapshot, which nothing reads. A fork snapshot for another namespace does,
/// and so does an active member's own fork point snapshot. Pool collection leaves
/// every snapshot's record for the member's own collection.
#[tokio::test]
async fn a_snapshot_whose_manifest_is_missing_makes_its_member_unreadable_unless_it_protects_nothing(
) {
    let member = NamespaceId::parse("member").expect("namespace");
    let user = SnapshotOwner::User {
        name: Some("unverified".to_owned()),
        expires_at_ms: None,
        deleted_at_ms: None,
    };
    let fork_of = |target: &str| SnapshotOwner::Fork {
        target_namespace_id: NamespaceId::parse(target).expect("namespace"),
    };
    let unreadable = vec![GcSkippedWork::ContentDeletionUnreadableMember];
    // The owner of a snapshot that the test writes, or `None` for the
    // member's own fork point snapshot, whether the member is deleted, and
    // the skipped work. The member is a fork, so it has a fork point
    // snapshot.
    let cases = [
        (Some(user), false, vec![]),
        (Some(fork_of("fork")), false, unreadable.clone()),
        (None, false, unreadable),
        (None, true, vec![]),
    ];
    for (owner, deleted, skipped) in cases {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let (pool_id, members) = pool(&store, &["source", "member"]).await;
        let namespace = crate::test_support::namespace_store(&store, &member);
        let snapshot_id = match owner {
            Some(owner) => {
                namespace
                    .create_snapshot_record(
                        owner,
                        crate::test_support::NamespaceFixture::new(
                            &store,
                            &member,
                            &context(1_000),
                        )
                        .folded_manifest()
                        .await
                        .expect("fold the WAL tail"),
                        &context(1_000).clock(),
                    )
                    .await
                    .map(|(record, _)| crate::snapshot::snapshot_record_summary(record))
                    .expect("snapshot")
                    .snapshot_id
            }
            None => namespace
                .load_current_manifest()
                .await
                .expect("current manifest")
                .payload()
                .fork_basis
                .as_ref()
                .expect("a fork basis")
                .fork_point_snapshot_id
                .clone(),
        };
        let snapshot = snapshot_id.clone();
        let content_id = numbered_content_id(1);
        let referenced = plant(&store, &pool_id, &content_id).await;
        publish_layout(&store, &member, &content_id).await;
        store
            .delete(&metadata_manifest_object(
                &member,
                &snapshot_id.manifest_no(),
            ))
            .await
            .expect("delete the snapshot's manifest");
        let unreferenced = plant(&store, &pool_id, &numbered_content_id(2)).await;
        let aged = aged_context(&store, &members).await;
        // A deletion at the collection's clock keeps the tombstone's view a
        // root, so the referenced content stays in every case.
        if deleted {
            delete_namespace(&store, &member, aged.now_ms).await;
        }
        let report = collect_pool(&store, &pool_id, &aged).await;
        assert_eq!(report.skipped, skipped, "deleted: {deleted}, {snapshot:?}");
        assert_eq!(exists(&store, &unreferenced).await, !skipped.is_empty());
        assert!(exists(&store, &referenced).await);
        let record = loonfs_objectstore::keys::snapshot_record(&member, &snapshot_id);
        assert!(exists(&store, &record).await, "`{record}`");
    }
}

/// Checks that a layout segment whose extent filter can't be loaded makes
/// the collection skip the content sweep. The test deletes the segment, as the
/// member's own collection would after the member publishes a compaction
/// that replaces it. The collection read the member, so it still cleans up
/// the member's sessions.
#[tokio::test]
async fn a_layout_segment_whose_filter_cant_be_loaded_skips_the_content_sweep() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["member"]).await;
    let member = &members[0];
    let content_id = numbered_content_id(1);
    let referenced = plant(&store, &pool_id, &content_id).await;
    publish_layout(&store, member, &content_id).await;
    let current = crate::test_support::namespace_store(&store, member)
        .load_current_manifest()
        .await
        .expect("current manifest");
    for segment in current
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| segment.family == MetadataRowFamily::ContentLayouts)
    {
        store
            .delete(&metadata_segment_object_key(segment))
            .await
            .expect("delete the layout segment");
    }
    let unreferenced = plant(&store, &pool_id, &numbered_content_id(2)).await;
    let aborted = UploadOutcome::Aborted {
        aborted_at_ms: 1_000,
    };
    let session = plant_session(&store, &pool_id, member, 1_000, Some(aborted)).await;
    let aged = aged_context(&store, &members).await;
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(
        report.skipped,
        [GcSkippedWork::ContentDeletionUnreadableMember]
    );
    assert_eq!(report.deleted.content_objects, 0);
    assert!(exists(&store, &unreferenced).await);
    assert!(exists(&store, &referenced).await);
    assert_eq!(report.deleted.upload_sessions, 1);
    assert!(!session_exists(&store, &pool_id, &session).await);
}

/// Checks that a layout segment whose extent filter can't be loaded makes
/// the collection skip content deletion, and that the collection still
/// deletes the records of a retired fork's completed session. The
/// collection read every listed member before it loaded the filters, so it
/// treats the fork, which has no member entry, as retired.
#[tokio::test]
async fn a_filter_that_cant_be_loaded_still_deletes_the_sessions_of_a_retired_fork() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["source", "fork"]).await;
    let (source, fork) = (&members[0], &members[1]);
    let session = plant_session(&store, &pool_id, fork, 1_000, Some(completed(1_000))).await;
    delete_namespace(&store, fork, 1_000).await;
    publish_layout(&store, source, &numbered_content_id(1)).await;
    let current = crate::test_support::namespace_store(&store, source)
        .load_current_manifest()
        .await
        .expect("current manifest");
    for segment in current
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| segment.family == MetadataRowFamily::ContentLayouts)
    {
        store
            .delete(&metadata_segment_object_key(segment))
            .await
            .expect("delete the layout segment");
    }
    let aged = aged_context(&store, &members).await;
    let retired = collect(&store, fork, aged.now_ms).await;
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
    let report = collect_pool_at(&store, &pool_id, aged.now_ms).await;
    assert_eq!(
        report.skipped,
        [GcSkippedWork::ContentDeletionUnreadableMember]
    );
    assert!(!exists(&store, &pool_member(&pool_id, fork)).await);
    assert_eq!(report.retained.upload_session_undecided, 0);
    assert_eq!(report.deleted.upload_sessions, 1);
    assert!(!session_exists(&store, &pool_id, &session).await);
}

#[tokio::test]
async fn a_collection_past_the_pool_roots_budget_skips_the_content_sweep() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let timer = Arc::new(ManualClock::new(0));
    let late = OperationClock::start(aged.now_ms, timer.clone());
    timer.advance_ms(POOL_ROOTS_READ_BUDGET_MS + 1);
    let report = crate::test_support::pool_store(&store, &pool_id)
        .gc(None, &late)
        .await
        .expect("the late collection");
    assert_eq!(report.deleted.content_objects, 0);
    assert_eq!(report.skipped, [GcSkippedWork::ContentDeletionPoolBudget]);
    assert!(exists(&store, &unreferenced).await);
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(report.deleted.content_objects, 1);
    assert_eq!(report.skipped, []);
    assert!(!exists(&store, &unreferenced).await);
}

/// Checks that the collection deletes stale member entries as the listing
/// yields them, so a member list that wouldn't fit the read memory never
/// has to: 256 entries of namespaces without a manifest, each with a 128-byte
/// ID, under 32 KiB.
#[tokio::test]
async fn stale_member_entries_are_deleted_as_they_are_listed_within_the_read_memory() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let limit_bytes = 32 * 1024;
    let stale = (0..limit_bytes / 128)
        .map(|index| NamespaceId::parse(format!("pending-{index:0120}")).expect("namespace"))
        .collect::<Vec<_>>();
    for namespace_id in &stale {
        crate::test_support::write_member_entry(&store, &pool_id, namespace_id).await;
    }
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let report = gc_within(&store, &pool_id, limit_bytes, &aged.clock())
        .await
        .expect("the live members fit the read memory");
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    for namespace_id in &stale {
        assert!(!exists(&store, &pool_member(&pool_id, namespace_id)).await);
    }
    for namespace_id in &members {
        assert!(exists(&store, &pool_member(&pool_id, namespace_id)).await);
    }
}

/// Checks that the content a deleted member wrote after a fork point, which
/// the fork doesn't refer to, stays until one millisecond before the member's
/// retirement deadline and is deleted at the deadline, that the content the
/// fork inherited or wrote stays, and that the deleted member keeps its member
/// entry and fork snapshot until the fork is retired.
#[tokio::test]
async fn a_deleted_members_own_content_is_deleted_at_its_deadline_while_its_fork_lives() {
    let directory = tempdir().expect("directory");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (pool_id, members) = pool(&store, &["first"]).await;
    let first = &members[0];
    let shared =
        put_file_content_with_id(&store, first, "/shared", b"shared", numbered_content_id(1)).await;
    let fork_id = NamespaceId::parse("fork").expect("namespace");
    fork(&store, first, &fork_id).await;
    let own = put_file_content_with_id(&store, first, "/own", b"own", numbered_content_id(2)).await;
    let forked = put_file_content_with_id(
        &store,
        &fork_id,
        "/forked",
        b"forked",
        numbered_content_id(3),
    )
    .await;
    delete_namespace(&store, first, 1_000).await;
    let deadline_ms = collect(&store, first, 1_000)
        .await
        .retires_at_ms
        .expect("the member's deadline");
    let [shared, own, forked] =
        [&shared, &own, &forked].map(|content| content_blob(&pool_id, &content.content_id));
    let report = collect_pool_at(&store, &pool_id, deadline_ms - 1).await;
    assert_eq!(report.deleted.content_objects, 0);
    assert!(exists(&store, &own).await);

    let report = collect_pool_at(&store, &pool_id, deadline_ms).await;
    assert_eq!(report.deleted.content_objects, 1);
    assert_eq!(report.skipped, []);
    assert!(!exists(&store, &own).await);
    for key in [&shared, &forked] {
        assert!(exists(&store, key).await, "`{key}`");
    }
    let bytes = crate::test_support::namespace_store(&store, &fork_id)
        .load_current_metadata_view()
        .await
        .expect("the fork's view")
        .read_file_bytes(
            "/shared",
            None,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("the fork reads inherited content");
    assert_eq!(bytes.bytes, b"shared");
    let report = collect(&store, first, deadline_ms).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 0);
    assert!(exists(&store, &pool_member(&pool_id, first)).await);
    let snapshots = store
        .list_prefix(&snapshot_prefix(first))
        .await
        .expect("list snapshots");
    assert_eq!(snapshots.len(), 1, "the fork snapshot stays");

    delete_namespace(&store, &fork_id, deadline_ms).await;
    let retired_ms = collect(&store, &fork_id, deadline_ms)
        .await
        .retires_at_ms
        .expect("the fork's deadline");
    let report = collect(&store, &fork_id, retired_ms).await;
    assert_eq!(report.deleted_snapshots_by_owner.fork, 2);
    collect(&store, first, retired_ms).await;
    assert!(!exists(&store, &pool_member(&pool_id, first)).await);
    let report = collect_pool_at(&store, &pool_id, retired_ms).await;
    assert_eq!(report.deleted.content_objects, 2);
}

#[tokio::test]
async fn a_forks_content_is_stored_in_its_sources_pool_and_only_the_pools_collection_sweeps_it() {
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix("pools/"),
    );
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let (first, fork) = (&members[0], &members[1]);
    let first_content = put_file_content(&store, first, "/root", b"first").await;
    let fork_content = put_file_content(&store, fork, "/upload", b"upload").await;
    let live_context = crate::test_support::manifest_context(&store, fork).await;
    crate::test_support::NamespaceFixture::new(&store, fork, &context(1_000))
        .engine()
        .begin_upload(&live_context, &loonfs_test_support::test_actor())
        .await
        .expect("open an upload in the fork");
    assert_eq!(
        crate::test_support::load_pool_id(&store, fork).await,
        pool_id
    );
    let mut listed = store
        .list_prefix(&loonfs_objectstore::keys::content_prefix(&pool_id))
        .await
        .expect("list the pool's content");
    listed.sort();
    let mut kept = [&first_content, &fork_content]
        .map(|content_ref| content_blob(&pool_id, &content_ref.content_id));
    kept.sort();
    assert_eq!(listed, kept);
    assert_eq!(
        store
            .list_prefix(&loonfs_objectstore::keys::upload_session_prefix(&pool_id))
            .await
            .expect("list the pool's uploads")
            .len(),
        1
    );
    let unreferenced = plant(&store, &pool_id, &numbered_content_id(1)).await;
    let aged = aged_context(&store, &members).await;
    // Neither the collection of a namespace with a fork nor the collection of
    // a fork makes a request under the pool's prefix.
    for namespace_id in [first, fork] {
        store.reset();
        collect(&store, namespace_id, aged.now_ms).await;
        assert_eq!(store.take(), [], "`{namespace_id}`");
    }
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    for key in &kept {
        assert!(exists(&store, key).await, "`{key}`");
    }
}

#[tokio::test]
async fn a_pool_sweeps_a_live_members_sessions_by_the_members_status() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let (first, fork) = (&members[0], &members[1]);
    let kept = put_file_content(&store, fork, "/kept", b"kept").await;
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    delete_namespace(&store, first, 1_000).await;
    let base_ms = aged_context(&store, &members).await.now_ms;
    let fork_open = plant_session(&store, &pool_id, fork, base_ms, None).await;
    let fork_completed = UploadSessionPayload {
        content_id: kept.content_id.clone(),
        ..crate::test_support::proxied_upload_session(fork, base_ms)
    };
    let outcome = UploadOutcome::Completed {
        completed_at_ms: base_ms,
        content_ref: kept.clone(),
    };
    crate::test_support::write_upload_records(&store, &pool_id, &fork_completed, Some(outcome))
        .await;
    let first_open = plant_session(&store, &pool_id, first, base_ms, None).await;
    let first_completed =
        plant_session(&store, &pool_id, first, base_ms, Some(completed(base_ms))).await;

    // The fork's snapshot keeps the deleted source from retirement, but the
    // source is past its retirement deadline, so the source's sessions follow
    // the rules of a retired namespace, and the fork's sessions follow the
    // fork's rules.
    let report = collect_pool_at(&store, &pool_id, base_ms + GC_GRACE_WINDOW_MS).await;
    assert_eq!(report.deleted.upload_sessions, 1);
    assert!(exists(&store, &upload_outcome(&pool_id, &fork_open.upload_id)).await);
    assert!(exists(&store, &upload_outcome(&pool_id, &first_open.upload_id)).await);
    assert!(session_exists(&store, &pool_id, &fork_completed).await);
    assert!(!session_exists(&store, &pool_id, &first_completed).await);
    let later_ms = base_ms + COMPLETED_CONTENT_GRACE_MS;
    let report = collect_pool_at(&store, &pool_id, later_ms).await;
    assert_eq!(report.deleted.upload_sessions, 3);
    assert!(!session_exists(&store, &pool_id, &fork_open).await);
    assert!(!session_exists(&store, &pool_id, &fork_completed).await);
    assert!(!session_exists(&store, &pool_id, &first_open).await);
    // Without its session, the fork's content stays because a fork revision
    // refers to it.
    collect_pool_at(&store, &pool_id, later_ms).await;
    assert!(exists(&store, &content_blob(&pool_id, &kept.content_id)).await);
    assert!(!exists(&store, &unreferenced).await);
}

/// Checks that a deleted namespace that a live fork keeps from retirement
/// keeps its sessions until its retirement deadline, and that from the
/// deadline on, its sessions follow the rules of a retired namespace: a
/// completed session's records are deleted at once, and its content in the
/// next collection, and an open session whose lease ended is aborted.
#[tokio::test]
async fn a_deleted_sources_sessions_end_at_its_retirement_deadline_while_a_fork_lives() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["source", "fork"]).await;
    let source = &members[0];
    let (completed_id, content) =
        complete_upload_for_gc(&store, source, b"unpublished", &context(1_000)).await;
    let content_key = content_blob(&pool_id, &content.content_id);
    // The deadline is a grace window past every object, so the content is old
    // enough to delete at the deadline.
    let deadline_ms = aged_context(&store, &members).await.now_ms;
    let deleted_at_ms = deadline_ms - GC_GRACE_WINDOW_MS;
    // In an active namespace, the collection would abort this session at
    // once, because its lease ended a grace window before the deletion.
    let open = plant_session(
        &store,
        &pool_id,
        source,
        deleted_at_ms - GC_GRACE_WINDOW_MS,
        None,
    )
    .await;
    delete_namespace(&store, source, deleted_at_ms).await;

    let before = collect_pool_at(&store, &pool_id, deadline_ms - 1).await;
    assert_eq!(before.deleted.upload_sessions, 0);
    assert_eq!(before.retained.upload_session_window, 2);
    assert_eq!(before.next_reclamation_at_ms, Some(deadline_ms));
    assert!(!exists(&store, &upload_outcome(&pool_id, &open.upload_id)).await);
    assert!(exists(&store, &content_key).await);

    // The fork's snapshot keeps the source from retirement at its deadline.
    let source_report = collect(&store, source, deadline_ms).await;
    assert_eq!(source_report.retires_at_ms, Some(deadline_ms));
    assert_eq!(source_report.deleted_snapshots_by_owner.fork, 0);
    assert!(exists(&store, &pool_member(&pool_id, source)).await);

    let at_deadline = collect_pool_at(&store, &pool_id, deadline_ms).await;
    assert_eq!(at_deadline.deleted.upload_sessions, 1);
    assert!(!exists(&store, &upload_session(&pool_id, &completed_id)).await);
    assert!(!exists(&store, &upload_outcome(&pool_id, &completed_id)).await);
    // The session's record protected its content in the collection that
    // deleted the record, so the next collection deletes the content.
    assert_eq!(at_deadline.deleted.content_objects, 0);
    assert!(exists(&store, &content_key).await);
    assert!(exists(&store, &upload_outcome(&pool_id, &open.upload_id)).await);
    assert!(session_exists(&store, &pool_id, &open).await);

    let next = collect_pool_at(&store, &pool_id, deadline_ms).await;
    assert_eq!(next.deleted.content_objects, 1);
    assert!(!exists(&store, &content_key).await);

    // The aborted session's records stay for the abort grace.
    let later = collect_pool_at(&store, &pool_id, deadline_ms + GC_GRACE_WINDOW_MS).await;
    assert_eq!(later.deleted.upload_sessions, 1);
    assert!(!session_exists(&store, &pool_id, &open).await);
}

#[tokio::test]
async fn a_deleted_forks_sessions_stay_until_the_fork_is_retired() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first", "fork"]).await;
    let fork = &members[1];
    // The fork is deleted after the sessions' completed-content grace and
    // abort grace have passed, so only the fork's tombstone keeps them.
    let deleted_at_ms = 1_000 + COMPLETED_CONTENT_GRACE_MS;
    let aborted = UploadOutcome::Aborted {
        aborted_at_ms: 1_000,
    };
    let mut sessions = vec![
        plant_session(&store, &pool_id, fork, 1_000, Some(completed(1_000))).await,
        plant_session(&store, &pool_id, fork, 1_000, Some(aborted)).await,
    ];
    delete_namespace(&store, fork, deleted_at_ms).await;
    let report = collect_pool_at(&store, &pool_id, deleted_at_ms + 1).await;
    assert_eq!(report.deleted.upload_sessions, 0);
    assert_eq!(report.retained.upload_session_window, 2);

    let aged = aged_context(&store, &members).await;
    // A completion within the grace would keep the session in an active
    // namespace.
    sessions.push(
        plant_session(
            &store,
            &pool_id,
            fork,
            aged.now_ms,
            Some(completed(aged.now_ms)),
        )
        .await,
    );
    let retired = collect(&store, fork, aged.now_ms).await;
    assert_eq!(retired.deleted_snapshots_by_owner.fork, 2);
    let report = collect_pool_at(&store, &pool_id, aged.now_ms).await;
    assert_eq!(report.deleted.upload_sessions, 3);
    for session in &sessions {
        assert!(!session_exists(&store, &pool_id, session).await);
    }
}

#[tokio::test]
async fn an_unreadable_member_leaves_the_sessions_of_unread_namespaces_undecided() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    // The collection reads the members in the order of their entries' keys,
    // so it reads `a` and `b`, stops at `c`, and doesn't read `d`.
    let (pool_id, members) = pool(&store, &["a", "b", "c", "d"]).await;
    let c_manifest = crate::test_support::namespace_store(&store, &members[2])
        .load_current_manifest()
        .await
        .expect("current manifest");
    replace_object(
        &store,
        &c_manifest.object_key,
        Bytes::from_static(b"not json"),
    )
    .await
    .expect("corrupt the manifest of `c`");
    let mut sessions = Vec::new();
    for member in &members {
        sessions.push(plant_session(&store, &pool_id, member, 1_000, Some(completed(1_000))).await);
    }
    let aged = aged_context(&store, &members).await;
    let report = collect_pool_at(&store, &pool_id, aged.now_ms).await;
    assert_eq!(report.deleted.upload_sessions, 2);
    assert_eq!(report.retained.upload_session_undecided, 2);
    for (session, kept) in sessions.iter().zip([false, false, true, true]) {
        assert_eq!(
            session_exists(&store, &pool_id, session).await,
            kept,
            "`{}`",
            session.namespace_id
        );
    }
}

#[tokio::test]
async fn a_session_completed_in_a_fork_installed_during_the_collection_keeps_its_grace() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&inner, &["first"]).await;
    let first = &members[0];
    let fork_id = NamespaceId::parse("fork").expect("namespace");
    // The collection lists the content after it lists the upload sessions and
    // reads the members.
    let store = BlockingStore::new(
        inner,
        KeyPredicate::exact(content_prefix(&pool_id)),
        OperationSelector::List,
    );
    store.block_next();
    let (report, upload_id) = tokio::join!(collect_pool_at(&store, &pool_id, 1_000), async {
        store.wait_until_blocked().await;
        fork(store.inner(), first, &fork_id).await;
        let (upload_id, _) =
            complete_upload_for_gc(store.inner(), &fork_id, b"late", &context(1_000)).await;
        store.release();
        upload_id
    });
    // The collection listed the sessions before the session existed, so it leaves
    // the session to the next collection.
    assert_eq!(report.deleted.upload_sessions, 0);
    assert_eq!(report.retained.upload_session_window, 0);
    assert!(exists(store.inner(), &upload_session(&pool_id, &upload_id)).await);
    // The fork can still commit the session's content, so the next collection keeps
    // the session for its completed-content grace.
    let report = collect_pool_at(store.inner(), &pool_id, 1_000).await;
    assert_eq!(report.deleted.upload_sessions, 0);
    assert_eq!(report.retained.upload_session_window, 1);
    assert!(exists(store.inner(), &upload_session(&pool_id, &upload_id)).await);
}

/// Checks that a completed session of a member that is being created keeps
/// its records for the completed-content grace, as a session of an active
/// member does, because a retried create or fork can finish the member and
/// commit the session's content, and that the records are deleted once the
/// grace has passed.
#[tokio::test]
async fn a_completed_session_of_an_initializing_member_keeps_its_grace() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members) = pool(&store, &["first"]).await;
    let initializing = NamespaceId::parse("initializing").expect("namespace");
    crate::test_support::half_done_fork(&store, &members[0], &initializing, &context(1_000)).await;
    crate::test_support::write_member_entry(&store, &pool_id, &initializing).await;
    let session = plant_session(
        &store,
        &pool_id,
        &initializing,
        1_000,
        Some(completed(1_000)),
    )
    .await;
    let grace_ends_at_ms = 1_000 + COMPLETED_CONTENT_GRACE_MS;
    let report = collect_pool_at(&store, &pool_id, grace_ends_at_ms - 1).await;
    assert_eq!(report.deleted.upload_sessions, 0);
    assert_eq!(report.retained.upload_session_window, 1);
    assert!(session_exists(&store, &pool_id, &session).await);
    let report = collect_pool_at(&store, &pool_id, grace_ends_at_ms).await;
    assert_eq!(report.deleted.upload_sessions, 1);
    assert!(!session_exists(&store, &pool_id, &session).await);
    assert!(exists(&store, &pool_member(&pool_id, &initializing)).await);
}

#[tokio::test]
async fn a_cached_completed_session_follows_its_members_status() {
    for retire_the_fork in [false, true] {
        let directory = tempdir().expect("directory");
        let store = RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        );
        let (pool_id, members) = pool(&store, &["first", "fork"]).await;
        let (first, fork) = (&members[0], &members[1]);
        let now_ms = aged_context(&store, &members).await.now_ms;
        let session = plant_session(&store, &pool_id, fork, now_ms, Some(completed(now_ms))).await;
        let cache = CompletedUploadSessionCache::unshared(1024 * 1024);
        crate::test_support::pool_store(&store, &pool_id)
            .gc(Some(&cache), &context(now_ms).clock())
            .await
            .expect("the collection that caches the session");
        assert!(cache.get(&session.upload_id).is_some());
        // A retired fork's session is deleted at once. A live fork's session
        // is deleted after its completed-content grace, although the deleted
        // source is retained.
        let later_ms = if retire_the_fork {
            delete_namespace(&store, fork, 1_000).await;
            collect(&store, fork, now_ms).await;
            now_ms
        } else {
            delete_namespace(&store, first, 1_000).await;
            now_ms + COMPLETED_CONTENT_GRACE_MS
        };
        store.reset();
        let report = crate::test_support::pool_store(&store, &pool_id)
            .gc(Some(&cache), &context(later_ms).clock())
            .await
            .expect("the collection that decides the session");
        assert_eq!(
            report.deleted.upload_sessions, 1,
            "retired: {retire_the_fork}"
        );
        assert!(!store
            .take_get_keys()
            .contains(&upload_outcome(&pool_id, &session.upload_id)));
    }
}

/// Creates a pool of `POOL_MEMBER_READS_IN_FLIGHT + 2` members, each with
/// one layout row that refers to its own planted content object, and returns
/// the pool, the members, and the content objects' keys.
async fn more_members_than_in_flight<S: ObjectStore + Clone>(
    store: S,
) -> (PoolId, Vec<NamespaceId>, Vec<String>) {
    let names = (0..POOL_MEMBER_READS_IN_FLIGHT + 2)
        .map(|index| format!("member-{index}"))
        .collect::<Vec<_>>();
    let names = names.iter().map(String::as_str).collect::<Vec<_>>();
    let (pool_id, members) = pool(store.clone(), &names).await;
    let mut referenced = Vec::new();
    for (member, number) in members.iter().zip(1..) {
        let content_id = numbered_content_id(number);
        referenced.push(plant(&store, &pool_id, &content_id).await);
        publish_layout(&store, member, &content_id).await;
    }
    (pool_id, members, referenced)
}

/// Checks that a collection reads the roots of more members than it keeps in
/// flight and keeps the content that each member's view refers to, and that a
/// member that becomes unreadable while the members after it are read in
/// flight still stops the content sweep.
#[tokio::test]
async fn a_collection_reads_more_members_than_it_keeps_in_flight() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members, referenced) = more_members_than_in_flight(&store).await;
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(report.skipped, []);
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&store, &unreferenced).await);
    for key in &referenced {
        assert!(exists(&store, key).await, "`{key}`");
    }

    let corrupt = &members[members.len() / 2];
    let current = crate::test_support::namespace_store(&store, corrupt)
        .load_current_manifest()
        .await
        .expect("current manifest");
    replace_object(&store, &current.object_key, Bytes::from_static(b"not json"))
        .await
        .expect("corrupt the member's manifest");
    let unreferenced = plant(&store, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&store, &members).await;
    let report = collect_pool(&store, &pool_id, &aged).await;
    assert_eq!(
        report.skipped,
        [GcSkippedWork::ContentDeletionUnreadableMember]
    );
    assert_eq!(report.deleted.content_objects, 0);
    assert!(exists(&store, &unreferenced).await);
}

/// Checks that a pool's collection finishes when its store runs one read at
/// a time, and its member list takes more than one listing request.
///
/// The member reads wait for the store's slot behind one another. When a
/// member read finishes, the slot goes to another member's read, so a
/// collection that requested the member list's next page while it left the
/// other member reads unpolled would never get the slot. The entries of
/// namespaces without a manifest make the member list longer than a page.
#[tokio::test]
async fn a_collection_finishes_a_batch_of_member_reads_before_it_lists_more_members() {
    let directory = tempdir().expect("directory");
    let inner = LocalFsStore::new(directory.path()).expect("store");
    let (pool_id, members, referenced) = more_members_than_in_flight(&inner).await;
    let stale = (0..KEYS_PER_PAGE)
        .map(|index| NamespaceId::parse(format!("pending-{index}")).expect("namespace"))
        .collect::<Vec<_>>();
    for namespace_id in &stale {
        crate::test_support::write_member_entry(&inner, &pool_id, namespace_id).await;
    }
    let unreferenced = plant(&inner, &pool_id, &ContentId::generate()).await;
    let aged = aged_context(&inner, &members).await;
    let store = OneReadAtATimeStore::new(&inner);

    let report = loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(20),
        crate::test_support::pool_store(&store, &pool_id).gc(None, &aged.clock()),
    )
    .await
    .expect("the collection finishes")
    .expect("pool collection");
    assert_eq!(report.skipped, []);
    assert_eq!(report.deleted.content_objects, 1);
    assert!(!exists(&inner, &unreferenced).await);
    for key in &referenced {
        assert!(exists(&inner, key).await, "`{key}`");
    }
    for namespace_id in &stale {
        assert!(!exists(&inner, &pool_member(&pool_id, namespace_id)).await);
    }
}

/// A timer that stays where a test puts it, and counts how many times it's
/// read.
#[derive(Debug, Default)]
struct CountingTimer {
    now_ms: std::sync::atomic::AtomicU64,
    readings: std::sync::atomic::AtomicUsize,
}

impl CountingTimer {
    fn readings(&self) -> usize {
        self.readings.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl crate::time::MonotonicTimer for CountingTimer {
    fn monotonic_now_ms(&self) -> u64 {
        self.readings
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.now_ms.load(std::sync::atomic::Ordering::SeqCst)
    }
}

/// Checks that a member read that exceeds the collection's memory ends the
/// collection while a later member of the same batch is still being read.
///
/// The first listed entry is a namespace without a manifest, whose read
/// records nothing, the second member's roots don't fit a budget of one
/// byte, and the third member's reads wait until the test ends. A
/// collection that handled the batch's results only after all of its reads
/// finished would never return.
#[tokio::test]
async fn a_member_read_over_the_memory_budget_ends_the_collection_before_its_batch_finishes() {
    let directory = tempdir().expect("directory");
    let inner = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (pool_id, members) = pool(&inner, &["b-over-budget", "c-waits"]).await;
    publish_layout(&inner, &members[0], &numbered_content_id(1)).await;
    let stale = NamespaceId::parse("a-without-manifest").expect("namespace");
    crate::test_support::write_member_entry(&inner, &pool_id, &stale).await;
    let aged = aged_context(&inner, &members).await;
    let store = BlockingStore::new(
        Arc::clone(&inner),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&members[1])),
        OperationSelector::Any,
    );
    store.arm();

    let error = loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(20),
        gc_within(&store, &pool_id, 1, &aged.clock()),
    )
    .await
    .expect("the collection ends while the third member's read waits")
    .expect_err("the second member's roots don't fit");
    assert_matches!(error, CoreError::LiveSetExceedsCollectionMemory { .. });
}

/// Checks that the members whose reads finish within the roots-read budget
/// keep their statuses when a later member of the same batch finishes after
/// the budget, so that the sessions of the earlier members follow their
/// members' statuses.
///
/// The first two members' reads, and the third member's, wait at the store
/// until the test lets them go. The test lets the first two go, waits until
/// the collection has read its clock once after each of their results, and
/// only then moves the clock past the budget and lets the third go. The
/// second member has a completed session past its grace, which a collection
/// deletes once it knows that the member is live. A collection that handled
/// the batch's results only after all of its reads finished would never
/// read its clock after the first two results.
#[tokio::test]
async fn members_read_within_the_budget_keep_their_status_when_a_later_member_is_late() {
    let directory = tempdir().expect("directory");
    let inner = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (pool_id, members) = pool(&inner, &["a-first", "b-second", "c-late"]).await;
    let aged = aged_context(&inner, &members).await;
    let session = plant_session(
        &inner,
        &pool_id,
        &members[1],
        aged.now_ms,
        Some(completed(aged.now_ms)),
    )
    .await;
    let prefixes = members
        .iter()
        .map(loonfs_objectstore::keys::namespace_prefix)
        .collect::<Vec<_>>();
    let late_member = BlockingStore::new(
        Arc::clone(&inner),
        KeyPredicate::prefix(prefixes[2].clone()),
        OperationSelector::Any,
    );
    late_member.arm();
    let (first, second) = (prefixes[0].clone(), prefixes[1].clone());
    let store = BlockingStore::new(
        late_member,
        KeyPredicate::new(move |key| key.starts_with(&first) || key.starts_with(&second)),
        OperationSelector::Any,
    );
    store.arm();
    let timer = Arc::new(CountingTimer::default());
    let clock = OperationClock::start(aged.now_ms + COMPLETED_CONTENT_GRACE_MS, timer.clone());
    let release = async {
        // Each member read starts when the batch is first polled, so all
        // three are waiting once the first one is.
        store.wait_until_blocked().await;
        let readings = timer.readings();
        store.release();
        while timer.readings() < readings + 2 {
            tokio::task::yield_now().await;
        }
        timer.now_ms.store(
            POOL_ROOTS_READ_BUDGET_MS + 1,
            std::sync::atomic::Ordering::SeqCst,
        );
        store.inner().release();
    };

    let (report, ()) =
        loonfs_test_support::clock::bounded(std::time::Duration::from_secs(20), async {
            tokio::join!(gc_within(&store, &pool_id, 64 << 20, &clock), release)
        })
        .await
        .expect("the collection finishes");
    let report = report.expect("pool collection");
    assert_eq!(report.skipped, [GcSkippedWork::ContentDeletionPoolBudget]);
    assert!(!session_exists(&inner, &pool_id, &session).await);
}
