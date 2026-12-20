//! Test helpers and recording implementations.

/// Shares the read request bound with tests outside this crate.
pub const STORE_READS_IN_FLIGHT: usize = crate::in_flight::STORE_READS_IN_FLIGHT;

/// A standard monotonic timer, for a test whose deadlines don't matter.
pub fn std_timer() -> std::sync::Arc<dyn loonfs_types::MonotonicTimer> {
    std::sync::Arc::new(loonfs_types::StdMonotonicTimer::default())
}

/// An observation of a standard monotonic timer's current time.
pub fn observed_now() -> crate::time::Observation {
    crate::time::Observation::now(std_timer())
}

/// 32 content write permits with no observer, for a test whose content
/// write limit doesn't matter.
pub fn content_writes() -> crate::Permits {
    crate::Permits::new(
        std::num::NonZeroUsize::new(32).expect("32 is nonzero"),
        None,
    )
}

/// 32 content write permits and 32 upload write permits with no observer,
/// for a test whose write limits don't matter.
pub fn write_permits() -> crate::WritePermits {
    crate::WritePermits::new(content_writes(), content_writes())
}

/// Returns `payload` encoded as a manifest that a check at `checked` found
/// the newest, with no boundary kept, for a test that moves a head onto a
/// manifest that it builds in memory.
#[cfg(test)]
pub(crate) fn held_manifest(
    payload: loonfs_types::format::manifest::NamespaceManifestPayload,
    checked: crate::time::Observation,
) -> crate::namespace::Held<crate::control::LoadedManifest> {
    let object_key = loonfs_objectstore::keys::metadata_manifest_object(
        &payload.namespace_id,
        &payload.manifest_no,
    );
    let encoded = crate::manifest::publish::encode_manifest(payload);
    crate::namespace::Held::new(
        crate::control::LoadedManifest {
            object_key,
            manifest_bytes: encoded.as_bytes().len() as u64,
            envelope: Arc::new(encoded.envelope().clone()),
        },
        checked,
        crate::namespace::boundary::KeptBoundary::default(),
    )
}

/// The commit ID of the binding rows that tests build.
#[cfg(test)]
pub(crate) fn binding_commit_id() -> loonfs_types::CommitId {
    loonfs_types::CommitId::parse("c_binding_row").expect("a static commit id should parse")
}

/// The revision summary of the bound file rows that tests build: the first
/// revision of an empty file.
#[cfg(test)]
pub(crate) fn revision_summary() -> loonfs_types::format::manifest::RevisionSummary {
    loonfs_types::format::manifest::RevisionSummary {
        revision_no: loonfs_types::RevisionNo(1),
        content_ref: loonfs_types::ContentRef::blob_v1(
            loonfs_types::ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff")
                .expect("a static content id should parse"),
            b"",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        ),
        revision_committed_by: loonfs_types::ActorId::loonfs(),
        revision_committed_at_ms: 0,
    }
}

/// `count` binding rows under one parent, in key order, whose 250-byte names
/// repeat one letter, so their data blocks compress about 70 times over. A
/// segment of 4,096 of these rows is under 256 KiB stored and more than 4 MiB
/// decoded.
#[cfg(test)]
pub(crate) fn compressible_binding_rows(
    count: usize,
) -> Vec<loonfs_types::format::manifest::MetadataRow> {
    (0..count)
        .map(|index| {
            let name = format!("file-{index:06}-{}", "a".repeat(238));
            loonfs_types::format::manifest::MetadataRow::DirentryBinding(binding_row(
                1,
                &name,
                index as u64 + 2,
                1,
            ))
        })
        .collect()
}

/// The bind event that binds file `child` as `name` under `parent` at
/// sequence `seq`.
#[cfg(test)]
pub(crate) fn binding_row(
    parent: u64,
    name: &str,
    child: u64,
    seq: u64,
) -> loonfs_types::format::manifest::DirentryBindingRecord {
    let position = loonfs_types::format::manifest::DeltaPosition {
        committed_seq: loonfs_types::CommitSeq(seq),
        delta_index: 0,
    };
    loonfs_types::format::manifest::DirentryBindingRecord {
        parent_inode_id: loonfs_types::InodeId(u128::from(parent)),
        name_key: loonfs_types::NameKey::parse(name).expect("valid name key"),
        child_inode_id: loonfs_types::InodeId(u128::from(child)),
        child_kind: loonfs_types::InodeKind::File,
        child_created_by: loonfs_types::ActorId::loonfs(),
        child_created_at_ms: 4_200,
        committed_seq: position.committed_seq,
        delta_index: position.delta_index,
        commit_id: binding_commit_id(),
        committed_by: loonfs_types::ActorId::loonfs(),
        committed_at_ms: 4_200,
        bind_position: position,
        state: loonfs_types::format::manifest::DirentryBindingState::Bound {
            display_name: loonfs_types::DisplayName::parse(name).expect("valid display name"),
            revision: Some(revision_summary()),
        },
    }
}

/// The WAL delta that appends revision `revision_no` with `content_ref` to
/// file `inode_id`, with the placeholder binding of `file.txt` under the root.
#[cfg(test)]
pub(crate) fn file_revision_delta(
    inode_id: loonfs_types::InodeId,
    revision_no: loonfs_types::RevisionNo,
    content_ref: loonfs_types::ContentRef,
    layout: Option<loonfs_types::ContentLayout>,
) -> loonfs_types::format::wal::WalDelta {
    loonfs_types::format::wal::WalDelta::AppendFileRevision {
        inode_id,
        parent_inode_id: loonfs_types::ROOT_INODE_ID,
        name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
        display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
        bind_position: loonfs_types::format::manifest::DeltaPosition {
            committed_seq: loonfs_types::CommitSeq(1),
            delta_index: 0,
        },
        child_created_by: loonfs_types::ActorId::loonfs(),
        child_created_at_ms: 0,
        revision_no,
        content_ref,
        layout,
        append_offset: None,
    }
}

/// A request under `commit_id` that creates the directory `/{name}`.
#[cfg(test)]
pub(crate) fn create_directory_request(
    commit_id: &str,
    name: &str,
) -> crate::path::write::CommitIntent {
    crate::path::write::CommitIntent::single(
        loonfs_types::CommitId::parse(commit_id).expect("valid commit id"),
        loonfs_test_support::test_actor(),
        None,
        crate::path::write::FilesystemOperation::CreateDirectory {
            path: loonfs_types::AbsolutePath::parse(format!("/{name}")).expect("valid path"),
            parents: false,
        },
    )
}

/// Creates the namespace `name` as `writer` in a new local store.
#[cfg(test)]
pub(crate) async fn created_namespace(
    name: &str,
    writer: WriterAt,
) -> (
    tempfile::TempDir,
    loonfs_objectstore::local_fs_store::LocalFsStore,
    NamespaceId,
    WriterAt,
) {
    let directory = tempfile::tempdir().expect("tempdir");
    let store =
        loonfs_objectstore::local_fs_store::LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse(name).expect("valid namespace id");
    NamespaceFixture::new(&store, &namespace_id, &writer)
        .create()
        .await
        .expect("bootstrap");
    (directory, store, namespace_id, writer)
}

/// Builds the record of a service-proxied upload session with new IDs.
#[cfg(test)]
pub(crate) fn proxied_upload_session(
    namespace_id: &loonfs_types::NamespaceId,
    expires_at_ms: u64,
) -> loonfs_types::format::control::UploadSessionPayload {
    loonfs_types::format::control::UploadSessionPayload {
        namespace_id: namespace_id.clone(),
        upload_id: loonfs_types::UploadId::generate(),
        content_id: loonfs_types::ContentId::generate(),
        created_by: loonfs_test_support::test_actor(),
        mode: loonfs_types::format::control::UploadSessionMode::ServiceProxied {},
        expires_at_ms,
    }
}

/// Writes an upload session's record, and its outcome record when `outcome`
/// is set, under the prefix of `pool_id`, as a session that ended that
/// way leaves them. Returns the key of the session record.
#[cfg(test)]
pub(crate) async fn write_upload_records<S: loonfs_objectstore::ObjectStore + ?Sized>(
    store: &S,
    pool_id: &PoolId,
    session: &loonfs_types::format::control::UploadSessionPayload,
    outcome: Option<loonfs_types::format::control::UploadOutcome>,
) -> String {
    use loonfs_objectstore::ObjectStoreExtension;
    use loonfs_types::format::control::{
        encode_control_state, ControlObjectKind, UploadOutcomePayload,
    };
    let key = loonfs_objectstore::keys::upload_session(pool_id, &session.upload_id);
    let bytes =
        encode_control_state(ControlObjectKind::UploadSession, session).expect("encode session");
    store
        .put_if_absent(&key, bytes::Bytes::from(bytes))
        .await
        .expect("write session");
    if let Some(outcome) = outcome {
        let record = UploadOutcomePayload {
            namespace_id: session.namespace_id.clone(),
            upload_id: session.upload_id.clone(),
            outcome,
        };
        let bytes = encode_control_state(ControlObjectKind::UploadOutcome, &record)
            .expect("encode outcome");
        store
            .put_if_absent(
                &loonfs_objectstore::keys::upload_outcome(pool_id, &session.upload_id),
                bytes::Bytes::from(bytes),
            )
            .await
            .expect("write outcome");
    }
    key
}

/// Compares an opaque token with its golden fixture in `tests/golden/tokens`.
///
/// `UPDATE_GOLDEN=1` rewrites the fixture first.
#[cfg(test)]
pub(crate) fn assert_matches_golden_token(name: &str, actual: &str) {
    let path = std::path::Path::new(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden/tokens"))
        .join(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().expect("fixture parent dir"))
            .expect("create golden dir");
        std::fs::write(&path, actual).expect("write golden fixture");
    }
    assert!(
        path.exists(),
        "golden token `{name}` is missing; run with UPDATE_GOLDEN=1 to write it"
    );
    let expected = std::fs::read_to_string(&path).expect("read golden token");
    assert_eq!(expected, actual, "golden token `{name}` changed");
}

/// Returns the wall-clock reading at which a commit stamped at
/// `committed_at_ms` is one grace window old, so a retention advance measured
/// at that reading can pass the commit.
#[cfg(test)]
pub(crate) fn grace_elapsed_after(committed_at_ms: u64) -> u64 {
    committed_at_ms + crate::limits::GC_GRACE_WINDOW_MS
}

/// A writer ID and the wall-clock time that a test's operations run at.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriterAt {
    pub writer_id: WriterId,
    pub now_ms: u64,
}

impl WriterAt {
    /// Returns an operation clock that starts at the writer's time, on a
    /// standard monotonic timer.
    pub fn clock(&self) -> crate::time::OperationClock {
        crate::time::OperationClock::start(self.now_ms, std_timer())
    }
}

/// Returns the writer `writer_id` at `now_ms`.
pub fn writer_at(writer_id: &str, now_ms: u64) -> WriterAt {
    WriterAt {
        writer_id: WriterId::parse(writer_id).expect("a test writer id should parse"),
        now_ms,
    }
}

/// Returns the administrator proof of `engine`, an engine with no subject,
/// which needs no read for the proof.
pub fn administrator<S: ObjectStore, M>(
    engine: &crate::NamespaceEngine<S, M>,
) -> crate::Administrator {
    engine
        .find_administrator_without_read()
        .expect("a test engine without a subject needs no read for the proof")
}

/// Returns the administrator proof for `namespace_id` over `store`, from a
/// reader engine with no subject.
pub fn administrator_of<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
) -> crate::Administrator {
    administrator(&crate::NamespaceEngine::reader(namespace_store(
        store,
        namespace_id,
    )))
}

/// Returns the content head of `content_id` that commit validation reads,
/// from a view over `state` at its newest sequence above a first manifest
/// over `store`.
pub fn content_head<S: ObjectStore + ?Sized>(
    store: &S,
    state: &crate::metadata::MetadataState,
    content_id: &loonfs_types::ContentId,
) -> Option<u64> {
    use futures::FutureExt;
    let tail = crate::wal::ProjectedWalTail::from_rows(state.clone());
    let manifest = crate::segment::VerifiedMetadataSegments::initial(store);
    crate::metadata::MetadataView::in_memory(&manifest, &tail, None, state.indexed_seq())
        .content_head(content_id)
        .now_or_never()
        .expect("a view over a manifest without runs should answer without waiting")
        .expect("a view over a manifest without runs should not fail")
        .map(|head| head.size_bytes)
}

mod content_write;
pub mod kept_inodes;
pub mod ops;

use crate::engine::NamespaceWriterEngine;
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::store::NamespaceStore;
use crate::segment::{MetadataRunPolicy, MetadataSegmentCache};
use loonfs_objectstore::ObjectStore;
use loonfs_types::{ManifestNo, NamespaceId, PoolId, WallClock, WriterId};
use std::sync::Arc;

/// Returns `namespace_id`'s components over `store`, for a test whose caches,
/// clocks, write permits, and run policy don't matter.
///
/// The components are caches that keep nothing, the system clocks, 32
/// content write permits, 32 upload write permits, and the default run
/// policy.
pub fn namespace_store<S>(store: S, namespace_id: &NamespaceId) -> NamespaceStore<S> {
    NamespaceStore::new(
        store,
        namespace_id.clone(),
        Arc::new(MetadataSegmentCache::unshared(0)),
        Arc::new(crate::cache::HeadAndWalTailCache::unshared(0)),
        Arc::new(crate::cache::ObjectCache::unshared(0, 0)),
        Arc::new(crate::time::SystemWallClock),
        std_timer(),
        Arc::new(write_permits()),
        MetadataRunPolicy::default(),
        crate::limits::DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES,
        crate::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
    )
}

/// Returns the status of a new writer session of the namespace `demo`, in a
/// runtime whose head cache keeps nothing.
#[cfg(test)]
pub(crate) fn session_status() -> crate::publish::SharedWriterSessionStatus {
    crate::publish::SharedWriterSessionStatus::new(
        Arc::new(crate::cache::HeadAndWalTailCache::unshared(0)),
        NamespaceId::parse("demo").expect("a valid namespace ID"),
    )
}

/// Returns `pool_id`'s components over `store`, with the components of
/// [`namespace_store`].
pub fn pool_store<S>(store: S, pool_id: &PoolId) -> crate::PoolStore<S> {
    crate::PoolStore::new(
        store,
        pool_id.clone(),
        Arc::new(MetadataSegmentCache::unshared(0)),
        Arc::new(crate::cache::HeadAndWalTailCache::unshared(0)),
        Arc::new(crate::cache::ObjectCache::unshared(0, 0)),
        Arc::new(crate::time::SystemWallClock),
        std_timer(),
        Arc::new(write_permits()),
        MetadataRunPolicy::default(),
        crate::limits::DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES,
        crate::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
    )
}

/// The decoded-block budget of [`segment_cache`], large enough that no test
/// fixture evicts a block.
const TEST_SEGMENT_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// Returns an empty segment cache with a 64 MiB budget, for a test that
/// counts the requests of reads that find earlier blocks in the block cache,
/// as a runtime's reads do.
pub fn segment_cache() -> MetadataSegmentCache {
    MetadataSegmentCache::unshared(TEST_SEGMENT_CACHE_BYTES)
}

/// Returns the components of [`namespace_store`] with an empty
/// [`segment_cache`] in place of the cache that keeps nothing.
pub fn namespace_store_with_segment_cache<S>(
    store: S,
    namespace_id: &NamespaceId,
) -> NamespaceStore<S> {
    namespace_store_with_segment_cache_bytes(store, namespace_id, TEST_SEGMENT_CACHE_BYTES)
}

/// Returns the components of [`namespace_store`] with an empty segment
/// cache of `max_bytes` in place of the cache that keeps nothing.
///
/// It's for a test whose reads depend on the cache's budget, as the size of
/// a merge's loads does.
pub fn namespace_store_with_segment_cache_bytes<S>(
    store: S,
    namespace_id: &NamespaceId,
    max_bytes: usize,
) -> NamespaceStore<S> {
    NamespaceStore {
        segment_cache: Arc::new(MetadataSegmentCache::unshared(max_bytes)),
        ..namespace_store(store, namespace_id)
    }
}

/// Writes the member entry of `namespace_id` in `pool_id`'s member list, for
/// a test that writes a namespace's manifests without a create or fork call.
pub async fn write_member_entry<S: ObjectStore>(
    store: S,
    pool_id: &PoolId,
    namespace_id: &NamespaceId,
) {
    let namespace = namespace_store(store, namespace_id);
    namespace
        .write_member_entry(pool_id, &namespace.start_clock())
        .await
        .expect("write the member entry");
}

/// Does what a fork of `source` into `target` does through manifest 1, and
/// stops there: creates `source` when it has no manifest, folds it, takes the
/// temporary snapshot of its head, and publishes the target's manifest 1 with
/// a generated fork snapshot ID. Returns the temporary snapshot and manifest 1.
#[cfg(test)]
pub(crate) async fn half_done_fork<S: ObjectStore + Clone>(
    store: S,
    source: &NamespaceId,
    target: &NamespaceId,
    setup: &WriterAt,
) -> (
    loonfs_types::format::control::SnapshotPayload,
    loonfs_types::format::manifest::NamespaceManifestPayload,
) {
    use loonfs_types::format::control::{ForkBasis, SnapshotOwner};
    use loonfs_types::format::manifest::NamespaceManifestPayload;
    let fixture = NamespaceFixture::new(store, source, setup);
    let namespace = &fixture.namespace;
    if let crate::namespace::control::NewestManifest::Absent = namespace
        .find_newest_manifest(observed_now())
        .await
        .expect("find the source")
    {
        fixture.create().await.expect("create the source");
    }
    let manifest = fixture.folded_manifest().await.expect("fold the WAL tail");
    let clock = namespace.start_clock();
    let temporary = namespace
        .create_snapshot_record(
            SnapshotOwner::User {
                name: None,
                expires_at_ms: Some(
                    clock.request_at_ms() + crate::limits::OPERATION_SNAPSHOT_TTL_MS,
                ),
                deleted_at_ms: None,
            },
            manifest,
            &clock,
        )
        .await
        .map(|(record, _)| record)
        .expect("take the temporary snapshot");
    let source_manifest = namespace
        .load_manifest_by_no(temporary.snapshot_id.manifest_no())
        .await
        .expect("load the source manifest")
        .expect("the snapshot keeps its manifest");
    let manifest_1 = NamespaceManifestPayload::initial_fork(
        target.clone(),
        clock.request_at_ms(),
        loonfs_test_support::test_actor(),
        ForkBasis {
            manifest: temporary.manifest(),
            fork_point_seq: temporary.head_seq,
            source_snapshot_id: loonfs_types::SnapshotId::generate(
                temporary.snapshot_id.manifest_no(),
            ),
            forked_from_snapshot_id: temporary.snapshot_id.clone(),
            fork_point_snapshot_id: loonfs_types::SnapshotId::generate(loonfs_types::ManifestNo(1)),
            rebased_from: None,
        },
        source_manifest.payload(),
    );
    let published = namespace
        .with_namespace(target.clone())
        .publish_first_manifest(manifest_1, &clock)
        .await
        .expect("publish manifest 1");
    (temporary, published.manifest().payload().clone())
}

/// Publishes into `store` a successor of the newest manifest under that
/// manifest's writer epoch, with `folded_wal_no` set. Returns the planted
/// manifest.
///
/// A test uses it for one of two states. As a manifest that no session of
/// the epoch published, it stands for a corrupt store, because only the
/// session that claimed an epoch publishes under it, and the test checks
/// that LoonFS refuses the store. Taken out of the store and put again
/// later, it stands for the session's own manifest put whose outcome the
/// session hasn't recorded yet. A real fold
/// computes the manifest's run in a copy of the store, whose objects are the
/// files under `directory`, so the manifest lists the rows that a fold would,
/// and the run's segments are copied into `store`.
#[cfg(test)]
pub(crate) async fn plant_a_fold_of_the_newest_epoch<S: ObjectStore>(
    directory: &std::path::Path,
    store: &S,
    namespace_id: &NamespaceId,
    folded_wal_no: loonfs_types::WalNo,
) -> Held<LoadedManifest> {
    use loonfs_objectstore::ObjectStoreExtension;
    let copy = tempfile::tempdir().expect("tempdir");
    copy_directory(directory, copy.path());
    let copied = loonfs_objectstore::local_fs_store::LocalFsStore::new(copy.path()).expect("store");
    let folded = crate::publish::NamespaceCommitEngine::new(
        namespace_store(&copied, namespace_id),
        writer_at("fold-in-a-copy", 0).writer_id,
    )
    .fold()
    .await
    .expect("fold the copy");
    assert_eq!(
        folded.response.outcome,
        crate::FoldWalOutcome::Published,
        "the copy's tail has commits to fold"
    );
    // The planted manifest refers to the fold's segments alone, so the fold
    // must have written no other object that a manifest refers to, such as
    // a content object that it assembled from inline content.
    let before: std::collections::BTreeSet<_> = store
        .list_prefix("")
        .await
        .expect("list the store")
        .into_iter()
        .collect();
    let written: Vec<_> = copied
        .list_prefix("")
        .await
        .expect("list the copy")
        .into_iter()
        .filter(|key| !before.contains(key))
        .collect();
    let namespace_keys = [
        loonfs_objectstore::keys::metadata_segment_prefix(namespace_id),
        loonfs_objectstore::keys::metadata_manifest_prefix(namespace_id),
        loonfs_objectstore::keys::wal_prefix(namespace_id),
    ];
    assert!(
        written.iter().all(|key| namespace_keys
            .iter()
            .any(|prefix| key.starts_with(prefix.as_str()))),
        "the fold wrote objects other than segments, manifests and its fence: {written:?}"
    );
    let fold = folded.current.manifest().payload().clone();
    for run in &fold.runs {
        for segment in &run.segments {
            let key = loonfs_objectstore::keys::metadata_segment_object_key(segment);
            if store.head(&key).await.expect("head").is_none() {
                let bytes = copied.get(&key, None).await.expect("get").expect("segment");
                store
                    .put_if_absent(&key, bytes)
                    .await
                    .expect("copy the segment");
            }
        }
    }
    let namespace = namespace_store(store, namespace_id);
    let newest = namespace
        .load_current_basis(observed_now())
        .await
        .expect("the newest manifest");
    let payload = loonfs_types::format::manifest::NamespaceManifestPayload {
        runs: fold.runs,
        next_run_no: fold.next_run_no,
        head_seq: fold.head_seq,
        activity: fold.activity,
        folded_wal_no,
        ..newest.manifest().payload().clone()
    };
    match namespace
        .publish_manifest_from(
            payload,
            crate::manifest::publish::AddedSegments::WrittenUnderClock,
            &namespace.start_clock(),
            Some(&newest),
        )
        .await
        .expect("plant the fold's manifest")
    {
        crate::manifest::publish::ManifestPublicationOutcome::Published(planted) => planted,
        crate::manifest::publish::ManifestPublicationOutcome::Lost(_) => {
            panic!("nothing else publishes while a test plants a manifest")
        }
    }
}

/// Copies the directory `from` into `to`.
#[cfg(test)]
fn copy_directory(from: &std::path::Path, to: &std::path::Path) {
    for entry in std::fs::read_dir(from).expect("read the directory") {
        let entry = entry.expect("directory entry");
        let target = to.join(entry.file_name());
        if entry.file_type().expect("entry file type").is_dir() {
            std::fs::create_dir_all(&target).expect("create the copied directory");
            copy_directory(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), &target).expect("copy the file");
        }
    }
}

/// Writes the fork snapshot that `manifest_1`, a fork's manifest 1, records,
/// as a call that finished the fork would.
#[cfg(test)]
pub(crate) async fn write_fork_snapshot<S: ObjectStore>(
    store: &S,
    manifest_1: &loonfs_types::format::manifest::NamespaceManifestPayload,
) {
    use loonfs_types::format::control::{SnapshotOwner, SnapshotPayload};
    let basis = manifest_1.fork_basis.as_ref().expect("a fork basis");
    crate::snapshot::record::write_snapshot_record(
        store,
        &SnapshotPayload {
            snapshot_id: basis.source_snapshot_id.clone(),
            namespace_id: basis.manifest.owner_namespace_id.clone(),
            head_seq: basis.manifest.head_seq,
            payload_digest: basis.manifest.payload_digest.clone(),
            created_at_ms: manifest_1.created_at_ms,
            owner: SnapshotOwner::Fork {
                target_namespace_id: manifest_1.namespace_id.clone(),
            },
        },
        &crate::time::OperationClock::start(manifest_1.created_at_ms, std_timer()),
    )
    .await
    .expect("write the fork snapshot");
}

/// Returns the snapshot records of `namespace_id` in ID order, after checking
/// that each one is a deleted user snapshot, as a failed snapshot creation
/// leaves its record.
#[cfg(test)]
pub(crate) async fn deleted_snapshot_records<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<loonfs_types::format::control::SnapshotPayload> {
    use loonfs_objectstore::ObjectStoreExtension;
    let keys = store
        .list_prefix(&loonfs_objectstore::keys::snapshot_prefix(namespace_id))
        .await
        .expect("list the snapshot records");
    let mut records = Vec::with_capacity(keys.len());
    for key in keys {
        let record = crate::snapshot::record::load_snapshot_record_at_key(store, &key)
            .await
            .expect("load a listed snapshot record")
            .state;
        std::assert_matches!(
            record.owner,
            loonfs_types::format::control::SnapshotOwner::User {
                deleted_at_ms: Some(_),
                ..
            },
            "a failed creation leaves a deleted user snapshot at `{key}`"
        );
        records.push(record);
    }
    records
}

/// Returns the pool that the current manifest of `namespace_id` records, for a
/// test that builds the key of a content object or an upload record.
pub async fn load_pool_id<S: ObjectStore>(store: S, namespace_id: &NamespaceId) -> PoolId {
    namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("the namespace should have a current manifest")
        .payload()
        .pool_id
        .clone()
}

/// Returns the layout that the current view of `namespace_id` (its current
/// manifest and WAL tail) records for the chain `content_id`, for a test that
/// checks a layout's creator or extents.
pub async fn content_layout<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
    content_id: &loonfs_types::ContentId,
) -> Option<loonfs_types::ContentLayout> {
    namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("load the current view")
        .metadata_view()
        .content_layout(content_id)
        .await
        .expect("look up the layout")
        .map(|row| row.layout)
}

/// Lists, in key order, the keys of the span objects of the chain
/// `content_id` under the prefix of `pool_id`.
///
/// A span object's key is random, so a test that checks which objects the
/// writes of a chain's pieces stored finds them by listing, or through the
/// layout that lists them.
pub async fn span_object_keys<S: ObjectStore + ?Sized>(
    store: &S,
    pool_id: &PoolId,
    content_id: &loonfs_types::ContentId,
) -> Vec<String> {
    use loonfs_objectstore::ObjectStoreExtension;
    let chain = format!(
        "{}-",
        loonfs_objectstore::keys::content_blob(pool_id, content_id)
    );
    let mut keys: Vec<_> = store
        .list_prefix(&loonfs_objectstore::keys::content_prefix(pool_id))
        .await
        .expect("list the pool's content objects")
        .into_iter()
        .filter(|key| key.starts_with(&chain))
        .collect();
    keys.sort();
    keys
}

/// Lists the keys of the WAL objects of `namespace_id` that are commit
/// objects, which a collection deletes once they're folded and old enough.
/// The fences that the listing leaves out stay.
pub async fn commit_wal_keys<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> Vec<String> {
    use futures::TryStreamExt;
    store
        .list_entries_from_stream(&loonfs_objectstore::keys::wal_prefix(namespace_id), None)
        .try_filter_map(|entry| {
            futures::future::ready(Ok((entry.size_bytes
                > loonfs_types::format::wal::MAX_FENCE_BYTES as u64)
                .then_some(entry.key)))
        })
        .try_collect()
        .await
        .expect("list the WAL")
}

/// Returns the read context of the head of `namespace_id`, which a read
/// anchor loads, and panics unless the namespace is active.
pub async fn read_context<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
) -> crate::RuntimeReadContext {
    let anchor = namespace_store(store, namespace_id)
        .load_read_anchor(observed_now())
        .await
        .expect("the namespace should load");
    crate::RuntimeReadContext::new(&anchor.held_basis(), None)
        .expect("the namespace should be active")
}

/// Returns the read context of the current manifest of `namespace_id`.
///
/// The context has the manifest's own head and no WAL tail, so the load
/// reads what a load of the current manifest reads. The call panics unless
/// the namespace is active.
pub async fn manifest_context<S: ObjectStore>(
    store: S,
    namespace_id: &NamespaceId,
) -> crate::RuntimeReadContext {
    namespace_store(store, namespace_id)
        .load_manifest_context()
        .await
        .expect("the namespace should be active")
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Returns the read context of the namespace's current manifest, as
    /// [`manifest_context`] does, or the error that loading the manifest or
    /// building the context returns.
    pub async fn load_manifest_context(&self) -> crate::Result<crate::RuntimeReadContext> {
        let current = self.load_current_basis(observed_now()).await?;
        let basis = current.with_head(crate::namespace::state::NamespaceReadState::from(
            current.manifest().payload(),
        ));
        crate::RuntimeReadContext::new(&basis, None)
    }
}

/// Publications that a test makes in a writer session's publication lane
/// while the session's engine is busy, as the session's runtime publishes a
/// fold or a window change beside a commit.
impl<S: ObjectStore> NamespaceStore<S> {
    /// Folds the WAL tail from `position` as one publication of `lane`, the
    /// lane of the writer session that `position` belongs to (see
    /// [`NamespaceStore::write_fold_segments`] and
    /// [`NamespaceStore::publish_fold_in_turn`]).
    pub async fn fold_wal_tail_in_lane(
        &self,
        position: &crate::commit::publish_view::WriterPosition,
        lane: &crate::publish::PublicationLane,
        clock: &crate::time::OperationClock,
    ) -> crate::Result<crate::FoldedWalTail> {
        let writes = match self.write_fold_segments(position, clock).await? {
            crate::FoldWriteOutcome::AlreadyFolded(folded) => return Ok(folded),
            crate::FoldWriteOutcome::Written(writes) => writes,
        };
        let mut guard = lane.lock().await;
        let turn = guard
            .turn()
            .expect("a fold publishes in the lane of a session with its epoch");
        assert_eq!(
            turn.writer().writer_epoch,
            position.read_basis().head.writer_epoch,
            "a fold publishes in the lane of the session that its position belongs to"
        );
        Box::pin(self.publish_fold_in_turn(turn, writes, clock)).await
    }

    /// Publishes a manifest that changes nothing but the retention window as
    /// one publication of `lane`, the lane of a writer session that has its
    /// epoch, and returns it. The new window is one millisecond longer than
    /// the current one, or twice the grace window when the namespace has none.
    pub async fn change_retention_window_in_lane(
        &self,
        lane: &crate::publish::PublicationLane,
    ) -> Held<LoadedManifest> {
        let mut guard = lane.lock().await;
        let turn = guard
            .turn()
            .expect("a window change publishes in the lane of a session with its epoch");
        let window = next_retention_window(turn.basis().manifest().payload());
        let changed = self
            .set_retention_window_in_turn(turn, window)
            .await
            .expect("change the retention window");
        assert_eq!(
            changed.basis,
            crate::publish::UnitBasis::Store,
            "a new window publishes a manifest"
        );
        lane.session_status()
            .recorded()
            .expect("the session records the manifest it published")
    }
}

/// An install that a test makes in a writer session's publication lane.
impl<S: ObjectStore> NamespaceStore<S> {
    /// Installs `build`, a build result of either kind, as one publication
    /// of `lane`, the lane of a writer session that has its epoch. The
    /// install checks the build's outputs with their HEADs (see
    /// [`NamespaceStore::verify_build`]), and publishes in a turn of the lane
    /// (see [`NamespaceStore::install_in_turn`]).
    pub async fn install_in_lane(
        &self,
        lane: &crate::publish::PublicationLane,
        build: crate::Build,
    ) -> crate::Result<crate::publish::UnitReport<crate::InstallTurnOutcome>> {
        let verified = match self.verify_build(build).await? {
            Ok(verified) => verified,
            Err(refusal) => {
                return Ok(crate::publish::UnitReport::from_store(
                    crate::InstallTurnOutcome::Refused(refusal),
                ))
            }
        };
        let mut guard = lane.lock().await;
        let turn = guard
            .turn()
            .expect("a build result installs in the lane of a session with its epoch");
        self.install_in_turn(turn, &verified).await
    }
}

/// Returns a retention window one millisecond longer than the one that
/// `payload` records, or twice the grace window when it records none, so a
/// change to it always publishes a manifest at the same head.
fn next_retention_window(
    payload: &loonfs_types::format::manifest::NamespaceManifestPayload,
) -> Option<loonfs_types::RetentionWindow> {
    let window_ms = payload
        .retention_window_ms
        .map_or(2 * crate::limits::GC_GRACE_WINDOW_MS, |window| {
            window.get() + 1
        });
    loonfs_types::RetentionWindow::new(window_ms).ok()
}

impl<S: ObjectStore + Clone> NamespaceStore<S> {
    /// Deletes the namespace in a new writer session of `writer_id`, which
    /// claims the namespace first, as another process's deletion would.
    pub async fn delete_in_new_session(
        &self,
        writer_id: &loonfs_types::WriterId,
    ) -> crate::Result<loonfs_types::DeleteNamespaceResponse> {
        let administrator = administrator_of(self.store.clone(), &self.namespace_id);
        crate::publish::NamespaceCommitEngine::new(self.clone(), writer_id.clone())
            .delete_namespace_alone(&administrator, Default::default())
            .await
    }
}

/// Returns the inode ID of the item visible at `absolute_path` in the
/// namespace's current view, for a test that needs the ID a commit generated.
#[cfg(test)]
pub(crate) async fn visible_inode_id<S: loonfs_objectstore::ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    absolute_path: &str,
) -> loonfs_types::InodeId {
    namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("load the current view")
        .resolve_path(
            absolute_path,
            loonfs_types::options::AttributeInclusion::Omit,
            &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
        )
        .await
        .expect("a visible path")
        .inode_id
}

/// Returns the components of [`namespace_store`] with `wall_clock` as their
/// wall clock, for a test that sets the time its operations record.
pub fn namespace_store_with_wall_clock<S>(
    store: S,
    namespace_id: &NamespaceId,
    wall_clock: Arc<dyn WallClock>,
) -> NamespaceStore<S> {
    NamespaceStore {
        wall_clock,
        ..namespace_store(store, namespace_id)
    }
}

/// A wall clock that always reads the same time.
#[derive(Debug)]
struct FixedWallClock(u64);

impl WallClock for FixedWallClock {
    fn now_ms(&self) -> u64 {
        self.0
    }
}

/// One namespace that a test writes to, with one writer session.
///
/// The fixture has the namespace's components, whose wall clock reads one
/// fixed time, the writer ID that its commits record, and the writer session
/// that its commits and its maintenance publish through.
///
/// [`NamespaceFixture::with_segment_cache`] and
/// [`NamespaceFixture::with_run_policy`] start a new session, which claims
/// the namespace again, so a clone taken before the rebuild keeps the old
/// session, which the new session's claim fences. The writer engine that
/// [`NamespaceFixture::engine`] returns (for a fork, a deletion or a create)
/// publishes through a session of its own, so a manifest that it publishes
/// fences the fixture's session.
#[derive(Debug, Clone)]
pub struct NamespaceFixture<S> {
    /// The namespace's components, which the session publishes with. A
    /// fixture with other components is a new fixture (see
    /// [`NamespaceFixture::writer`]), so the session never publishes with
    /// components that the fixture no longer has.
    namespace: NamespaceStore<S>,
    /// The writer that the session claims the namespace for.
    writer_id: WriterId,
    /// The fixture's writer session, which every clone of the fixture
    /// shares. The session claims the namespace at its first publication
    /// and publishes under that epoch after it, as a runtime's session does,
    /// so another session that publishes claims the namespace and fences
    /// this one. The mutex is a `tokio` one because a unit keeps the session
    /// across its requests to the store.
    session: Arc<tokio::sync::Mutex<crate::publish::NamespaceCommitEngine<S>>>,
}

impl<S: ObjectStore + Clone> NamespaceFixture<S> {
    /// Returns a fixture over `store` whose clock reads `writer.now_ms` and
    /// whose writer is `writer.writer_id`, with the other components of
    /// [`namespace_store`].
    pub fn new(store: S, namespace_id: &NamespaceId, writer: &WriterAt) -> Self {
        Self::writer(
            namespace_store_with_wall_clock(
                store,
                namespace_id,
                Arc::new(FixedWallClock(writer.now_ms)),
            ),
            writer.writer_id.clone(),
        )
    }

    /// Returns a fixture over `namespace`, with its components and clocks,
    /// whose writer is `writer_id`, as [`NamespaceWriterEngine::writer`]
    /// returns an engine.
    pub fn writer(namespace: NamespaceStore<S>, writer_id: WriterId) -> Self {
        let session =
            crate::publish::NamespaceCommitEngine::new(namespace.clone(), writer_id.clone());
        Self {
            namespace,
            writer_id,
            session: Arc::new(tokio::sync::Mutex::new(session)),
        }
    }

    /// Returns the fixture with an empty [`segment_cache`] in place of the
    /// cache that keeps nothing, and a new writer session over it.
    pub fn with_segment_cache(self) -> Self {
        Self::writer(
            NamespaceStore {
                segment_cache: Arc::new(segment_cache()),
                ..self.namespace
            },
            self.writer_id,
        )
    }

    /// Returns the fixture with `run_policy` in place of the namespace's run
    /// policy, and a new writer session over it.
    pub fn with_run_policy(self, run_policy: MetadataRunPolicy) -> Self {
        Self::writer(
            NamespaceStore {
                run_policy,
                ..self.namespace
            },
            self.writer_id,
        )
    }

    /// Returns the namespace's components.
    pub fn namespace(&self) -> &NamespaceStore<S> {
        &self.namespace
    }

    /// Returns the writer that the fixture's session claims the namespace
    /// for.
    pub fn writer_id(&self) -> &WriterId {
        &self.writer_id
    }

    /// Returns a writable engine over the fixture's namespace, which commits
    /// as the fixture's writer at the fixture's time.
    pub fn engine(&self) -> NamespaceWriterEngine<S> {
        NamespaceWriterEngine::writer(self.namespace.clone(), self.writer_id.clone())
    }

    /// Locks the fixture's writer session, for a test that publishes through
    /// it directly. Every other publication of the fixture waits until the
    /// caller drops the guard, so a test that keeps the guard and then calls
    /// one of the fixture's commits or folds deadlocks.
    pub(crate) async fn session(
        &self,
    ) -> tokio::sync::MutexGuard<'_, crate::publish::NamespaceCommitEngine<S>> {
        self.session.lock().await
    }

    /// Returns the manifest that covers the namespace's WAL tail, folded
    /// through the fixture's writer session.
    ///
    /// The returned manifest includes the manifest boundary that the fold
    /// read, which is the basis that a snapshot of the current head keeps. A
    /// namespace without an unfolded WAL object returns its current manifest
    /// without a fold.
    pub async fn folded_manifest(&self) -> crate::Result<Held<LoadedManifest>> {
        let anchor = self
            .namespace
            .load_live_read_anchor(self.namespace.start_clock().observe())
            .await?;
        if anchor.current_manifest().folded_wal_no() == anchor.read_state.wal_no {
            // Nothing to fold, so the snapshot keeps the current manifest, and
            // the session doesn't claim the namespace for it.
            return Ok(anchor.held().clone());
        }
        Ok(self.session().await.fold().await?.current)
    }

    /// Returns a read context of the namespace through a verified snapshot of
    /// its head, as a merge reads its fork: the fixture's session folds the
    /// WAL tail first when it has a commit, and the snapshot doesn't expire.
    pub async fn snapshot_read_context(&self) -> crate::Result<crate::RuntimeReadContext> {
        let folded = self.folded_manifest().await?;
        let snapshot = self
            .engine()
            .create_verified_snapshot(None, None, folded)
            .await?;
        let anchor = self.namespace.load_read_anchor(observed_now()).await?;
        let live = crate::RuntimeReadContext::new(&anchor.held_basis(), None)?;
        let basis = self
            .namespace
            .load_snapshot_read_basis(live.read_basis().head(), &snapshot.record().snapshot_id)
            .await?;
        Ok(crate::RuntimeReadContext::at_snapshot(basis, live))
    }

    /// Returns the fork of the namespace's head into `target`, as the
    /// runtime builds it. For a free target, it folds the WAL tail of the
    /// namespace, a fork's source, through the fixture's writer session, and
    /// takes the verified temporary snapshot of the folded manifest that the
    /// fork is built from. The snapshot expires `OPERATION_SNAPSHOT_TTL_MS`
    /// after the call starts, before the fold, as the runtime's snapshot
    /// does. For an initializing target, it takes no snapshot.
    pub async fn fork_head(
        &self,
        target: crate::control::ForkTarget,
    ) -> crate::Result<crate::control::ForkHead> {
        let target = match target {
            crate::control::ForkTarget::Free(target) => target,
            crate::control::ForkTarget::Initializing(target) => {
                return Ok(crate::control::ForkHead::Finish(target))
            }
        };
        let expires_at_ms = self
            .namespace
            .start_clock()
            .request_at_ms()
            .saturating_add(crate::limits::OPERATION_SNAPSHOT_TTL_MS);
        let folded = self.folded_manifest().await?;
        let snapshot = self
            .engine()
            .create_verified_snapshot(None, Some(expires_at_ms), folded)
            .await?;
        Ok(crate::control::ForkHead::Start { target, snapshot })
    }

    /// Runs one metadata compaction unit planned from the position of the
    /// fixture's writer session, and publishes it in the session's
    /// publication lane, without a cancellation.
    pub async fn compact_from_current(&self) -> crate::Result<crate::CompactionUnitOutcome> {
        self.engine()
            .compact_in_session(&mut *self.session().await)
            .await
    }

    /// Runs metadata compaction units under [`one_delta_run_policy`] until no
    /// unit is due, and returns the manifest number at the end and how many
    /// units published.
    ///
    /// The units end with one base run in each family group that has rows.
    pub async fn compact_every_group(&self) -> (ManifestNo, usize) {
        self.drain_compaction(one_delta_run_policy()).await
    }

    /// Runs metadata compaction units planned under `policy` through the
    /// fixture's writer session until no unit is due, and returns the
    /// manifest number at the end and how many units published.
    pub async fn drain_compaction(&self, policy: MetadataRunPolicy) -> (ManifestNo, usize) {
        let engine = NamespaceWriterEngine::writer(
            NamespaceStore {
                run_policy: policy,
                ..self.namespace.clone()
            },
            self.writer_id.clone(),
        );
        let mut published = 0;
        loop {
            let outcome = engine
                .compact_in_session(&mut *self.session().await)
                .await
                .expect("compaction step");
            match outcome {
                crate::CompactionUnitOutcome::Published { .. } => published += 1,
                crate::CompactionUnitOutcome::Refused(_) => continue,
                other => {
                    std::assert_matches!(
                        other,
                        crate::CompactionUnitOutcome::NotNeeded,
                        "an admitted unit should publish or find nothing"
                    );
                    let manifest_no = self
                        .namespace
                        .load_current_manifest()
                        .await
                        .expect("read metadata manifest")
                        .manifest()
                        .manifest_no;
                    return (manifest_no, published);
                }
            }
        }
    }

    /// Publishes a manifest through the fixture's writer session that changes
    /// nothing but the retention window, and returns it. The new window is
    /// one millisecond longer than the current one, or twice the grace window
    /// when the namespace has none, so every call publishes a manifest at the
    /// same head.
    pub async fn change_retention_window(&self) -> Held<LoadedManifest> {
        let window = next_retention_window(
            self.namespace
                .load_current_manifest()
                .await
                .expect("current manifest")
                .payload(),
        );
        let mut session = self.session().await;
        let changed = session
            .set_retention_window(window)
            .await
            .expect("change the retention window");
        assert_eq!(
            changed.basis,
            crate::publish::UnitBasis::Store,
            "a new window publishes a manifest"
        );
        session
            .session_status()
            .recorded()
            .expect("the session records the manifest it published")
    }
}

/// The default run policy with a delta run limit of one, under which every
/// family group with a delta run has a compaction unit due.
pub fn one_delta_run_policy() -> MetadataRunPolicy {
    MetadataRunPolicy {
        max_delta_runs: std::num::NonZeroUsize::MIN,
        ..MetadataRunPolicy::default()
    }
}

impl<S: ObjectStore + Clone> NamespaceWriterEngine<S> {
    /// Folds the WAL tail through a new commit engine of this engine's
    /// writer, whose session claims the writer epoch before it folds (see
    /// [`crate::publish::NamespaceCommitEngine::fold`]).
    pub async fn fold_in_new_session(&self) -> crate::Result<crate::FoldedWalTail> {
        self.commit_engine().fold().await
    }
}

impl<S> NamespaceStore<S> {
    /// Returns this store with an inline threshold of 0, so that each of its
    /// folds writes every chain with new bytes to a content object, for a
    /// test whose subject is that object.
    pub fn folding_to_objects(mut self) -> Self {
        self.inline_content_threshold_bytes = 0;
        self
    }
}

impl<S: ObjectStore + Clone> NamespaceStore<S> {
    /// Folds the WAL tail through a new commit engine of the writer
    /// `test-writer`, as [`NamespaceWriterEngine::fold_in_new_session`] does
    /// for a test that has no writer of its own.
    pub async fn fold_as_test_writer(&self) -> crate::Result<crate::FoldedWalTail> {
        NamespaceWriterEngine::writer(self.clone(), writer_at("test-writer", 0).writer_id)
            .fold_in_new_session()
            .await
    }
}

impl<S: ObjectStore> NamespaceWriterEngine<S> {
    /// Builds one metadata compaction unit planned from the manifest of
    /// `position`, without a cancellation.
    pub async fn build_compaction_from(
        &self,
        position: &crate::commit::publish_view::WriterPosition,
    ) -> crate::error::Result<crate::CompactionBuildOutcome> {
        let basis = self.namespace.load_publication_basis(position).await?;
        self.build_metadata_compaction_unit(
            basis.manifest(),
            &crate::compaction::MaintenanceCancellation::default(),
        )
        .await
    }

    /// Runs one metadata compaction unit planned from `position`, and
    /// installs it as one publication of `lane`, the lane of the writer
    /// session that `position` belongs to, without a cancellation.
    pub async fn compact_in_lane(
        &self,
        position: &crate::commit::publish_view::WriterPosition,
        lane: &crate::publish::PublicationLane,
    ) -> crate::error::Result<crate::CompactionUnitOutcome> {
        let (build, report) = match self.build_compaction_from(position).await? {
            crate::CompactionBuildOutcome::Ended(outcome) => return Ok(outcome),
            crate::CompactionBuildOutcome::Built { build, report } => (build, report),
        };
        let verified = match self
            .namespace
            .verify_build(crate::Build::Compaction(build.clone()))
            .await?
        {
            Ok(verified) => verified,
            Err(refusal) => return Ok(crate::CompactionUnitOutcome::Refused(refusal)),
        };
        let mut guard = lane.lock().await;
        let turn = guard
            .turn()
            .expect("a compaction unit publishes in the lane of a session with its epoch");
        assert_eq!(
            turn.writer().writer_epoch,
            position.read_basis().head.writer_epoch,
            "a compaction unit publishes in the lane of the session that its position belongs to"
        );
        let installed = self.namespace.install_in_turn(turn, &verified).await?;
        Ok(crate::CompactionUnitOutcome::installed(
            build.summary(),
            report,
            &installed.value,
        ))
    }

    /// Runs one metadata compaction unit planned from the position of
    /// `session`, a writer session of this namespace, and installs it in the
    /// session's publication lane, without a cancellation.
    pub async fn compact_in_session<T: ObjectStore>(
        &self,
        session: &mut crate::publish::NamespaceCommitEngine<T>,
    ) -> crate::error::Result<crate::CompactionUnitOutcome> {
        let position = session.load_position_alone().await?;
        let (build, report) = match self.build_compaction_from(&position).await? {
            crate::CompactionBuildOutcome::Ended(outcome) => return Ok(outcome),
            crate::CompactionBuildOutcome::Built { build, report } => (build, report),
        };
        self.namespace
            .install_compaction_in_lane(build, report, &session.publication_lane())
            .await
    }
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Installs `build`, a compaction unit's build result whose build wrote
    /// `report`, as one publication of `lane`, the lane of a writer session
    /// of this namespace that keeps its writer epoch, by checking the build's
    /// outputs with their HEADs and publishing in a turn of the lane, and
    /// returns how the unit ended.
    pub async fn install_compaction_in_lane(
        &self,
        build: crate::CompactionBuild,
        report: crate::CompactionBuildReport,
        lane: &crate::publish::PublicationLane,
    ) -> crate::error::Result<crate::CompactionUnitOutcome> {
        let installed = self
            .install_in_lane(lane, crate::Build::Compaction(build.clone()))
            .await?;
        Ok(crate::CompactionUnitOutcome::installed(
            build.summary(),
            report,
            &installed.value,
        ))
    }
}

/// Makes `candidate` a merge of `record` from a fork made at
/// `fork_point_seq`.
///
/// The candidate's create operations make the inodes that
/// `created_inode_ids` lists by operation index. This is a hook for a test
/// outside this crate that publishes a merge without the merge planner.
pub fn merge_candidate(
    candidate: crate::commit::engine::CommitCandidate,
    record: loonfs_types::format::wal::MergeRecord,
    fork_point_seq: loonfs_types::CommitSeq,
    created_inode_ids: std::collections::BTreeMap<usize, loonfs_types::InodeId>,
) -> crate::commit::engine::CommitCandidate {
    candidate.with_merge(record, fork_point_seq, created_inode_ids)
}

/// A merge's commit apart from its prepared content: the intent's
/// operations and preconditions, and the fork's merge record, fork point,
/// and IDs of the inodes that the creates make.
pub type MergeCommitParts = (
    crate::publish::CommitIntent,
    Option<(
        loonfs_types::format::wal::MergeRecord,
        loonfs_types::CommitSeq,
        std::collections::BTreeMap<usize, loonfs_types::InodeId>,
    )>,
);

/// Returns what a merge's commit does, for a test that compares two plans.
///
/// The candidate's prepared content is left out, because its order isn't
/// fixed.
pub fn merge_commit_parts(candidate: &crate::commit::engine::CommitCandidate) -> MergeCommitParts {
    (
        candidate.intent().clone(),
        candidate.merge().map(|merge| {
            (
                merge.record.clone(),
                merge.fork_point_seq,
                merge.created_inode_ids.clone(),
            )
        }),
    )
}
