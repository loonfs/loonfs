//! A cold directory page over a compacted run overlaps its segment reads.
//!
//! The shipped segment target is 8 MiB of decoded rows, so a compacted run
//! only splits into many segments at a scale no test can write in seconds.
//! These tests narrow the rows per compacted segment of the writer's
//! compaction units. Everything else (folds,
//! compaction planning, and the page read) uses the shipped path.

use crate::publish::{CommitCandidate, CommitIntent, FilesystemOperation, InlineContent};
use crate::{DestinationBehavior, LoonFs, NamespaceId, SharedObjectStore};
use loonfs_core::test_support::STORE_READS_IN_FLIGHT;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{namespace_id, page_limit};
use loonfs_test_support::stores::{
    ConcurrencyWatchStore, KeyPredicate, LatencyStore, RecordingStore,
};
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::{
    AbsolutePath, AccessGrants, AccessRight, AccessRights, CommitId, ContentId, PrincipalId,
    PrincipalSet, SnapshotId, Subject,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// Files in the listed directory; the page reads the first half.
const FILES: usize = 2000;
const PAGE: usize = 1000;
/// Committed and folded batches the compaction rewrites into one run.
const BATCHES: usize = 8;
/// About eleven compacted segments per family for `FILES` rows.
const ROWS_PER_SEGMENT: usize = 200;

async fn family_keys(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
    family: MetadataRowFamily,
) -> (usize, BTreeSet<String>) {
    let manifest = loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("load manifest");
    let runs = &manifest.payload().runs;
    let family_runs = runs
        .iter()
        .filter(|run| run.segments.iter().any(|segment| segment.family == family))
        .count();
    let keys = runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| segment.family == family)
        .map(metadata_segment_object_key)
        .collect();
    (family_runs, keys)
}

/// Creates a directory of `FILES` files whose rows a compaction rewrites
/// into one run, and returns the ID of a snapshot taken before that
/// compaction, so the snapshot's manifest references none of the run's
/// segments. When `viewer` is set, the files are committed as its subject,
/// and the subject is granted its rights on the root and on every file.
async fn create_compacted_directory(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
    viewer: Option<(&Subject, AccessRights)>,
) -> SnapshotId {
    let actor = loonfs_test_support::test_actor();
    let subject = viewer.map(|(subject, _)| subject);
    let grants = AccessGrants::new(
        viewer
            .into_iter()
            .flat_map(|(subject, rights)| {
                subject
                    .principals
                    .iter()
                    .map(move |principal| (principal.clone(), rights))
            })
            .collect(),
    )
    .expect("grants");
    let writer = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("compacted-page-writer"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .run_policy(loonfs_core::test_support::one_delta_run_policy())
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    writer.narrow_segment_row_budget(NonZeroUsize::new(ROWS_PER_SEGMENT).expect("nonzero"));
    writer
        .create_namespace(namespace_id)
        .await
        .expect("namespace");
    if subject.is_some() {
        crate::test_support::set_root_access(
            &writer,
            namespace_id,
            AccessGrants::new(
                grants
                    .iter()
                    .map(|(principal, rights)| (principal.clone(), rights))
                    .chain([(
                        PrincipalId::parse("prn_administrator").expect("principal"),
                        AccessRights::ADMIN,
                    )])
                    .collect(),
            )
            .expect("root grants"),
        )
        .await;
    }
    let writer = match subject {
        Some(subject) => writer.with_context(subject.clone().into()),
        None => writer,
    };
    let namespace = writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace");
    namespace
        .create_directory("/directory")
        .await
        .expect("directory");
    let per_batch = FILES / BATCHES;
    for batch in 0..BATCHES {
        let content = InlineContent::new(
            ContentId::generate(),
            bytes::Bytes::new(),
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let content_ref = content.content_ref();
        // Permuted names spread the first page across every batch, so the
        // page's inodes span the whole compacted run.
        let operations = (batch * per_batch..(batch + 1) * per_batch)
            .flat_map(|index| {
                let path =
                    AbsolutePath::parse(format!("/directory/file-{:04}", (index * 37) % FILES))
                        .expect("file path");
                let put = FilesystemOperation::PutFile {
                    path: path.clone(),
                    content: loonfs_types::FileContent::Ref(content_ref.clone()),
                    behavior: DestinationBehavior::NoReplace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                };
                let access = subject.map(|_| FilesystemOperation::UpdateAccess {
                    path,
                    boundary: false,
                    grants: grants.clone(),
                    expected_inode_id: None,
                    expected_access_revision_no: None,
                });
                std::iter::once(put).chain(access)
            })
            .collect();
        namespace
            .commit_candidate(CommitCandidate::with_inline_content(
                CommitIntent {
                    commit_id: CommitId::generate(),
                    actor_id: actor.clone(),
                    subject: None,
                    message: None,
                    operations,
                    preconditions: Vec::new(),
                },
                Vec::new(),
                vec![content],
            ))
            .await
            .expect("file batch");
        namespace.fold_wal().await.expect("fold file batch");
    }
    let snapshot = namespace
        .with_context(crate::Context::Service)
        .create_snapshot()
        .await
        .expect("snapshot before the compaction");
    let report = namespace
        .maintain_metadata(&crate::MaintenanceCancellation::new())
        .await
        .expect("compact metadata");
    assert_eq!(report.outcome, crate::MetadataMaintenanceOutcome::CaughtUp);
    snapshot.snapshot_id
}

/// Checks that a page of a compacted directory reports each file's revision
/// from the directory's binding rows, and reads no segment of the
/// `revisions` family.
#[tokio::test]
async fn a_compacted_directory_page_reads_no_revision_segment() {
    let temporary = tempdir().expect("temporary directory");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(temporary.path()).expect("store"));
    let namespace_id = namespace_id("compacted-directory-page");
    create_compacted_directory(&store, &namespace_id, None).await;
    let (_, revision_keys) =
        family_keys(&store, &namespace_id, MetadataRowFamily::FileRevisions).await;
    let (_, binding_keys) =
        family_keys(&store, &namespace_id, MetadataRowFamily::DirentryBindings).await;
    assert!(revision_keys.len() >= 8, "{} segments", revision_keys.len());
    let recording = Arc::new(RecordingStore::metadata_segments(store));
    let reader = LoonFs::builder_with_store(recording.clone(), crate::Context::Service)
        .read_only()
        .build()
        .await
        .expect("reader");
    let page = reader
        .namespace(&namespace_id)
        .list("/directory")
        .page_limit(page_limit(PAGE))
        .page()
        .await
        .expect("page");
    assert_eq!(page.entries.len(), PAGE);
    assert!(page
        .entries
        .iter()
        .all(|entry| entry.revision_no() == Some(crate::RevisionNo(1))));
    let reads = recording.take_get_keys();
    assert!(
        reads.iter().all(|key| !revision_keys.contains(key)),
        "the page read a revision segment: {reads:?}"
    );
    assert!(reads.iter().any(|key| binding_keys.contains(key)));
}

/// Where a page of the compacted directory is read: at the live head, or
/// through the snapshot taken before the compaction.
#[derive(Debug, Clone, Copy)]
enum PageSource {
    Head,
    Snapshot,
}

/// Checks that a subject's page of a compacted directory looks up the
/// children's access rows several at once, both at the live head and through
/// a snapshot, whose access checks run at the head. The snapshot predates the
/// compaction, so its manifest references none of the compacted run's
/// segments, and every read of the run's access segments is a lookup at the
/// head. Only the snapshot read is granted `history`, which it needs, so the
/// live read still shows that a live page doesn't require `history`.
#[tokio::test]
async fn compacted_directory_page_overlaps_access_segment_reads_at_the_head_and_through_a_snapshot()
{
    let subject = Subject {
        principals: PrincipalSet::new(BTreeSet::from([
            PrincipalId::parse("viewer").expect("principal")
        ]))
        .expect("principals"),
    };
    for source in [PageSource::Head, PageSource::Snapshot] {
        let mut rights =
            AccessRights::from_iter([AccessRight::Read, AccessRight::Create, AccessRight::Manage]);
        if let PageSource::Snapshot = source {
            rights = rights.union(AccessRight::History.into());
        }
        let temporary = tempdir().expect("temporary directory");
        let store: SharedObjectStore =
            Arc::new(LocalFsStore::new(temporary.path()).expect("store"));
        let namespace_id = namespace_id("compacted-directory-page");
        let snapshot_id =
            create_compacted_directory(&store, &namespace_id, Some((&subject, rights))).await;
        let (family_runs, segment_keys) =
            family_keys(&store, &namespace_id, MetadataRowFamily::AccessRevisions).await;
        assert_eq!(family_runs, 1, "{source:?}");
        assert!(
            segment_keys.len() >= 8,
            "{source:?}: {} segments",
            segment_keys.len()
        );
        let keys = KeyPredicate::new(move |key| segment_keys.contains(key));
        // The delay keeps each read in flight long enough for the page's
        // reads to overlap.
        let delayed = Arc::new(LatencyStore::new(
            store,
            keys.clone(),
            Duration::from_millis(250),
        ));
        let reads = Arc::new(ConcurrencyWatchStore::new(delayed.clone(), keys));
        let reader = LoonFs::builder_with_store(reads.clone(), crate::Context::Service)
            .read_only()
            .build()
            .await
            .expect("reader")
            .with_context(subject.clone().into());
        let namespace = reader.namespace(&namespace_id);
        let pages = match source {
            PageSource::Head => namespace.list("/directory"),
            PageSource::Snapshot => namespace
                .read_view_at_snapshot(&snapshot_id)
                .await
                .expect("snapshot view")
                .list("/directory"),
        };
        let page = pages
            .page_limit(page_limit(PAGE))
            .page()
            .await
            .expect("page");
        assert_eq!(page.entries.len(), PAGE, "{source:?}");
        assert!(page.next_cursor.is_some(), "{source:?}");
        let concurrency = reads.reads();
        let read_started_at_ms = delayed.read_started_at_ms();
        assert!(
            concurrency.peak_in_flight >= 8,
            "{source:?}: {concurrency:?}; read_started_at_ms={read_started_at_ms:?}"
        );
        assert!(
            concurrency.peak_in_flight <= STORE_READS_IN_FLIGHT,
            "{source:?}: {concurrency:?}"
        );
    }
}
