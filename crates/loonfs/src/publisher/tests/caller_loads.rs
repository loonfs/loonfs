//! A commit's caller loads the rows that the commit's plan reads first,
//! before the commit is queued, under a read permit that is free at once.

use super::super::admission::estimated_admission_bytes;
use super::*;
use loonfs_types::format::manifest::MetadataRowFamily;
use std::collections::BTreeSet;

const NAMESPACE: &str = "loads";

fn namespace_id() -> NamespaceId {
    NamespaceId::parse(NAMESPACE).expect("valid namespace id")
}

/// Returns a writer over `store` with `budget` and no metadata segment
/// cache, so that every segment lookup reads the store, and its namespace,
/// whose manifest holds `/a.txt`.
async fn folded_writer<S: ObjectStore + 'static>(
    store: Arc<S>,
    budget: ExecutionBudget,
) -> (
    crate::LoonFs<crate::Writable>,
    crate::Namespace<crate::Writable>,
) {
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .execution_budget(budget)
        .metadata_cache(MetadataCache::builder().max_segment_bytes(0).build())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id())
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id())
        .await
        .expect("open namespace");
    namespace.put_file("/a.txt", b"one").await.expect("write");
    namespace.fold_wal().await.expect("fold");
    (writer, namespace)
}

/// Replaces `/a.txt` with `bytes`.
async fn replace(
    namespace: &crate::Namespace<crate::Writable>,
    bytes: &[u8],
) -> crate::Result<Commit> {
    let options = crate::PutFileOptions {
        behavior: DestinationBehavior::Replace,
        ..crate::PutFileOptions::default()
    };
    namespace
        .put_file_with_options("/a.txt", bytes, &options)
        .await
}

/// Returns the keys of the current manifest's segments of the families
/// that resolution reads.
async fn resolution_segments<S: ObjectStore>(store: &S) -> BTreeSet<String> {
    loonfs_core::test_support::namespace_store(store, &namespace_id())
        .load_current_manifest()
        .await
        .expect("manifest")
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| {
            matches!(
                segment.family,
                MetadataRowFamily::Inodes
                    | MetadataRowFamily::DirentryBindings
                    | MetadataRowFamily::DirentryBindingsByChild
                    | MetadataRowFamily::FileRevisions
                    | MetadataRowFamily::Tombstones
            )
        })
        .map(loonfs_objectstore::keys::metadata_segment_object_key)
        .collect()
}

/// A replace through the public API reads its resolution rows before it is
/// queued, and its batch reads none of them.
#[tokio::test]
async fn a_replace_reads_its_resolution_rows_before_it_is_queued() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let (writer, namespace) = folded_writer(store.clone(), ExecutionBudget::default()).await;
    let segments = resolution_segments(store.as_ref()).await;
    let publisher = namespace.session().publisher.clone();
    let permits = hold_every_publication_permit(&writer).await;
    store.reset();
    let replace = tokio::spawn({
        let namespace = namespace.clone();
        async move { replace(&namespace, b"two").await }
    });
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&publisher, 1),
    )
    .await
    .expect("the replace is queued");
    let loaded = store.take_get_keys();
    drop(permits);
    replace.await.expect("task").expect("replace");
    let planned = store.take_get_keys();
    assert!(
        loaded.iter().any(|key| segments.contains(key)),
        "{loaded:?}"
    );
    assert!(
        planned.iter().all(|key| !segments.contains(key)),
        "{planned:?}"
    );
}

/// An append through the public API reads the head of the chain that it
/// extends before it is queued, where the chain's layout row has an inline
/// extent, and its batch sends no segment GET.
#[tokio::test]
async fn an_append_reads_its_chain_head_before_it_is_queued() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let (writer, namespace) = folded_writer(store.clone(), ExecutionBudget::default()).await;
    namespace
        .append_file("/a.txt", b"two")
        .await
        .expect("append");
    namespace.fold_wal().await.expect("fold");
    let publisher = namespace.session().publisher.clone();
    let permits = hold_every_publication_permit(&writer).await;
    store.reset();
    let append = tokio::spawn({
        let namespace = namespace.clone();
        async move { namespace.append_file("/a.txt", b"three").await }
    });
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&publisher, 1),
    )
    .await
    .expect("the append is queued");
    let loaded = store.take_get_keys();
    drop(permits);
    append.await.expect("task").expect("append");
    let planned = store.take_get_keys();
    assert!(!loaded.is_empty());
    assert!(planned.is_empty(), "{planned:?}");
    let file = namespace.read_file("/a.txt").await.expect("read");
    assert_eq!(file.bytes, b"onetwothree");
}

/// A commit whose caller finds no free read permit, because a kept view
/// has the only one, is queued without rows and doesn't wait, and its plan
/// reads the rows.
#[tokio::test]
async fn a_commit_with_every_read_permit_taken_is_queued_without_rows() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let budget = ExecutionBudget::builder()
        .max_concurrent_reads(NonZeroUsize::MIN)
        .build();
    let (writer, namespace) = folded_writer(store.clone(), budget).await;
    let segments = resolution_segments(store.as_ref()).await;
    let kept_view = writer.execution_budget().read_permit().await;
    store.reset();
    bounded(Duration::from_secs(10), replace(&namespace, b"two"))
        .await
        .expect("the commit doesn't wait for a read permit")
        .expect("replace");
    let reads = store.take_get_keys();
    assert!(reads.iter().any(|key| segments.contains(key)), "{reads:?}");
    drop(kept_view);
}

/// Returns a commit with `operations` directory creates and
/// `preconditions` path absences, each of a path of its own in `/dir`.
fn commit_of(commit_id: &str, operations: usize, preconditions: usize) -> CommitCandidate {
    let path = |prefix: &str, index: usize| {
        AbsolutePath::parse(format!("/dir/{prefix}-{index}")).expect("valid absolute path")
    };
    CommitCandidate::new(CommitIntent {
        operations: (0..operations)
            .map(|index| FilesystemOperation::CreateDirectory {
                path: path("d", index),
                parents: false,
            })
            .collect(),
        preconditions: (0..preconditions)
            .map(|index| loonfs_types::CommitPrecondition::PathAbsence {
                path: path("p", index),
            })
            .collect(),
        ..create_directory_request(commit_id, "unused")
    })
}

/// A commit over the operation or the precondition limit is queued
/// without rows, its caller sends no segment request, and the worker
/// refuses the commit for that limit. A commit at the operation limit
/// loads its rows and commits.
#[tokio::test]
async fn a_commit_over_the_request_limits_loads_no_rows() {
    use loonfs_core::limits::{MAX_COMMIT_OPERATIONS, MAX_COMMIT_PRECONDITIONS};
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let (writer, namespace) = folded_writer(store.clone(), ExecutionBudget::default()).await;
    namespace.create_directory("/dir").await.expect("mkdir");
    namespace.fold_wal().await.expect("fold");
    let segments = resolution_segments(store.as_ref()).await;
    let publisher = namespace.session().publisher.clone();
    let operations_past = MAX_COMMIT_OPERATIONS + 1;
    let preconditions_past = MAX_COMMIT_PRECONDITIONS + 1;
    for (commit_id, operations, preconditions, refusal) in [
        (
            "operations-past",
            operations_past,
            0,
            Some(format!(
                "mutation has {operations_past} operations; maximum is {MAX_COMMIT_OPERATIONS}"
            )),
        ),
        (
            "preconditions-past",
            1,
            preconditions_past,
            Some(format!(
                "mutation has {preconditions_past} preconditions; maximum is \
                 {MAX_COMMIT_PRECONDITIONS}"
            )),
        ),
        ("operations-at", MAX_COMMIT_OPERATIONS, 0, None),
    ] {
        let candidate = commit_of(commit_id, operations, preconditions);
        let permits = hold_every_publication_permit(&writer).await;
        store.reset();
        let commit = tokio::spawn({
            let publisher = publisher.clone();
            async move { publisher.submit_candidate(candidate).await }
        });
        bounded(
            Duration::from_secs(10),
            wait_for_queued_candidates(&publisher, 1),
        )
        .await
        .expect("the commit is queued");
        if refusal.is_some() {
            assert_eq!(queued_rows_bytes(&publisher), 0, "{commit_id}");
            let requests = store.take();
            assert!(requests.is_empty(), "{commit_id}: {requests:?}");
        } else {
            assert!(queued_rows_bytes(&publisher) > 0, "{commit_id}");
            let reads = store.take_get_keys();
            assert!(reads.iter().any(|key| segments.contains(key)), "{reads:?}");
        }
        drop(permits);
        let result = commit.await.expect("task");
        match refusal {
            Some(expected) => assert_matches!(
                result,
                Err(Error::Core(CoreError::InvalidCommitRequest(message))) if message == expected,
                "{commit_id}"
            ),
            None => {
                result.expect("a commit at the limit commits");
            }
        }
    }
}

/// A commit whose caller is dropped during the load is never queued and
/// returns its admission, and one dropped after it was queued publishes.
#[tokio::test]
async fn a_commit_dropped_during_its_load_is_never_queued() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
        OperationSelector::Read,
    ));
    let (writer, namespace) = folded_writer(store.clone(), ExecutionBudget::default()).await;
    let publisher = namespace.session().publisher.clone();
    let head_seq = namespace.metadata().await.expect("metadata").head_seq;

    store.block_next();
    let dropped = tokio::spawn({
        let namespace = namespace.clone();
        async move { replace(&namespace, b"dropped").await }
    });
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the load reads a segment");
    dropped.abort();
    let _ = dropped.await;
    assert_eq!(queued_candidates(&publisher_state(&publisher)), 0);
    assert_eq!(publisher.context.admission.used_requests(), 0);
    assert_eq!(writer.execution_budget().stats().admitted_requests, 0);
    store.release();

    let permits = hold_every_publication_permit(&writer).await;
    let queued = tokio::spawn({
        let namespace = namespace.clone();
        async move { replace(&namespace, b"queued").await }
    });
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&publisher, 1),
    )
    .await
    .expect("the commit is queued");
    queued.abort();
    let _ = queued.await;
    drop(permits);
    bounded(Duration::from_secs(10), async {
        while namespace.metadata().await.expect("metadata").head_seq == head_seq {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the queued commit publishes");
    assert_eq!(
        namespace.metadata().await.expect("metadata").head_seq,
        CommitSeq(head_seq.0 + 1)
    );
    let file = namespace.read_file("/a.txt").await.expect("read");
    assert_eq!(file.bytes, b"queued");
}

/// Returns a commit that creates the directory `/b`, and the bytes that
/// admission charges for the commit before its load.
fn create_b() -> (CommitCandidate, usize) {
    let candidate = CommitCandidate::new(create_directory_request("create-b", "b"));
    let charge = estimated_admission_bytes(&namespace_id(), candidate.estimated_retained_bytes());
    (candidate, charge)
}

/// Waits until every admission of the writer is refunded.
async fn wait_for_refunds(writer: &crate::LoonFs<crate::Writable>) {
    bounded(Duration::from_secs(10), async {
        while writer.execution_budget().stats().admitted_requests != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("every admission is refunded");
}

/// A commit is charged the rows that its caller's load kept, beside its own
/// estimate, to its namespace and to the budget, and the refund after the
/// commit publishes returns both charges.
#[tokio::test]
async fn a_commit_is_charged_its_loaded_rows_until_it_publishes() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (writer, namespace) = folded_writer(store, ExecutionBudget::default()).await;
    let publisher = namespace.session().publisher.clone();
    let (candidate, charge) = create_b();
    let permits = hold_every_publication_permit(&writer).await;
    let create = tokio::spawn({
        let publisher = publisher.clone();
        async move { publisher.submit_candidate(candidate).await }
    });
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&publisher, 1),
    )
    .await
    .expect("the commit is queued");
    let rows = queued_rows_bytes(&publisher);
    assert!(rows > 0, "the load keeps rows");
    assert_eq!(
        publisher.context.admission.namespace_usage(&namespace_id()),
        (1, charge + rows)
    );
    let stats = writer.execution_budget().stats();
    assert_eq!(
        (stats.admitted_requests, stats.admitted_bytes),
        (1, charge + rows)
    );
    drop(permits);
    create.await.expect("task").expect("create");
    wait_for_refunds(&writer).await;
    assert_eq!(
        publisher.context.admission.namespace_usage(&namespace_id()),
        (0, 0)
    );
    assert_eq!(writer.execution_budget().stats().admitted_bytes, 0);
}

/// A commit whose namespace has room for the commit's own estimate and none
/// for the rows that its caller's load kept is queued without the rows,
/// is charged its own estimate, and commits.
#[tokio::test]
async fn a_commit_without_room_for_its_rows_is_queued_without_them() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (writer, namespace) = folded_writer(store, ExecutionBudget::default()).await;
    let publisher = namespace.session().publisher.clone();
    let admission = &publisher.context.admission;
    let (candidate, charge) = create_b();
    let max_bytes = crate::PublicationPolicy::default()
        .max_estimated_bytes_per_namespace
        .get();
    let others = admission
        .acquire(
            &namespace_id(),
            max_bytes - charge - estimated_admission_bytes(&namespace_id(), 0),
        )
        .expect("a request that leaves room for the commit's estimate");
    let permits = hold_every_publication_permit(&writer).await;
    let create = tokio::spawn({
        let publisher = publisher.clone();
        async move { publisher.submit_candidate(candidate).await }
    });
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&publisher, 1),
    )
    .await
    .expect("the commit is queued");
    assert_eq!(queued_rows_bytes(&publisher), 0);
    assert_eq!(admission.namespace_usage(&namespace_id()), (2, max_bytes));
    drop(others);
    drop(permits);
    create.await.expect("task").expect("create");
    namespace.stat("/b").await.expect("the directory exists");
    wait_for_refunds(&writer).await;
    assert_eq!(admission.namespace_usage(&namespace_id()), (0, 0));
}
