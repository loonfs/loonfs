//! Merges in the publisher's queue: a merge's admission, merges that share
//! the merge allowance, and merges in batches with other commits.

use super::*;
use loonfs_test_support::stores::RecordedOperation;
use loonfs_types::format::wal::MergeRecord;
use loonfs_types::{
    CommitPrecondition, InodeId, MergeConflict, MergeConflictVersion, MergeTargetConflict,
    NamespaceId,
};
use std::collections::BTreeMap;
use std::num::NonZeroU32;
use tempfile::TempDir;

/// A merge under `commit_id` of the fork's commits above 3, through 7, which
/// creates `/{name}` under an inode ID from the fork.
fn merge(commit_id: &str, name: &str) -> CommitCandidate {
    merge_through(commit_id, name, 3, 7)
}

/// A merge under `commit_id` of the fork's commits above `after_seq`, through
/// `through_seq`, from a fork made at 3, which creates `/{name}` under an
/// inode ID that the fork's commit after `after_seq` made.
fn merge_through(commit_id: &str, name: &str, after_seq: u64, through_seq: u64) -> CommitCandidate {
    merge_reporting(commit_id, name, after_seq, through_seq, &[])
}

/// A merge as [`merge_through`] makes it, whose merge record stores
/// `conflicts` as its conflict report.
fn merge_reporting(
    commit_id: &str,
    name: &str,
    after_seq: u64,
    through_seq: u64,
    conflicts: &[MergeConflict],
) -> CommitCandidate {
    fork_merge(
        "fork",
        create_directory_request(commit_id, name),
        after_seq,
        through_seq,
        conflicts,
    )
}

/// A merge of the fork `fork`'s commits above `after_seq`, through
/// `through_seq`, from a fork made at 3, which makes `request`'s change and
/// creates its inode under an ID that the fork's commit after `after_seq`
/// made, and whose merge record stores `conflicts`.
fn fork_merge(
    fork: &str,
    request: CommitIntent,
    after_seq: u64,
    through_seq: u64,
    conflicts: &[MergeConflict],
) -> CommitCandidate {
    loonfs_core::test_support::merge_candidate(
        CommitCandidate::new(request),
        MergeRecord {
            source_namespace_id: NamespaceId::parse(fork).expect("namespace"),
            source_after_seq: CommitSeq(after_seq),
            source_through_seq: CommitSeq(through_seq),
            covered_ranges: Vec::new(),
            conflict_report: MergeRecord::encode_conflict_report(conflicts),
        },
        CommitSeq(3),
        BTreeMap::from([(
            0,
            InodeId::generate(CommitSeq(after_seq + 1), NonZeroU32::MIN),
        )]),
    )
}

/// Submits a merge under a reservation of the merge allowance, as a merge
/// route does.
async fn submit_merge(
    publisher: &NamespacePublisher,
    candidate: CommitCandidate,
) -> crate::Result<Commit> {
    let reservation = publisher.reserve_merge()?;
    Ok(publisher
        .submit_merge(candidate, &reservation)
        .await?
        .into_commit())
}

/// Returns a publisher of a new namespace on a store that records its WAL
/// puts, after one commit at sequence 1, with the recording cleared.
async fn recorded_publisher() -> (
    TempDir,
    Arc<RecordingStore<LocalFsStore>>,
    TestSession,
    NamespacePublisher,
) {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let (session, publisher) =
        session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
    recv_commit(
        admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request("warmup", "warmup"),
        ),
        "warmup",
    )
    .await;
    store.reset();
    (temp_dir, store, session, publisher)
}

/// Admits each of `candidates`, a merge as a merge route does and any other
/// commit as a write does, in order, and returns their result receivers.
fn admit_all(
    publisher: &NamespacePublisher,
    candidates: Vec<CommitCandidate>,
) -> Vec<oneshot::Receiver<crate::Result<RecordedCommit>>> {
    let namespace_id = publisher.namespace_id.clone();
    candidates
        .into_iter()
        .map(|candidate| {
            if candidate.is_merge() {
                try_admit_merge(publisher, candidate)
            } else {
                try_admit_candidate(publisher, &namespace_id, candidate)
            }
            .expect("admit")
        })
        .collect()
}

/// Returns the records of each WAL object that `store` recorded a put of, as
/// the committed sequence and whether the record is a merge's.
async fn wal_objects(store: &RecordingStore<LocalFsStore>) -> Vec<Vec<(u64, bool)>> {
    let mut objects = Vec::new();
    for operation in store.snapshot() {
        if let RecordedOperation::Put { key, .. } = operation {
            let bytes = store.get(&key, None).await.expect("get WAL").expect("WAL");
            let payload = decode_wal_object_envelope_zstd(&bytes)
                .expect("decode WAL")
                .into_payload();
            objects.push(
                payload
                    .records()
                    .iter()
                    .map(|record| (record.committed_seq.0, record.merge.is_some()))
                    .collect(),
            );
        }
    }
    objects
}

/// Checks that a merge joins the batch of the commits queued before it, that
/// later commits join that batch too, and that one WAL object contains them
/// all, with the merge at its place in admission order.
#[tokio::test]
async fn a_merge_shares_a_wal_object_with_the_commits_around_it() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let responses = admit_all(
        &publisher,
        vec![
            CommitCandidate::new(create_directory_request("before-1", "before-1")),
            CommitCandidate::new(create_directory_request("before-2", "before-2")),
            merge("merge", "merged"),
            CommitCandidate::new(create_directory_request("after-1", "after-1")),
            CommitCandidate::new(create_directory_request("after-2", "after-2")),
        ],
    );
    assert_eq!(queued_batch_sizes(&publisher), [5]);
    let mut seqs = Vec::new();
    for response in responses {
        seqs.push(recv_commit(response, "commit").await.committed_seq.0);
    }
    assert_eq!(seqs, [2, 3, 4, 5, 6]);
    assert_eq!(
        wal_objects(&store).await,
        [vec![
            (2, false),
            (3, false),
            (4, true),
            (5, false),
            (6, false)
        ]]
    );
    publisher.wait_for_worker().await;
}

/// Checks that merges of two forks queued together publish in one WAL
/// object, and that each request gets its own merge's commit.
#[tokio::test]
async fn merges_of_two_forks_share_a_wal_object() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let responses = admit_all(
        &publisher,
        vec![
            merge("merge-a", "a"),
            fork_merge(
                "other-fork",
                create_directory_request("merge-b", "b"),
                3,
                5,
                &[],
            ),
        ],
    );
    let mut sources = Vec::new();
    for response in responses {
        let commit = recv_commit(response, "merge").await;
        let merge = commit.merge.expect("a merge commit");
        sources.push((
            commit.commit_id.as_str().to_owned(),
            commit.committed_seq.0,
            merge.source_namespace_id.as_str().to_owned(),
        ));
    }
    assert_eq!(
        sources,
        [
            ("merge-a".to_owned(), 2, "fork".to_owned()),
            ("merge-b".to_owned(), 3, "other-fork".to_owned())
        ]
    );
    assert_eq!(wal_objects(&store).await, [vec![(2, true), (3, true)]]);
    publisher.wait_for_worker().await;
}

/// Checks that of two merges of one fork's range queued together, the first
/// commits and the writer refuses the second with `merge_range_conflict`,
/// because the second is checked against the first's merge index row in the
/// same batch.
#[tokio::test]
async fn a_second_merge_of_a_range_in_the_same_batch_is_a_range_conflict() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let [first, second] = admit_all(
        &publisher,
        vec![merge("merge-a", "a"), merge("merge-b", "b")],
    )
    .try_into()
    .expect("two receivers");
    assert_eq!(queued_batch_sizes(&publisher), [2]);
    assert!(recv_commit(first, "merge-a").await.merge.is_some());
    let error = second
        .await
        .expect("result")
        .expect_err("the range was merged");
    assert_eq!(error.code(), ErrorCode::MergeRangeConflict);
    assert_eq!(wal_objects(&store).await, [vec![(2, true)]]);
    publisher.wait_for_worker().await;
}

/// Checks that a merge that fails a check inside a shared batch gets its own
/// error, and that the commits before and after it in the batch commit.
#[tokio::test]
async fn a_merge_that_fails_in_a_shared_batch_settles_only_its_own_result() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let [before, merged, after] = admit_all(
        &publisher,
        vec![
            CommitCandidate::new(create_directory_request("taken", "taken")),
            merge("merge", "taken"),
            CommitCandidate::new(create_directory_request("after", "after")),
        ],
    )
    .try_into()
    .expect("three receivers");
    assert_eq!(recv_commit(before, "taken").await.committed_seq.0, 2);
    let error = merged
        .await
        .expect("result")
        .expect_err("the merge's name is taken");
    assert_eq!(error.code(), ErrorCode::PathConflict);
    assert_eq!(recv_commit(after, "after").await.committed_seq.0, 3);
    assert_eq!(wal_objects(&store).await, [vec![(2, false), (3, false)]]);
    publisher.wait_for_worker().await;
}

/// Checks that a merge joins the tail batch only while the batch's bound and
/// the merge's stay within one WAL object, as any other commit does, and
/// opens the next batch when they don't.
#[tokio::test]
async fn a_merge_whose_bound_doesnt_fit_the_tail_batch_opens_the_next_batch() {
    for extra_bytes in [0, 1] {
        let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
        let merge_bound =
            PreparedCandidate::new(merge("merge", "merged")).wal_record_bytes_upper_bound;
        let mut first = PreparedCandidate::new(CommitCandidate::new(create_directory_request(
            "first", "first",
        )));
        first.wal_record_bytes_upper_bound =
            MAX_WAL_OBJECT_BYTES - WAL_OBJECT_OVERHEAD_BYTES - merge_bound + extra_bytes;
        let responses = [
            try_admit_prepared_candidate(&publisher, &publisher.namespace_id.clone(), first)
                .expect("admit"),
            try_admit_merge(&publisher, merge("merge", "merged")).expect("admit"),
        ];
        let expected_batches = if extra_bytes == 0 {
            vec![2]
        } else {
            vec![1, 1]
        };
        assert_eq!(queued_batch_sizes(&publisher), expected_batches);
        for response in responses {
            recv_commit(response, "bounded").await;
        }
        assert_eq!(wal_objects(&store).await.len(), expected_batches.len());
        publisher.wait_for_worker().await;
    }
}

/// Checks that a merge that expects the namespace's head fails with
/// `stale_head` when it's planned behind another commit that its batch
/// accepted, which a merge route answers by planning the merge again, and
/// that the merge planned again at the new head commits.
#[tokio::test]
async fn a_merge_that_expects_the_head_commits_when_planned_again_behind_an_accepted_commit() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let expecting_head = |head_seq: u64| {
        let mut request = create_directory_request("merge", "merged");
        request.preconditions = vec![CommitPrecondition::NamespaceHead {
            expected_head_seq: CommitSeq(head_seq),
        }];
        fork_merge("fork", request, 3, 7, &[])
    };
    let [before, stale] = admit_all(
        &publisher,
        vec![
            CommitCandidate::new(create_directory_request("before", "before")),
            expecting_head(1),
        ],
    )
    .try_into()
    .expect("two receivers");
    assert_eq!(queued_batch_sizes(&publisher), [2]);
    assert_eq!(recv_commit(before, "before").await.committed_seq.0, 2);
    let error = stale
        .await
        .expect("result")
        .expect_err("the batch's head moved");
    assert_eq!(error.code(), ErrorCode::StaleHead);
    assert_matches!(&error, Error::Core(error) if error.is_stale_plan());
    let commit = submit_merge(&publisher, expecting_head(2))
        .await
        .expect("the merge planned again commits");
    assert_eq!(commit.committed_seq.0, 3);
    assert_eq!(
        wal_objects(&store).await,
        [vec![(2, false)], vec![(3, true)]]
    );
    publisher.wait_for_worker().await;
}

/// Checks that the publisher admits and publishes a merge whose estimated
/// peak, `MERGE_PEAK_PER_PLANNED_BYTE` times its planned WAL bytes, fits
/// the merge allowance, although the merge is above the budget's byte total
/// and above its namespace's byte allowance, which refuse a lighter ordinary
/// commit with `commit_queue_full`. Two merges whose reservations fit the allowance are
/// admitted at once, and both commit. A merge whose peak is above the
/// allowance fails with `merge_too_large`, which reports the peak and the
/// allowance.
#[tokio::test]
async fn merges_that_fit_the_allowance_are_admitted_together() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let store: SharedStore = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let prepared = PreparedCandidate::new(merge("merge", "merged"));
    let ordinary = CommitCandidate::new(create_directory_request("ordinary", "ordinary"));
    assert!(ordinary.estimated_retained_bytes() < prepared.estimated_retained_bytes);
    let ordinary_bytes = ordinary.estimated_retained_bytes() + 512 + namespace_id.as_str().len();
    let merge_peak = super::super::admission::MERGE_PEAK_PER_PLANNED_BYTE
        * prepared.wal_record_bytes_upper_bound;
    let core_with_allowance = |max_merge_bytes: usize| {
        let max_merge_bytes = NonZeroUsize::new(max_merge_bytes).expect("allowance");
        let mut core = TestCore::unpaced();
        let below_the_merge = NonZeroUsize::new(ordinary_bytes - 1).expect("limit");
        core.config.publication.max_estimated_bytes_per_namespace = below_the_merge;
        core.execution_budget = ExecutionBudget::builder()
            .max_admitted_bytes(below_the_merge)
            .max_merge_bytes(max_merge_bytes)
            .build();
        let budget = core.execution_budget.clone();
        (core, budget)
    };

    let allowance = 2 * super::super::admission::MIN_MERGE_RESERVED_BYTES;
    let (core, budget) = core_with_allowance(allowance);
    let (session, publisher) = session_publisher(store.clone(), &namespace_id, core).await;
    assert_matches!(
        try_admit_commit(
            &publisher,
            &namespace_id,
            create_directory_request("ordinary", "ordinary")
        ),
        Err(CoreError::CommitQueueFull)
    );
    let first = try_admit_merge(&publisher, merge("merge", "merged"))
        .expect("admit a merge above the namespace allowance and the byte total");
    let second = try_admit_merge(&publisher, merge_through("later", "second", 7, 9))
        .expect("admit a second merge beside the first");
    assert_eq!(budget.stats().admitted_merges, 2);
    assert_eq!(budget.stats().admitted_merge_bytes, allowance);
    assert!(recv_commit(first, "merge").await.merge.is_some());
    assert!(recv_commit(second, "later").await.merge.is_some());
    publisher.wait_for_worker().await;
    assert_eq!(budget.stats().admitted_merge_bytes, 0);
    drop(session);

    let (core, _) = core_with_allowance(merge_peak - 1);
    let writer = core.writer(store).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let smaller = namespace.session().publisher.clone();
    assert_matches!(
        try_admit_merge(&smaller, merge("merge", "merged")),
        Err(CoreError::MergeTooLarge {
            bound: loonfs_core::MergeBound::MergeAllowance,
            estimated_bytes,
            max_bytes,
            split_at_seq: None,
        }) if estimated_bytes == merge_peak && max_bytes == merge_peak - 1
    );
}

/// Checks that a retry of a merge whose commit is still in flight is
/// admitted beside the merge and returns the merge's commit, and that a
/// merge of the same range under another commit ID fails the writer's range
/// check, so the range is applied once.
#[tokio::test]
async fn a_retry_of_a_merge_in_flight_returns_the_merge() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let store: SharedStore = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let (_session, publisher) = session_publisher(store, &namespace_id, TestCore::unpaced()).await;

    let mut first = Box::pin(submit_merge(&publisher, merge("merge", "merged")));
    assert!(
        futures::poll!(first.as_mut()).is_pending(),
        "the merge is admitted"
    );
    let retry = submit_merge(&publisher, merge("merge", "merged"))
        .await
        .expect("the retry");
    let first = first.await.expect("the merge");
    assert_eq!(retry, first);
    let error = submit_merge(&publisher, merge("other", "merged"))
        .await
        .expect_err("the range was applied");
    assert_eq!(error.code(), crate::ErrorCode::MergeRangeConflict);
    publisher.wait_for_worker().await;
}

/// Two plans for the same merge disagree about conflicts. The second
/// request must return the first request's stored report.
#[tokio::test]
async fn a_queued_retry_returns_the_committed_conflict_report() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let store: SharedStore = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let (_session, publisher) = session_publisher(store, &namespace_id, TestCore::unpaced()).await;
    let conflicts = [MergeConflict::Content(MergeTargetConflict {
        inode_id: InodeId::generate(CommitSeq(4), NonZeroU32::MIN),
        base: None,
        source: None,
        target: Some(MergeConflictVersion {
            path: AbsolutePath::parse("/merged").expect("path"),
            revision: None,
        }),
    })];

    let first = try_admit_merge(
        &publisher,
        merge_reporting("merge", "merged", 3, 7, &conflicts),
    )
    .expect("admit the first request");
    let second =
        try_admit_merge(&publisher, merge("merge", "merged")).expect("admit the matching request");
    let first = first.await.expect("the first result").expect("the merge");
    let second = second.await.expect("the second result").expect("the merge");
    assert_eq!(first.conflicts(), conflicts);
    assert_eq!(second, first);
    publisher.wait_for_worker().await;
}
