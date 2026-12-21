//! Merges in the publisher's queue: a merge's admission, merges that share
//! the merge allowance, and merges that share a batch with other commits.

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
pub(super) fn merge(commit_id: &str, name: &str) -> CommitCandidate {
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

/// A merge under `commit_id` of the fork `fork`'s commits above 3, through 7,
/// which creates `/{name}`.
fn merge_of(fork: &str, commit_id: &str, name: &str) -> CommitCandidate {
    fork_merge(fork, create_directory_request(commit_id, name), 3, 7, &[])
}

/// Admits each of `candidates` in order, a merge as a merge route does and
/// any other commit as a write does, and returns their result receivers.
pub(super) fn admit_all<const N: usize>(
    publisher: &NamespacePublisher,
    candidates: [CommitCandidate; N],
) -> [oneshot::Receiver<crate::Result<RecordedCommit>>; N] {
    let namespace_id = publisher.namespace_id.clone();
    candidates.map(|candidate| {
        if candidate.is_merge() {
            try_admit_merge(publisher, candidate)
        } else {
            try_admit_candidate(publisher, &namespace_id, candidate)
        }
        .expect("admit")
    })
}

/// Receives the error of a request that failed.
pub(super) async fn recv_error(
    receiver: oneshot::Receiver<crate::Result<RecordedCommit>>,
) -> Error {
    receiver
        .await
        .expect("result")
        .expect_err("the request fails")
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

/// Checks that merges and ordinary commits queued together are one batch
/// and share one WAL object, in which each request gets its own commit.
#[tokio::test]
async fn merges_and_ordinary_commits_queued_together_share_a_wal_object() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let [before, first, second, after] = admit_all(
        &publisher,
        [
            CommitCandidate::new(create_directory_request("before", "before")),
            merge_of("fork", "merge-a", "a"),
            merge_of("other-fork", "merge-b", "b"),
            CommitCandidate::new(create_directory_request("after", "after")),
        ],
    );
    assert_eq!(queued_batch_sizes(&publisher), [4]);
    assert_eq!(recv_commit(before, "before").await.committed_seq.0, 2);
    for (receiver, seq, fork) in [(first, 3, "fork"), (second, 4, "other-fork")] {
        let commit = recv_commit(receiver, fork).await;
        assert_eq!(commit.committed_seq.0, seq);
        assert_eq!(
            commit
                .merge
                .expect("a merge commit")
                .source_namespace_id
                .as_str(),
            fork
        );
    }
    assert_eq!(recv_commit(after, "after").await.committed_seq.0, 5);
    assert_eq!(
        wal_objects(&store).await,
        [vec![(2, false), (3, true), (4, true), (5, false)]]
    );
    publisher.wait_for_worker().await;
}

/// Checks that of two merges under different commit IDs whose ranges start
/// at the same place, queued together, the first commits and the writer
/// refuses the second with `merge_range_conflict`, because the second is
/// checked against the first's merge index row in the same batch.
#[tokio::test]
async fn a_second_merge_of_a_range_in_the_same_batch_is_a_range_conflict() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let [first, second] = admit_all(&publisher, [merge("merge-a", "a"), merge("merge-b", "b")]);
    assert_eq!(queued_batch_sizes(&publisher), [2]);
    assert!(recv_commit(first, "merge-a").await.merge.is_some());
    assert_eq!(
        recv_error(second).await.code(),
        ErrorCode::MergeRangeConflict
    );
    assert_eq!(wal_objects(&store).await, [vec![(2, true)]]);
    publisher.wait_for_worker().await;
}

/// Checks that a merge that fails a check in a shared batch gets its own
/// error, and that the merges before and after it in the batch commit.
#[tokio::test]
async fn a_merge_that_fails_in_a_shared_batch_settles_only_its_own_result() {
    let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
    let [before, failed, after] = admit_all(
        &publisher,
        [
            merge_of("fork", "merge-a", "taken"),
            merge_of("other-fork", "merge-b", "taken"),
            merge_of("third-fork", "merge-c", "c"),
        ],
    );
    assert_eq!(recv_commit(before, "merge-a").await.committed_seq.0, 2);
    assert_eq!(recv_error(failed).await.code(), ErrorCode::PathConflict);
    assert_eq!(recv_commit(after, "merge-c").await.committed_seq.0, 3);
    assert_eq!(wal_objects(&store).await, [vec![(2, true), (3, true)]]);
    publisher.wait_for_worker().await;
}

/// Checks that a merge joins the tail batch only while the batch's bound
/// and the merge's stay within one WAL object, as any other commit does, and
/// opens the next batch when they don't.
#[tokio::test]
async fn a_merge_whose_bound_doesnt_fit_the_tail_batch_opens_the_next_batch() {
    for extra_bytes in [0, 1] {
        let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
        let second = merge_of("other-fork", "merge-b", "b");
        let mut first = PreparedCandidate::new(merge("merge-a", "a"));
        first.wal_record_bytes_upper_bound = MAX_WAL_OBJECT_BYTES
            - WAL_OBJECT_OVERHEAD_BYTES
            - PreparedCandidate::new(second.clone()).wal_record_bytes_upper_bound
            + extra_bytes;
        // The first merge is admitted without the allowance's check of its
        // bound, which a bound this large wouldn't pass.
        let reservation = publisher.reserve_merge().expect("reserve");
        let (sender, first_result) = oneshot::channel();
        publisher
            .admit(
                first,
                AdmittedWaiter::new(sender, &reservation.permit),
                publisher.context.runtime_core.timer().monotonic_now_ms(),
            )
            .expect("admit");
        let responses = [
            first_result,
            try_admit_merge(&publisher, second).expect("admit"),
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
/// `stale_head` when a commit ahead of it in its batch is accepted, whether
/// that commit is a merge or an ordinary commit, and that the merge
/// submitted again with the new head commits. (A merge route plans a merge
/// again after `stale_head`.)
#[tokio::test]
async fn a_merge_behind_an_accepted_commit_fails_its_head_check_and_commits_when_resubmitted() {
    let expecting_head = |head_seq: u64| {
        let mut request = create_directory_request("merge-b", "b");
        request.preconditions = vec![CommitPrecondition::NamespaceHead {
            expected_head_seq: CommitSeq(head_seq),
        }];
        fork_merge("other-fork", request, 3, 7, &[])
    };
    for ahead in [
        merge("merge-a", "a"),
        CommitCandidate::new(create_directory_request("ordinary", "a")),
    ] {
        let ahead_is_merge = ahead.is_merge();
        let (_temp_dir, store, _session, publisher) = recorded_publisher().await;
        let [first, stale] = admit_all(&publisher, [ahead, expecting_head(1)]);
        assert_eq!(queued_batch_sizes(&publisher), [2]);
        assert_eq!(recv_commit(first, "ahead").await.committed_seq.0, 2);
        let error = recv_error(stale).await;
        assert_eq!(error.code(), ErrorCode::StaleHead);
        assert_matches!(&error, Error::Core(error) if error.is_stale_plan());
        let commit = submit_merge(&publisher, expecting_head(2))
            .await
            .expect("the merge submitted again commits");
        assert_eq!(commit.committed_seq.0, 3);
        assert_eq!(
            wal_objects(&store).await,
            [vec![(2, ahead_is_merge)], vec![(3, true)]]
        );
        publisher.wait_for_worker().await;
    }
}

/// Checks that a merge that a full WAL object leaves out of its batch isn't
/// refused, and commits in the next WAL object. A and B each put 3 MiB of
/// inline content, and the merge M follows them, all in one batch. B's plan
/// doesn't fit behind A's, so A commits alone in the first WAL object, and
/// B and M go back to the front of the queue and commit in the second, in
/// arrival order.
///
/// A merge includes no inline content, so its own plan can pass only a WAL
/// object's byte limit, and only behind hundreds of MiB of accepted
/// commits. Here B's plan passes the inline limit, so the batch leaves M
/// out without planning it, as it would leave out any commit behind B.
#[tokio::test]
async fn a_merge_left_out_of_a_full_wal_object_commits_in_the_next_one() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
    ));
    let (_session, publisher) =
        inline_limit_publisher(&store, &namespace_id, TestCore::unpaced()).await;
    let [a, b, merged] = admit_all(
        &publisher,
        [
            inline_put_candidate("a", 12),
            inline_put_candidate("b", 12),
            merge("merge", "merged"),
        ],
    );
    join_queued_batches(&publisher);
    assert_eq!(queued_batch_sizes(&publisher), [3]);
    assert_eq!(recv_commit(a, "a").await.committed_seq.0, 2);
    assert_eq!(recv_commit(b, "b").await.committed_seq.0, 3);
    let merged = recv_commit(merged, "merge").await;
    assert_eq!(merged.committed_seq.0, 4);
    assert!(merged.merge.is_some());
    assert_eq!(
        wal_objects(&store).await,
        [vec![(2, false)], vec![(3, false), (4, true)]]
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
