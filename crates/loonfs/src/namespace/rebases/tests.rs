//! Replay commits that race another writer of the rebase's new fork,
//! retries of a replay commit that committed, which return its conflict
//! report, a merge and a replay under the commit ID of the other route's
//! commit or of another fork's replay commit, a retry of a merge into a
//! rebase's new fork, and a rebase that the fork's own retention floor
//! refuses.

mod merges_after_rebase;
mod replay_rights;
mod split_replays;

use super::super::merges::{PlannedCommit, PlannedMerge};
use crate::test_support::writer_with_offset_clock;
use crate::{
    ActorId, CommitId, DeleteOptions, ErrorCode, LoonFs, Maintenance, MergeForkOptions,
    NamespaceId, PutFileOptions, ReplayForkResponse, Writable,
};
use loonfs_core::MergeRequest;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_types::{
    CommitSeq, DeleteDirectoryBehavior, DestinationBehavior, ManifestNo, MergeConflictKind,
};
use std::sync::Arc;

fn actor() -> ActorId {
    loonfs_test_support::test_actor()
}

/// Checks that a replay commit of a fork whose `/b.txt` is a piece in its
/// WAL tail folds the fork and applies the file, and that a retry of the
/// replay commit returns the new fork with the replay commit's empty
/// conflict report and folds neither the fork nor the new fork. Each has a
/// later commit in its WAL tail when the retry runs, and neither publishes a
/// manifest.
#[tokio::test]
async fn a_replay_folds_the_fork_and_its_retry_folds_nothing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(writer_id("rebase-writer"))
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor());
    let [main_id, fork_id, rebase_id] = ["main", "main-fork", "main-rebase"].map(namespace_id);
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    main.put_file("/a.txt", b"a").await.expect("seed");
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime
        .open_namespace(&fork_id)
        .await
        .expect("open the fork");
    fork.put_file("/b.txt", b"b")
        .await
        .expect("write in the fork");
    runtime
        .fork_namespace_for_rebase(&main_id, &fork_id, &rebase_id)
        .await
        .expect("the rebase's new fork");
    let rebase = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork");
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("replay").expect("commit id")),
        ..MergeForkOptions::default()
    };
    let maintenance = runtime.maintenance();
    let unfolded = manifest_nos(&maintenance, [&fork_id, &rebase_id]).await;
    let replayed = rebase
        .replay_fork_with_options(&fork_id, &options)
        .await
        .expect("the replay");
    assert_eq!(replayed.conflicts, Vec::new());
    let replayed_nos = manifest_nos(&maintenance, [&fork_id, &rebase_id]).await;
    assert!(
        replayed_nos[0] > unfolded[0],
        "the replay folds the fork: {replayed_nos:?}"
    );
    let file = rebase.read_file("/b.txt").await.expect("the replayed file");
    assert_eq!(file.bytes, b"b");
    for namespace in [&fork, &rebase] {
        namespace
            .put_file("/later.txt", b"later")
            .await
            .expect("a later commit");
    }
    let before = manifest_nos(&maintenance, [&fork_id, &rebase_id]).await;
    let retried = rebase
        .replay_fork_with_options(&fork_id, &options)
        .await
        .expect("the retry");
    assert_eq!(retried.conflicts, Vec::new());
    assert_eq!(
        manifest_nos(&maintenance, [&fork_id, &rebase_id]).await,
        before
    );
}

/// Checks that a replay commit records the actor of the handle that replays
/// it.
#[tokio::test]
async fn a_replay_commit_records_the_actor_of_its_handle() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store, "rebase-writer").await;
    let (fork_id, rebase_id) = rebase_with_one_conflict(&runtime).await;
    let handle_actor = ActorId::parse("handle-actor").expect("actor id");
    let replayed = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork")
        .with_actor(handle_actor.clone())
        .replay_fork(&fork_id)
        .await
        .expect("the replay");
    assert_eq!(replayed.commit.committed_by, handle_actor);
}

/// Builds a runtime on `store` with the writer `writer`.
async fn runtime_on(store: Arc<LocalFsStore>, writer: &str) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(writer_id(writer))
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor())
}

/// Creates `main` with `/a.txt`, forks it as `main-fork`, changes `/a.txt` in
/// both, and creates the rebase's new fork `main-rebase`, so a replay commit
/// of the fork reports one `content` conflict. Returns the fork's ID and the
/// new fork's ID.
async fn rebase_with_one_conflict(runtime: &LoonFs<Writable>) -> (NamespaceId, NamespaceId) {
    let [main_id, fork_id, rebase_id] = ["main", "main-fork", "main-rebase"].map(namespace_id);
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    main.put_file("/a.txt", b"base").await.expect("seed");
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime
        .open_namespace(&fork_id)
        .await
        .expect("open the fork");
    let replace = PutFileOptions {
        behavior: DestinationBehavior::Replace,
        ..PutFileOptions::default()
    };
    fork.put_file_with_options("/a.txt", b"source", &replace)
        .await
        .expect("change the file in the fork");
    main.put_file_with_options("/a.txt", b"target", &replace)
        .await
        .expect("change the file in main");
    runtime
        .fork_namespace_for_rebase(&main_id, &fork_id, &rebase_id)
        .await
        .expect("the rebase's new fork");
    (fork_id, rebase_id)
}

/// Replays `fork_id` into `rebase_id` under the commit ID `replay`.
async fn replay(
    runtime: &LoonFs<Writable>,
    fork_id: &NamespaceId,
    rebase_id: &NamespaceId,
) -> ReplayForkResponse {
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("replay").expect("commit id")),
        ..MergeForkOptions::default()
    };
    runtime
        .open_namespace(rebase_id)
        .await
        .expect("open the new fork")
        .replay_fork_with_options(fork_id, &options)
        .await
        .expect("the replay")
}

/// Checks that a retry of a replay commit that committed returns the
/// conflict report that the first request returned, at the same head.
#[tokio::test]
async fn a_retried_replay_commit_returns_its_conflict_report() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store, "rebase-writer").await;
    let (fork_id, rebase_id) = rebase_with_one_conflict(&runtime).await;

    let replayed = replay(&runtime, &fork_id, &rebase_id).await;
    let kinds: Vec<_> = replayed
        .conflicts
        .iter()
        .map(|conflict| conflict.kind())
        .collect();
    assert_eq!(kinds, [MergeConflictKind::Content]);
    assert_eq!(replayed.commit.committed_seq, replayed.namespace.head_seq);
    assert_eq!(replayed.commit.namespace_id, rebase_id);
    let retried = replay(&runtime, &fork_id, &rebase_id).await;
    assert_eq!(retried.commit, replayed.commit);
    assert_eq!(retried.conflicts, replayed.conflicts);
    assert_eq!(retried.namespace.head_seq, replayed.namespace.head_seq);
}

/// Checks that a new runtime on the same store returns a committed replay
/// commit's conflict report, which it can only read from the replay
/// commit's merge record.
#[tokio::test]
async fn a_fresh_runtime_returns_a_committed_replay_commits_conflict_report() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store.clone(), "rebase-writer").await;
    let (fork_id, rebase_id) = rebase_with_one_conflict(&runtime).await;
    let replayed = replay(&runtime, &fork_id, &rebase_id).await;
    assert_eq!(replayed.conflicts.len(), 1);
    runtime.drain().await.expect("drain the first runtime");
    drop(runtime);

    let fresh = runtime_on(store, "rebase-writer-2").await;
    let retried = replay(&fresh, &fork_id, &rebase_id).await;
    assert_eq!(retried.conflicts, replayed.conflicts);
    assert_eq!(retried.namespace.head_seq, replayed.namespace.head_seq);
}

/// Checks that `error` is the `commit_id_reuse_conflict` of a request under
/// `commit_id`, which a commit at `committed_seq` already used.
fn assert_reuse_conflict(error: &crate::Error, commit_id: &str, committed_seq: CommitSeq) {
    assert_eq!(error.code(), ErrorCode::CommitIdReuseConflict, "{error:?}");
    let details = error.details().expect("the conflict's details");
    assert_eq!(
        details.commit_id,
        Some(CommitId::parse(commit_id).expect("commit id"))
    );
    assert_eq!(
        details.committed.map(|committed| committed.committed_seq),
        Some(committed_seq)
    );
}

/// Checks that a merge of the fork into its rebase's new fork, under the
/// commit ID of the new fork's replay commit, returns
/// `commit_id_reuse_conflict` and commits nothing, while a merge under a new
/// commit ID returns the merge plan's `invalid_request`.
#[tokio::test]
async fn a_merge_under_a_replay_commits_id_is_a_reuse_conflict() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store, "rebase-writer").await;
    let (fork_id, rebase_id) = rebase_with_one_conflict(&runtime).await;
    let replayed = replay(&runtime, &fork_id, &rebase_id).await;
    let rebase = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork");
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("replay").expect("commit id")),
        ..MergeForkOptions::default()
    };

    let error = rebase
        .merge_fork_with_options(&fork_id, &options)
        .await
        .expect_err("a merge under the replay commit's ID");
    let new_id_error = rebase
        .merge_fork(&fork_id)
        .await
        .expect_err("a merge under a new ID");

    assert_reuse_conflict(&error, "replay", replayed.commit.committed_seq);
    assert_eq!(
        new_id_error.code(),
        ErrorCode::InvalidRequest,
        "{new_id_error:?}"
    );
    assert_eq!(
        new_id_error.invalid_request_param().as_deref(),
        Some("source_namespace_id")
    );
    assert!(
        new_id_error
            .to_string()
            .contains("namespace `main-fork` isn't a fork of `main-rebase`"),
        "the merge plan's refusal: {new_id_error}"
    );
    let head_seq = rebase
        .strong()
        .metadata()
        .await
        .expect("the new fork")
        .head_seq;
    assert_eq!(head_seq, replayed.namespace.head_seq);
}

/// Checks that a rebase's new fork returns its own fork's merge to a retry
/// of the merge, and that a replay from that fork under the merge's commit
/// ID returns `commit_id_reuse_conflict` and commits nothing, while a replay
/// under a new commit ID returns the replay plan's `invalid_request`.
#[tokio::test]
async fn a_replay_under_a_merges_id_is_a_reuse_conflict() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store, "rebase-writer").await;
    let (_, rebase_id) = rebase_with_one_conflict(&runtime).await;
    let child_id = namespace_id("main-rebase-child");
    runtime
        .fork_namespace(&rebase_id, &child_id)
        .await
        .expect("a fork of the new fork");
    runtime
        .open_namespace(&child_id)
        .await
        .expect("open the new fork's fork")
        .put_file("/c.txt", b"c")
        .await
        .expect("write in the new fork's fork");
    let rebase = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork");
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("merge").expect("commit id")),
        ..MergeForkOptions::default()
    };
    let merged = rebase
        .merge_fork_with_options(&child_id, &options)
        .await
        .expect("the merge");

    let retried = rebase
        .merge_fork_with_options(&child_id, &options)
        .await
        .expect("a retry of the merge");
    let error = rebase
        .replay_fork_with_options(&child_id, &options)
        .await
        .expect_err("a replay under the merge's ID");
    let new_id_error = rebase
        .replay_fork(&child_id)
        .await
        .expect_err("a replay under a new ID");

    assert_eq!(retried, merged);
    assert_reuse_conflict(&error, "merge", merged.committed_seq);
    assert_eq!(
        new_id_error.code(),
        ErrorCode::InvalidRequest,
        "{new_id_error:?}"
    );
    assert_eq!(
        new_id_error.invalid_request_param().as_deref(),
        Some("source_namespace_id")
    );
    assert!(
        new_id_error
            .to_string()
            .contains("namespace `main-rebase` isn't a rebase of fork `main-rebase-child`"),
        "the replay plan's refusal: {new_id_error}"
    );
    let head_seq = rebase
        .strong()
        .metadata()
        .await
        .expect("the new fork")
        .head_seq;
    assert_eq!(head_seq, merged.committed_seq);
}

/// Checks that a replay into the rebase's new fork under the commit ID of
/// its replay commit, from another fork of `main`, returns
/// `commit_id_reuse_conflict`, and commits nothing.
#[tokio::test]
async fn a_replay_of_another_fork_under_a_replay_commits_id_is_a_reuse_conflict() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = runtime_on(store, "rebase-writer").await;
    let (fork_id, rebase_id) = rebase_with_one_conflict(&runtime).await;
    let other_id = namespace_id("main-fork-2");
    runtime
        .fork_namespace(&namespace_id("main"), &other_id)
        .await
        .expect("another fork");
    let replayed = replay(&runtime, &fork_id, &rebase_id).await;
    let rebase = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork");
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("replay").expect("commit id")),
        ..MergeForkOptions::default()
    };

    let error = rebase
        .replay_fork_with_options(&other_id, &options)
        .await
        .expect_err("a replay of another fork under the replay commit's ID");

    assert_reuse_conflict(&error, "replay", replayed.commit.committed_seq);
    let head_seq = rebase
        .strong()
        .metadata()
        .await
        .expect("the new fork")
        .head_seq;
    assert_eq!(head_seq, replayed.namespace.head_seq);
}

/// Checks that a rebase of a fork whose own retention floor is above the
/// start of the fork's next merge returns `below_retention_floor` before it
/// creates the new fork, and folds nothing: main keeps its manifest and the
/// commit in its WAL tail.
#[tokio::test]
async fn a_rebase_of_a_fork_below_its_own_floor_creates_nothing() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (runtime, clock) = writer_with_offset_clock(store.clone(), "rebase-writer").await;
    let [main_id, fork_id, rebase_id] = ["main", "main-fork", "main-rebase"].map(namespace_id);
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    main.put_file("/a.txt", b"a").await.expect("seed");
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime
        .open_namespace(&fork_id)
        .await
        .expect("open the fork");
    for path in ["/b.txt", "/c.txt"] {
        fork.put_file(path, b"b").await.expect("write in the fork");
    }
    let maintenance = runtime.maintenance();
    fork.fold_wal().await.expect("fold the fork");
    clock
        .past_the_grace_window(fork.advance_retention_floor())
        .await
        .expect("advance the fork's floor");
    main.put_file("/later.txt", b"later")
        .await
        .expect("a commit in main's tail");
    let before = manifest_nos(&maintenance, [&main_id, &fork_id]).await;

    let error = runtime
        .fork_namespace_for_rebase(&main_id, &fork_id, &rebase_id)
        .await
        .expect_err("the fork's floor");
    assert_eq!(error.code(), ErrorCode::BelowRetentionFloor);
    assert_eq!(
        manifest_nos(&maintenance, [&main_id, &fork_id]).await,
        before
    );
    let missing = runtime
        .namespace(&rebase_id)
        .strong()
        .metadata()
        .await
        .expect_err("no new fork");
    assert_eq!(missing.code(), ErrorCode::NamespaceNotFound);
}

/// Returns the current manifest number of each namespace.
async fn manifest_nos(
    maintenance: &Maintenance,
    namespace_ids: [&NamespaceId; 2],
) -> Vec<Option<ManifestNo>> {
    let mut numbers = Vec::new();
    for namespace_id in namespace_ids {
        let diagnostics = maintenance
            .diagnostics(namespace_id)
            .await
            .expect("diagnostics");
        numbers.push(diagnostics.current_manifest_no);
    }
    numbers
}

/// Checks that a replay commit that deletes a directory expects the new
/// fork's head. Another writer creates `/d/new.txt` in the new fork between
/// the plan and the commit, so the commit fails with `stale_head`, and the
/// next plan reports `/d` as a `subtree` conflict and keeps the file. A
/// request with the same commit ID that commits the first plan after that
/// gets the committed replay commit back from its receipt, and returns that
/// commit's `subtree` conflict and not its own plan's empty report.
///
/// The fork's handle is dropped right after the fork deletes `/d`, so the
/// runtime keeps the fork's head on the fork's first manifest, and the plan
/// has to read the delete from the fork's WAL tail.
#[tokio::test]
async fn a_replay_that_deletes_a_directory_plans_again_after_the_new_fork_changes() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let runtime = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(writer_id("rebase-writer"))
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor());
    let [main_id, fork_id, rebase_id] = ["main", "main-fork", "main-rebase"].map(namespace_id);
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    for path in ["/d/x.txt", "/d/y.txt"] {
        main.put_file(path, b"a").await.expect("seed");
    }
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime
        .open_namespace(&fork_id)
        .await
        .expect("open the fork");
    let deleted = fork
        .delete_path_with_options(
            "/d",
            &DeleteOptions {
                behavior: DeleteDirectoryBehavior::Recursive,
                ..DeleteOptions::default()
            },
        )
        .await
        .expect("delete /d in the fork");
    drop(fork);
    runtime.drain().await.expect("end the fork's session");
    runtime
        .fork_namespace_for_rebase(&main_id, &fork_id, &rebase_id)
        .await
        .expect("the rebase's new fork");
    let rebase = runtime
        .open_namespace(&rebase_id)
        .await
        .expect("open the new fork");
    let request = MergeRequest {
        source_namespace_id: fork_id.clone(),
        through_seq: None,
        after_seq: None,
        commit_id: CommitId::parse("replay").expect("commit id"),
        actor_id: actor(),
        message: None,
    };
    let PlannedMerge::Candidate(planned) = rebase.plan_replay(&request, None).await.expect("plan")
    else {
        panic!("expected a plan");
    };
    let PlannedCommit {
        candidate,
        reservation,
        record,
    } = *planned;
    assert_eq!(record.source_through_seq, deleted.committed_seq);
    assert_eq!(record.conflicts().expect("the report"), Vec::new());
    let stale = PlannedCommit {
        candidate: candidate.clone(),
        reservation: rebase
            .session()
            .reserve_merge()
            .expect("a second reservation"),
        record: record.clone(),
    };
    rebase
        .put_file("/d/new.txt", b"new")
        .await
        .expect("another writer of the new fork");

    let error = rebase
        .submit_merge(candidate, &reservation)
        .await
        .expect_err("the new fork's head moved");
    assert_eq!(error.code(), ErrorCode::StaleHead);
    let replan = MergeRequest {
        after_seq: Some(record.source_after_seq),
        through_seq: Some(record.source_through_seq),
        ..request
    };
    let PlannedMerge::Candidate(replanned) = rebase
        .plan_replay(&replan, Some(reservation))
        .await
        .expect("the second plan")
    else {
        panic!("expected a plan");
    };
    let kinds: Vec<_> = replanned
        .record
        .conflicts()
        .expect("the report")
        .iter()
        .map(|conflict| (conflict.kind(), conflict.source().is_none()))
        .collect();
    assert_eq!(kinds, [(MergeConflictKind::Subtree, true)]);
    let committed = rebase
        .submit_merge(replanned.candidate, &replanned.reservation)
        .await
        .expect("the second plan commits");
    let commit = rebase
        .commit_merge(
            &mut replan.clone(),
            PlannedMerge::Candidate(Box::new(stale)),
            |request, reservation| {
                let rebase = &rebase;
                Box::pin(async move { rebase.plan_replay(&request, Some(reservation)).await })
            },
        )
        .await
        .expect("the stale plan's commit");
    assert_eq!(commit, committed);
    assert_eq!(
        commit.conflicts(),
        replanned.record.conflicts().expect("the report")
    );
    assert_eq!(
        rebase
            .read_file("/d/new.txt")
            .await
            .expect("the file")
            .bytes,
        b"new"
    );
}
