//! Merges that race another writer of the namespace they merge into, merges
//! that keep their reservation, merges from a source that isn't a live fork,
//! and merges on a runtime that has merges turned off.

use super::{PlannedCommit, PlannedMerge};
use crate::publish::{CommitIntent, FilesystemOperation};
use crate::publisher::MergeReservation;
use crate::{
    ActorId, Commit, CommitId, CoreError, DeleteOptions, ErrorCode, LoonFs, MergeForkOptions,
    MoveOptions, Namespace, NamespaceSessionStatus, Result, Writable,
};
use futures::future::BoxFuture;
use loonfs_core::MergeRequest;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{request_lines, KeyPredicate, RecordingStore};
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::{
    AbsolutePath, CommitSeq, ContentId, ContentLayout, DeleteDirectoryBehavior, ExtentObject,
    ManifestNo, MergeConflictKind,
};
use std::assert_matches;
use std::sync::Arc;
use tempfile::TempDir;

struct Family {
    _directory: TempDir,
    store: crate::SharedObjectStore,
    runtime: LoonFs<Writable>,
    main: Namespace<Writable>,
    fork: Namespace<Writable>,
}

fn actor() -> ActorId {
    loonfs_test_support::test_actor()
}

/// Creates `main` with `/a.txt`, `/d/x.txt`, and `/d/y.txt`, forks it, and
/// writes `/b.txt` in the fork.
async fn family() -> Family {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    family_on(directory, store).await
}

/// Creates the family of [`family`] in a runtime on `store`, which stores
/// its objects in `directory`.
async fn family_on(directory: TempDir, store: crate::SharedObjectStore) -> Family {
    family_with(directory, store, crate::RuntimeConfig::default()).await
}

/// Creates the family of [`family`] in a runtime whose inline threshold is 0,
/// so that each put uploads its file and each fold writes every chain with
/// new bytes to an object, for a test whose subject is those objects.
async fn family_folding_to_objects() -> Family {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let mut config = crate::RuntimeConfig::default();
    config.inline_content.inline_content_threshold_bytes = 0;
    family_with(directory, store, config).await
}

/// Creates the family of [`family_on`] in a runtime with `config`.
async fn family_with(
    directory: TempDir,
    store: crate::SharedObjectStore,
    config: crate::RuntimeConfig,
) -> Family {
    let main_id = namespace_id("main");
    let runtime = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(writer_id("merge-writer"))
        .config(config)
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor());
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    for path in ["/a.txt", "/d/x.txt", "/d/y.txt"] {
        main.put_file(path, b"a").await.expect("seed");
    }
    let fork_id = namespace_id("main-fork");
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime.open_namespace(&fork_id).await.expect("open fork");
    fork.put_file("/b.txt", b"b")
        .await
        .expect("write in the fork");
    Family {
        _directory: directory,
        store,
        runtime,
        main,
        fork,
    }
}

impl Family {
    fn request(&self, commit_id: &str) -> MergeRequest {
        MergeRequest {
            source_namespace_id: self.fork.id().clone(),
            through_seq: None,
            after_seq: None,
            commit_id: CommitId::parse(commit_id).expect("commit id"),
            actor_id: actor(),
            message: None,
        }
    }

    /// Plans `request` under a reservation that the plan takes.
    async fn plan(&self, request: &MergeRequest) -> PlannedCommit {
        match self.main.plan_merge(request, None).await.expect("plan") {
            PlannedMerge::Candidate(planned) => *planned,
            PlannedMerge::Committed(commit) => panic!("expected a plan, got {commit:?}"),
        }
    }

    /// Deletes `/d` in the fork, so a merge deletes a directory.
    async fn delete_d_in_the_fork(&self) {
        self.fork
            .delete_path_with_options(
                "/d",
                &DeleteOptions {
                    behavior: DeleteDirectoryBehavior::Recursive,
                    ..DeleteOptions::default()
                },
            )
            .await
            .expect("delete the directory in the fork");
    }

    /// Returns the current manifest numbers of `main` and the fork.
    async fn manifest_nos(&self) -> Vec<Option<ManifestNo>> {
        let maintenance = self.runtime.maintenance();
        let mut numbers = Vec::new();
        for namespace in [&self.main, &self.fork] {
            let diagnostics = maintenance
                .diagnostics(namespace.id())
                .await
                .expect("diagnostics");
            numbers.push(diagnostics.current_manifest_no);
        }
        numbers
    }

    /// Returns the content ID of `path` in `namespace`, and the layout that
    /// `namespace`'s current view records for that chain.
    async fn layout(
        &self,
        namespace: &Namespace<Writable>,
        path: &str,
    ) -> (ContentId, ContentLayout) {
        let entry = namespace.stat(path).await.expect("stat the file");
        let content_id = entry
            .content_ref()
            .expect("a file's content reference")
            .content_id
            .clone();
        let layout = loonfs_core::test_support::content_layout(
            self.store.as_ref(),
            namespace.id(),
            &content_id,
        )
        .await
        .expect("a layout of the chain");
        (content_id, layout)
    }

    /// Reads `path` in `namespace` as a reader with nothing cached.
    async fn fresh_read(&self, namespace: &Namespace<Writable>, path: &str) -> Vec<u8> {
        crate::test_support::fresh_reader(self.store.clone())
            .await
            .namespace(namespace.id())
            .read_file(path)
            .await
            .expect("a fresh read")
            .bytes
    }

    /// Returns the head sequence of `namespace` as a reader with nothing
    /// cached reads it from the store.
    async fn fresh_head_seq(&self, namespace: &Namespace<Writable>) -> CommitSeq {
        crate::test_support::fresh_reader(self.store.clone())
            .await
            .namespace(namespace.id())
            .metadata()
            .await
            .expect("a fresh read of the metadata")
            .head_seq
    }

    /// Commits a file in `main` that no merge here touches.
    async fn write_main(&self, path: &str) {
        self.main
            .put_file(path, b"main")
            .await
            .expect("an unrelated write in main");
    }

    /// Creates 1,024 directories in the fork below a directory whose path
    /// has 15 components of 240 bytes, merges them into `main`, and then
    /// renames each directory in the fork and back again, so the fork's next
    /// merge has an empty net change. The renames commit 256 moves at a
    /// time, which stays below the namespace's admitted bytes.
    ///
    /// Each directory's path is about 3,600 bytes, and a path cache entry
    /// with the path's components and its hash table slot estimates at about
    /// 7.7 KB. The next plan reads each directory at the range's start and
    /// at its end, so its path caches estimate at about 15 MiB, which is
    /// more than the reservation floor of 8 MiB.
    async fn undo_renames_in_the_fork(&self) {
        let parent = format!("/{}", vec!["p".repeat(240); 15].join("/"));
        let path = |name: &str, index: usize| {
            AbsolutePath::parse(format!("{parent}/{name}-{index:04}")).expect("path")
        };
        let commit = |operations| {
            self.fork.commit(CommitIntent {
                commit_id: CommitId::generate(),
                actor_id: actor(),
                subject: None,
                message: None,
                operations,
                preconditions: Vec::new(),
            })
        };
        let parents = FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse(&parent).expect("path"),
            parents: true,
        };
        let creates = (0..1024).map(|index| FilesystemOperation::CreateDirectory {
            path: path("d", index),
            parents: false,
        });
        commit(std::iter::once(parents).chain(creates).collect())
            .await
            .expect("create the directories in the fork");
        self.main
            .merge_fork(self.fork.id())
            .await
            .expect("merge the directories");
        for (from, to) in [("d", "m"), ("m", "d")] {
            for first in (0..1024).step_by(256) {
                let moves = (first..first + 256).map(|index| {
                    FilesystemOperation::move_path(
                        path(from, index),
                        path(to, index),
                        &MoveOptions::default(),
                    )
                });
                commit(moves.collect())
                    .await
                    .expect("rename the directories in the fork");
            }
        }
    }

    /// Commits `planned` as the merge route does, and plans again with
    /// `replan` after a commit that `main` changed under.
    async fn commit<'a>(
        &'a self,
        request: &MergeRequest,
        planned: PlannedCommit,
        replan: impl FnMut(MergeRequest, MergeReservation) -> BoxFuture<'a, Result<PlannedMerge>>,
    ) -> Result<Commit> {
        let recorded = self
            .main
            .commit_merge(
                &mut request.clone(),
                PlannedMerge::Candidate(Box::new(planned)),
                replan,
            )
            .await?;
        Ok(recorded.into_commit())
    }
}

/// Checks that a merge records the actor of the handle that merges it.
#[tokio::test]
async fn a_merge_records_the_actor_of_its_handle() {
    let family = family().await;
    let handle_actor = ActorId::parse("handle-actor").expect("actor id");
    let commit = family
        .main
        .with_actor(handle_actor.clone())
        .merge_fork(family.fork.id())
        .await
        .expect("the merge");
    assert_eq!(commit.committed_by, handle_actor);
}

/// Checks that a merge candidate committed through `commit_candidate`
/// commits as the next commit of this namespace, with the merge record of
/// its plan, under a reservation of the merge
/// allowance that it releases when the commit settles.
#[tokio::test]
async fn a_merge_candidate_commits_through_commit_candidate() {
    let family = family().await;
    let planned = family.plan(&family.request("merge")).await;
    drop(planned.reservation);
    let budget = family.runtime.execution_budget().clone();
    assert_eq!(budget.stats().admitted_merge_bytes, 0);
    let head_seq = family
        .main
        .strong()
        .metadata()
        .await
        .expect("metadata")
        .head_seq;
    let commit = family
        .main
        .commit_candidate(planned.candidate)
        .await
        .expect("the merge commits");
    assert_eq!(commit.committed_seq, CommitSeq(head_seq.0 + 1));
    let merge = commit.merge.expect("a merge commit");
    assert_eq!(&merge.source_namespace_id, family.fork.id());
    assert_eq!(
        (merge.source_after_seq, merge.source_through_seq),
        (
            planned.record.source_after_seq,
            planned.record.source_through_seq
        )
    );
    assert_eq!(budget.stats().admitted_merge_bytes, 0);
}

/// Checks that a merge planned before another merge of the same fork
/// committed, and submitted after that merge settled, reaches the writer's
/// range check, which refuses it with `merge_range_conflict` because the
/// first merge already applied its range.
#[tokio::test]
async fn a_merge_planned_before_another_commits_fails_the_range_check() {
    let family = family().await;
    let late = family.plan(&family.request("late")).await;
    drop(late.reservation);
    family
        .main
        .merge_fork_with_options(
            family.fork.id(),
            &MergeForkOptions {
                commit_id: Some(CommitId::parse("first").expect("commit id")),
                ..MergeForkOptions::default()
            },
        )
        .await
        .expect("the first merge");

    let reservation = family
        .main
        .session()
        .reserve_merge()
        .expect("a reservation");
    let error = family
        .main
        .submit_merge(late.candidate, &reservation)
        .await
        .expect_err("the late merge repeats the first merge's range");
    assert_eq!(error.code(), ErrorCode::MergeRangeConflict);
}

/// Checks that a merge reserves its share of the merge allowance before it
/// plans and keeps the reservation until its commit settles. While the other
/// reservations fill the allowance, a merge gets `server_busy`, commits
/// nothing, and leaves the allowance as it was, and the same merge commits
/// once the allowance has room.
#[tokio::test]
async fn a_merge_keeps_its_reservation_from_its_plan() {
    let family = family().await;
    let budget = family.runtime.execution_budget().clone();
    let floor = 8 * 1024 * 1024;
    let planned = family.plan(&family.request("first")).await;
    assert_eq!(budget.stats().admitted_merges, 1);
    assert_eq!(budget.stats().admitted_merge_bytes, floor);
    family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect("the first merge");
    drop(planned.reservation);
    assert_eq!(budget.stats().admitted_merge_bytes, 0);

    family
        .fork
        .put_file("/c.txt", b"c")
        .await
        .expect("write in the fork");
    let others = (0..budget.max_merge_bytes().get() / floor)
        .map(|_| {
            family
                .main
                .session()
                .reserve_merge()
                .expect("a reservation")
        })
        .collect::<Vec<_>>();
    let full = budget.stats();
    let head = family.fresh_head_seq(&family.main).await;
    let error = family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect_err("the allowance is full");
    assert_eq!(error.code(), ErrorCode::ServerBusy);
    assert_eq!(budget.stats(), full);
    assert_eq!(
        family.fresh_head_seq(&family.main).await,
        head,
        "the refused merge commits nothing"
    );
    drop(others);
    family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect("the merge once the allowance has room");
}

/// Checks that a merge whose net change is empty reserves the memory that
/// its plan uses. The plan's path caches grow the reservation above the
/// floor (see [`Family::undo_renames_in_the_fork`]), the merge commits a
/// merge record with no changes, and the reservation returns to the
/// allowance once the merge settles.
#[tokio::test]
async fn a_merge_of_an_undone_change_reserves_the_memory_that_its_plan_uses() {
    let family = family().await;
    family.undo_renames_in_the_fork().await;
    let budget = family.runtime.execution_budget().clone();
    let planned = family.plan(&family.request("undone")).await;
    let reserved = budget.stats().admitted_merge_bytes;
    assert!(reserved > 8 * 1024 * 1024, "{reserved} bytes reserved");
    let commit = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect("the merge")
        .into_commit();
    assert!(commit.merge.is_some());
    assert_eq!(commit.events, Vec::new());
    drop(planned.reservation);
    assert_eq!(budget.stats().admitted_merge_bytes, 0);
}

/// Checks that a merge whose plan uses more memory than the other merges'
/// reservations leave room for gets `server_busy`, commits nothing, and
/// leaves the allowance as it was. The other reservations leave one floor
/// of 8 MiB, which the plan's path caches outgrow (see
/// [`Family::undo_renames_in_the_fork`]).
#[tokio::test]
async fn a_merge_whose_plan_memory_doesnt_fit_beside_other_reservations_is_busy() {
    let family = family().await;
    family.undo_renames_in_the_fork().await;
    let budget = family.runtime.execution_budget().clone();
    let floor = 8 * 1024 * 1024;
    let others = (1..budget.max_merge_bytes().get() / floor)
        .map(|_| {
            family
                .main
                .session()
                .reserve_merge()
                .expect("a reservation")
        })
        .collect::<Vec<_>>();
    let full = budget.stats();
    let head = family.fresh_head_seq(&family.main).await;
    let error = family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect_err("the plan's memory doesn't fit");
    assert_eq!(error.code(), ErrorCode::ServerBusy);
    assert_eq!(budget.stats(), full);
    assert_eq!(
        family.fresh_head_seq(&family.main).await,
        head,
        "the refused merge commits nothing"
    );
    drop(others);
}

/// Checks that a merge after the caller dropped the fork's handle, right
/// after a commit, merges that commit. The fork's session ends on the fork's
/// first manifest, which folded none of the fork's commits, so the runtime
/// keeps the fork's head on that manifest, and the merge has to fold the
/// commit from the fork's WAL tail.
#[tokio::test]
async fn a_merge_after_the_forks_handle_is_dropped_merges_its_last_commit() {
    let Family {
        _directory: _store,
        runtime,
        main,
        fork,
        ..
    } = family().await;
    let fork_id = fork.id().clone();
    let last = fork
        .put_file("/c.txt", b"c")
        .await
        .expect("write in the fork");
    drop(fork);
    runtime.drain().await.expect("end the fork's session");

    let merged = main.merge_fork(&fork_id).await.expect("the merge");
    let record = merged.merge.expect("a merge record");
    assert_eq!(record.source_through_seq, last.committed_seq);
    let file = main
        .read_file("/c.txt")
        .await
        .expect("the fork's last file");
    assert_eq!(file.bytes, b"c");
}

/// Checks that a merge folds the fork's commits above a manifest that
/// folded some of them. A fold of the fork covers `/b.txt`, the fork then
/// commits `/c.txt`, and its handle is dropped, so the runtime keeps the
/// fork's head on that manifest. The merge applies both files, through the
/// fork's head.
#[tokio::test]
async fn a_merge_folds_the_forks_commits_above_a_folded_manifest() {
    let Family {
        _directory: _store,
        runtime,
        main,
        fork,
        ..
    } = family().await;
    let fork_id = fork.id().clone();
    fork.fold_wal().await.expect("fold the fork's first commit");
    let last = fork
        .put_file("/c.txt", b"c")
        .await
        .expect("write in the fork");
    drop(fork);
    runtime.drain().await.expect("end the fork's session");

    let merged = main.merge_fork(&fork_id).await.expect("the merge");
    let record = merged.merge.expect("a merge record");
    assert_eq!(record.source_through_seq, last.committed_seq);
    for (path, bytes) in [("/b.txt", &b"b"[..]), ("/c.txt", &b"c"[..])] {
        let file = main.read_file(path).await.expect("the fork's file");
        assert_eq!(file.bytes, bytes, "{path}");
    }
}

/// Checks that a merge's plan folds the fork, whose `/b.txt` is in its WAL
/// tail, and takes a snapshot of the folded manifest, so the snapshot's head
/// is the fork's head, and that the snapshot stays in the fork's snapshot
/// listing after the merge commits, until it expires. The plan folds only
/// the fork. The request's commit ID is the longest that the commit ID
/// grammar accepts.
#[tokio::test]
async fn a_merge_leaves_the_snapshot_its_plan_took_on_the_folded_fork_to_expire() {
    let family = family().await;
    let request = family.request(&"m".repeat(128));
    let manifests = family.manifest_nos().await;
    let fork_head = family
        .fork
        .strong()
        .metadata()
        .await
        .expect("metadata")
        .head_seq;
    let planned = family.plan(&request).await;
    let folded = family.manifest_nos().await;
    assert_eq!(folded[0], manifests[0], "the plan doesn't fold main");
    assert!(
        folded[1] > manifests[1],
        "the plan folds the fork: {folded:?}"
    );
    let page = family
        .fork
        .list_snapshots()
        .page()
        .await
        .expect("the fork's snapshots while the merge is planned");
    let [snapshot] = &page.snapshots[..] else {
        panic!(
            "the plan takes one snapshot of the fork: {:?}",
            page.snapshots
        );
    };
    assert_eq!(snapshot.name, None, "the plan's snapshot has no name");
    assert_eq!(Some(snapshot.snapshot_id.manifest_no()), folded[1]);
    assert_eq!(snapshot.captured_seq, fork_head, "{snapshot:?}");
    let mut replans = 0;
    family
        .commit(&request, planned, |request, reservation| {
            replans += 1;
            let main = &family.main;
            Box::pin(async move { main.plan_merge(&request, Some(reservation)).await })
        })
        .await
        .expect("the merge");
    assert_eq!(replans, 0, "the plan commits");
    let after = family
        .fork
        .list_snapshots()
        .page()
        .await
        .expect("the fork's snapshots after the merge");
    assert_eq!(
        after.snapshots, page.snapshots,
        "the snapshot stays until it expires"
    );
}

/// Checks that a retry of a merge that's still planned plans and commits the
/// merge, and that the first plan's commit, submitted after the retry
/// committed, returns the retry's commit from the writer's receipt check, so
/// the merge is applied once.
#[tokio::test]
async fn a_retry_of_a_merge_in_flight_commits_the_merge_once() {
    let family = family().await;
    let request = family.request("merge");
    let PlannedCommit {
        candidate,
        reservation,
        ..
    } = family.plan(&request).await;
    let options = MergeForkOptions {
        commit_id: Some(request.commit_id.clone()),
        ..MergeForkOptions::default()
    };
    let retried = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("the retry");
    let head = family.fresh_head_seq(&family.main).await;
    let merged = family
        .main
        .submit_merge(candidate, &reservation)
        .await
        .expect("the first plan's commit")
        .into_commit();
    assert_eq!(merged, retried);
    assert_eq!(
        family.fresh_head_seq(&family.main).await,
        head,
        "the merge is applied once"
    );
}

/// Checks that a retry of a merge that committed returns the merge and folds
/// neither namespace. `main` and the fork each have a later commit in their
/// WAL tails when the retry runs, and neither publishes a manifest.
#[tokio::test]
async fn a_retry_of_a_committed_merge_folds_nothing() {
    let family = family().await;
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("merge").expect("commit id")),
        ..MergeForkOptions::default()
    };
    let merged = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("the merge");
    family.write_main("/later.txt").await;
    family
        .fork
        .put_file("/c.txt", b"c")
        .await
        .expect("a later commit in the fork");
    let before = family.manifest_nos().await;
    let retried = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("the retry");
    assert_eq!(retried, merged);
    assert_eq!(family.manifest_nos().await, before);
}

/// Checks that a retry through one runtime of a merge that another runtime
/// committed returns the original merge after the fork was deleted. Runtime
/// A's writer session on `main` has a position from before runtime B's
/// merge. The retry's receipt lookup confirms the position first, so the
/// lookup reads B's merge and the retry never reads the deleted fork.
#[tokio::test]
async fn a_retry_of_a_merge_that_another_runtime_committed_finds_the_receipt_after_the_fork_is_deleted(
) {
    let directory = tempfile::tempdir().expect("tempdir");
    let store: crate::SharedObjectStore =
        Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let family = family_on(directory, store.clone()).await;
    family.write_main("/later.txt").await;
    let other = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(writer_id("other-merge-writer"))
        .build()
        .await
        .expect("the other runtime")
        .with_actor(loonfs_test_support::test_actor());
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("merge").expect("commit id")),
        ..MergeForkOptions::default()
    };
    let other_main = other
        .open_namespace(family.main.id())
        .await
        .expect("open main");
    let merged = other_main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("the merge in the other runtime");
    other
        .open_namespace(family.fork.id())
        .await
        .expect("open the fork")
        .delete()
        .await
        .expect("delete the fork");
    let retried = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("the retry");
    assert_eq!(retried.committed_seq, merged.committed_seq);
    assert_eq!(retried.commit_id, merged.commit_id);
}

/// Checks that a merge's delete of a file expects the file's revision. `main`
/// writes `/a.txt`, which the fork deleted, between the plan and the commit,
/// the commit fails with `stale_revision`, and the next plan reports the
/// change as a `content` conflict. The fork commits again before the next
/// plan, and that plan folds the fork before it finds the conflict, so the
/// refused merge leaves the fork folded.
#[tokio::test]
async fn a_merge_that_deletes_a_file_plans_again_after_a_write() {
    let family = family().await;
    family
        .fork
        .delete_path("/a.txt")
        .await
        .expect("delete in the fork");
    let request = family.request("delete-a");
    let planned = family.plan(&request).await;
    family
        .main
        .put_file_with_options(
            "/a.txt",
            b"target",
            &crate::PutFileOptions {
                behavior: loonfs_types::DestinationBehavior::Replace,
                ..crate::PutFileOptions::default()
            },
        )
        .await
        .expect("edit in main");

    let error = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect_err("the file changed");
    assert_eq!(error.code(), ErrorCode::StaleRevision);
    family
        .fork
        .put_file("/later.txt", b"later")
        .await
        .expect("a later commit in the fork");
    let before = family.manifest_nos().await;
    let Err(error) = family
        .main
        .plan_merge(&request, Some(planned.reservation))
        .await
    else {
        panic!("the second plan finds the conflict");
    };
    assert_matches!(
        error,
        crate::Error::Core(CoreError::MergeConflict { ref conflict, .. })
            if conflict.kind() == MergeConflictKind::Content
    );
    assert!(
        family.manifest_nos().await[1] > before[1],
        "the refused plan folded the fork"
    );
}

/// Checks that a merge that deletes a directory expects the head that it was
/// planned at. A file created below the directory between planning and
/// publication fails the commit with `stale_head`, and the next plan reports
/// the directory as a `subtree` conflict.
#[tokio::test]
async fn a_merge_that_deletes_a_directory_plans_again_after_the_head_moves() {
    let family = family().await;
    family.delete_d_in_the_fork().await;
    let request = family.request("delete-d");
    let planned = family.plan(&request).await;
    family.write_main("/d/new.txt").await;

    let error = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect_err("the head moved");
    assert_eq!(error.code(), ErrorCode::StaleHead);
    let Err(error) = family
        .main
        .plan_merge(&request, Some(planned.reservation))
        .await
    else {
        panic!("the second plan finds the conflict");
    };
    assert_matches!(
        error,
        crate::Error::Core(CoreError::MergeConflict { ref conflict, .. })
            if conflict.kind() == MergeConflictKind::Subtree
    );
}

/// Checks that a merge that moves a directory expects the head that it was
/// planned at, so an unrelated commit between planning and publication
/// fails it with `stale_head`.
#[tokio::test]
async fn a_merge_that_moves_a_directory_expects_its_head() {
    let family = family().await;
    family
        .fork
        .move_path("/d", "/e")
        .await
        .expect("move the directory in the fork");
    let planned = family.plan(&family.request("move-d")).await;
    family.write_main("/other.txt").await;
    let error = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect_err("the head moved");
    assert_eq!(error.code(), ErrorCode::StaleHead);
}

/// Checks that a merge that moves a file through a temporary name expects
/// the head that it was planned at. The fork swaps the names of `/d/x.txt`
/// and `/d/y.txt`, so one of them moves through a temporary name, and `main`
/// renames `/d` to `/e` between planning and publication. The commit fails
/// with `stale_head`, and the next plan commits the swap under `/e`.
#[tokio::test]
async fn a_merge_through_a_temporary_name_plans_again_after_a_rename() {
    let family = family().await;
    let x = family.main.stat("/d/x.txt").await.expect("x").inode_id;
    let y = family.main.stat("/d/y.txt").await.expect("y").inode_id;
    for (from, to) in [
        ("/d/x.txt", "/d/t.txt"),
        ("/d/y.txt", "/d/x.txt"),
        ("/d/t.txt", "/d/y.txt"),
    ] {
        family
            .fork
            .move_path(from, to)
            .await
            .expect("swap the names in the fork");
    }
    let request = family.request("swap");
    let planned = family.plan(&request).await;
    family
        .main
        .move_path("/d", "/e")
        .await
        .expect("rename the directory in main");

    let error = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect_err("the head moved");
    assert_eq!(error.code(), ErrorCode::StaleHead);
    let PlannedMerge::Candidate(planned) = family
        .main
        .plan_merge(&request, Some(planned.reservation))
        .await
        .expect("the second plan")
    else {
        panic!("expected a plan");
    };
    family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect("the second plan commits");
    let swapped = family.main.stat("/e/x.txt").await.expect("x.txt under /e");
    assert_eq!(swapped.inode_id, y);
    let swapped = family.main.stat("/e/y.txt").await.expect("y.txt under /e");
    assert_eq!(swapped.inode_id, x);
}

/// Checks that a merge with no directory change doesn't expect its head, so
/// it commits after an unrelated commit between planning and publication.
#[tokio::test]
async fn a_merge_without_a_directory_change_commits_after_an_unrelated_commit() {
    let family = family().await;
    let planned = family.plan(&family.request("files")).await;
    family.write_main("/other.txt").await;
    let commit = family
        .main
        .submit_merge(planned.candidate, &planned.reservation)
        .await
        .expect("the merge")
        .into_commit();
    assert!(commit.merge.is_some());
}

/// Checks that a merge whose head moved commits on its second plan.
#[tokio::test]
async fn a_merge_commits_on_its_second_plan() {
    let family = family().await;
    family.delete_d_in_the_fork().await;
    let request = family.request("replan");
    let planned = family.plan(&request).await;
    family.write_main("/other.txt").await;
    let mut plans = 1;
    let commit = family
        .commit(&request, planned, |request, reservation| {
            plans += 1;
            let main = &family.main;
            Box::pin(async move { main.plan_merge(&request, Some(reservation)).await })
        })
        .await
        .expect("the second plan commits");
    assert_eq!(plans, 2);
    assert!(commit.merge.is_some());
}

/// Checks that a merge plans again after any failed precondition, and not
/// only `stale_head`. `main` changes a file that the fork edited between the
/// plan and the commit, the commit fails with `stale_revision`, and the next
/// plan reports the change as a `content` conflict.
#[tokio::test]
async fn a_merge_plans_again_after_a_stale_revision() {
    let family = family().await;
    family
        .fork
        .put_file_with_options(
            "/a.txt",
            b"source",
            &crate::PutFileOptions {
                behavior: loonfs_types::DestinationBehavior::Replace,
                ..crate::PutFileOptions::default()
            },
        )
        .await
        .expect("edit in the fork");
    let request = family.request("edit");
    let planned = family.plan(&request).await;
    family
        .main
        .put_file_with_options(
            "/a.txt",
            b"target",
            &crate::PutFileOptions {
                behavior: loonfs_types::DestinationBehavior::Replace,
                ..crate::PutFileOptions::default()
            },
        )
        .await
        .expect("edit in main");
    let error = family
        .commit(&request, planned, |request, reservation| {
            let main = &family.main;
            Box::pin(async move { main.plan_merge(&request, Some(reservation)).await })
        })
        .await
        .expect_err("the second plan finds the conflict");
    assert_matches!(
        error,
        crate::Error::Core(CoreError::MergeConflict { ref conflict, .. })
            if conflict.kind() == MergeConflictKind::Content
    );
}

/// Checks that a merge plans again after another writer takes a name that
/// the merge's create needs. `main` creates `/b.txt`, which the fork created,
/// between the plan and the commit, the commit fails with `path_conflict`,
/// and the next plan reports the taken name as a `name` conflict.
#[tokio::test]
async fn a_merge_plans_again_after_another_writer_takes_its_name() {
    let family = family().await;
    let request = family.request("create");
    let planned = family.plan(&request).await;
    family
        .main
        .put_file("/b.txt", b"main")
        .await
        .expect("create the fork's name in main");
    let error = family
        .commit(&request, planned, |request, reservation| {
            let main = &family.main;
            Box::pin(async move { main.plan_merge(&request, Some(reservation)).await })
        })
        .await
        .expect_err("the second plan finds the conflict");
    assert_matches!(
        error,
        crate::Error::Core(CoreError::MergeConflict { ref conflict, .. })
            if conflict.kind() == MergeConflictKind::Name
    );
}

/// Checks that a merge whose head moves before each of its commits returns
/// `store_contention`, with the cause `lost_race`, after four plans,
/// although each commit failed on the head precondition that the merge set.
#[tokio::test]
async fn a_merge_returns_store_contention_after_four_plans() {
    let family = family().await;
    family.delete_d_in_the_fork().await;
    let request = family.request("stale");
    let planned = family.plan(&request).await;
    family.write_main("/other-1.txt").await;
    let mut plans = 1;
    let error = family
        .commit(&request, planned, |request, reservation| {
            plans += 1;
            let path = format!("/other-{plans}.txt");
            let family = &family;
            Box::pin(async move {
                let planned = family.main.plan_merge(&request, Some(reservation)).await;
                family.write_main(&path).await;
                planned
            })
        })
        .await
        .expect_err("every plan is stale");
    assert_eq!(error.code(), ErrorCode::StoreContention);
    assert_eq!(
        error.details().and_then(|details| details.cause),
        Some(loonfs_types::ErrorCause::LostRace)
    );
    assert_eq!(plans, 4);
}

/// Checks that a plan after `stale_head` returns the merge when a retry
/// under the same commit ID committed it in between.
#[tokio::test]
async fn a_second_plan_returns_the_merge_that_a_retry_committed() {
    let family = family().await;
    family.delete_d_in_the_fork().await;
    let request = family.request("retried");
    let planned = family.plan(&request).await;
    family.write_main("/other.txt").await;
    let retried = Arc::new(std::sync::Mutex::new(None));
    let commit = family
        .commit(&request, planned, |request, reservation| {
            let retried = Arc::clone(&retried);
            let family = &family;
            Box::pin(async move {
                drop(reservation);
                let options = MergeForkOptions {
                    commit_id: Some(request.commit_id.clone()),
                    ..MergeForkOptions::default()
                };
                let commit = family
                    .main
                    .merge_fork_with_options(family.fork.id(), &options)
                    .await
                    .expect("the retry commits");
                *retried.lock().expect("lock") = Some(commit);
                family.main.plan_merge(&request, None).await
            })
        })
        .await
        .expect("the second plan finds the receipt");
    assert_eq!(Some(commit), retried.lock().expect("lock").take());
}

/// Checks that a plan after `stale_head` keeps the first plan's range, so
/// another merge of the fork that committed in between returns
/// `merge_range_conflict`.
#[tokio::test]
async fn a_second_plan_after_another_merge_is_a_range_conflict() {
    let family = family().await;
    family.delete_d_in_the_fork().await;
    let request = family.request("mine");
    let planned = family.plan(&request).await;
    family.write_main("/other.txt").await;
    let error = family
        .commit(&request, planned, |request, reservation| {
            let family = &family;
            Box::pin(async move {
                drop(reservation);
                family
                    .main
                    .merge_fork(family.fork.id())
                    .await
                    .expect("another merge of the fork");
                family.main.plan_merge(&request, None).await
            })
        })
        .await
        .expect_err("the range moved");
    assert_eq!(error.code(), ErrorCode::MergeRangeConflict);
}

/// Checks that a source that doesn't exist returns `namespace_not_found`, and
/// a fork that was deleted returns `namespace_deleted`, each with
/// `namespace_id` set to the source, and that the merge leaves the session of
/// the namespace it merges into open. A retry of a merge that committed
/// before the fork was deleted still returns the merge.
#[tokio::test]
async fn a_source_that_isnt_a_live_fork_returns_the_sources_error() {
    let family = family().await;
    let missing = namespace_id("missing");
    let options = MergeForkOptions {
        commit_id: Some(CommitId::parse("before").expect("commit id")),
        ..MergeForkOptions::default()
    };
    let merged = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("a merge before the delete");
    family.fork.delete().await.expect("delete the fork");
    let retried = family
        .main
        .merge_fork_with_options(family.fork.id(), &options)
        .await
        .expect("a retry after the delete");
    assert_eq!(retried, merged);
    for (source, code) in [
        (&missing, ErrorCode::NamespaceNotFound),
        (family.fork.id(), ErrorCode::NamespaceDeleted),
    ] {
        let error = family
            .main
            .merge_fork(source)
            .await
            .expect_err("not a live fork");
        assert_eq!(error.code(), code, "{source}");
        assert_eq!(
            error
                .details()
                .and_then(|details| details.namespace_id)
                .as_ref(),
            Some(source),
            "{source}"
        );
    }
    assert_eq!(family.main.session_status(), NamespaceSessionStatus::Open);
    family
        .main
        .put_file("/after.txt", b"after")
        .await
        .expect("main still takes writes");
}

/// Returns the family of [`family`] on a store that records every request,
/// with the log cleared. The runtime's writer sessions on `main` and the fork
/// have positions that their own commits checked moments ago.
async fn recorded_family() -> (Family, Arc<RecordingStore<LocalFsStore>>) {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let family = family_on(directory, store.clone()).await;
    store.reset();
    (family, store)
}

/// Checks the exact requests of a merge in a writer runtime with fresh
/// positions on both namespaces. The fork's `/b.txt` is a piece in the
/// fork's WAL tail, so the merge folds the fork, and it doesn't fold `main`.
#[tokio::test]
async fn a_merge_with_fresh_positions_sends_these_requests_in_order() {
    let (family, store) = recorded_family().await;
    family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect("the merge");
    let expected = [
        // The receipt lookup is a `strong` read of `main`, so it checks
        // `main`'s position with a successor HEAD and a boundary read. The
        // checks before the plan, and the plan's read of the fork, read the
        // fork's position as it is and send no request.
        "head main MetadataManifest 00000000000000000005",
        "get main Boundary",
        // The fold of the fork's tail through the session's position, which
        // publishes the fork's manifest 4.
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataSegment",
        "put main-fork MetadataManifest 00000000000000000004",
        "get main-fork Boundary",
        // The snapshot of manifest 4: the record write, then the
        // verification that manifest 4 is still current.
        "put main-fork Snapshot",
        "head main-fork MetadataManifest 00000000000000000005",
        "get main-fork Boundary",
        // The plan writes `/b.txt`'s inline extent from the fork's folded
        // rows as one extent under the pool's prefix, so the commit's
        // reference has a layout.
        "assemble pool ContentBlob",
        // The commit is one WAL put.
        "put main WalObject 00000000000000000005",
    ];
    assert_eq!(request_lines(&store.take()), expected);
}

/// Checks that a `strong` next-range query in a writer runtime with fresh
/// positions checks each position once, with a successor HEAD and a
/// boundary read, as a `strong` read of a position does.
#[tokio::test]
async fn the_next_merge_range_with_fresh_positions_checks_each_position() {
    let (family, store) = recorded_family().await;
    family
        .main
        .strong()
        .next_merge_range(family.fork.id())
        .await
        .expect("the next range");
    assert_eq!(
        request_lines(&store.take()),
        [
            "head main MetadataManifest 00000000000000000005",
            "get main Boundary",
            "head main-fork MetadataManifest 00000000000000000004",
            "get main-fork Boundary",
        ]
    );
}

/// Returns, for each extent of `layout`, its chain, the length of its span
/// object, and the range of the object it reads. A span object's ID is
/// random, so a test compares a layout's extents through this list, and
/// compares the extents themselves to check that two layouts list the same
/// object.
fn span_extents(layout: &ContentLayout) -> Vec<(ContentId, u64, u64, u64)> {
    layout
        .extents
        .iter()
        .map(|extent| {
            let ExtentObject::Span { .. } = extent.object else {
                panic!("the extent should be a span object: {extent:?}");
            };
            (
                extent.content_id.clone(),
                extent.object_bytes,
                extent.offset,
                extent.length,
            )
        })
        .collect()
}

/// Checks that a merge of files whose bytes are pieces in the fork's WAL
/// tail folds the fork first, so each file is an inline extent in the
/// fork's folded manifest, and writes each inline extent's bytes as one
/// extent. `main`'s view lists that extent under the fork as the chain's
/// creator, and a reader with nothing cached reads the bytes in `main`.
#[tokio::test]
async fn a_merge_folds_the_fork_and_writes_the_forks_inline_extents() {
    let family = family().await;
    family
        .fork
        .put_file("/c.txt", b"cc")
        .await
        .expect("write in the fork");
    let before = family.manifest_nos().await;
    family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect("the merge");
    let after = family.manifest_nos().await;
    assert!(after[1] > before[1], "the merge folds the fork: {after:?}");
    for (path, bytes) in [("/b.txt", &b"b"[..]), ("/c.txt", &b"cc"[..])] {
        let (_, folded) = family.layout(&family.fork, path).await;
        assert_eq!(
            (folded.extents.as_slice(), folded.inline_extent_bytes),
            (&[][..], u64::try_from(bytes.len()).expect("a small file")),
            "{path}"
        );
        let (content_id, layout) = family.layout(&family.main, path).await;
        let length = u64::try_from(bytes.len()).expect("a small file");
        assert_eq!(layout.creator_namespace_id, *family.fork.id(), "{path}");
        assert_eq!(
            span_extents(&layout),
            [(content_id, length, 0, length)],
            "{path}"
        );
        assert_eq!(family.fresh_read(&family.main, path).await, bytes, "{path}");
    }
}

/// Checks that a merge's fold of the fork writes the fork's file to an inline
/// extent, while `main` gets a span object of those bytes, and that a later
/// merge of an append in the fork's tail folds the append into the fork's
/// inline extent and writes that inline extent to one new span object,
/// because a merge commit's layout never has an inline extent. Both
/// namespaces read the same bytes at each step.
#[tokio::test]
async fn a_merge_writes_the_forks_inline_extent_after_each_fold_of_the_fork() {
    let family = family().await;
    let merge = || family.main.merge_fork(family.fork.id());
    merge().await.expect("the first merge");
    let (content_id, folded) = family.layout(&family.fork, "/b.txt").await;
    let (merged_id, merged) = family.layout(&family.main, "/b.txt").await;
    assert_eq!(merged_id, content_id);
    assert_eq!(merged.creator_namespace_id, folded.creator_namespace_id);
    assert_eq!(
        span_extents(&merged),
        [(content_id.clone(), 1, 0, 1)],
        "the merge writes the fork's inline extent to a span object"
    );
    assert_eq!(
        (folded.extents.as_slice(), folded.inline_extent_bytes),
        (&[][..], 1),
        "the fork's fold writes the file to an inline extent"
    );
    for namespace in [&family.main, &family.fork] {
        assert_eq!(family.fresh_read(namespace, "/b.txt").await, b"b");
    }
    family
        .fork
        .append_file("/b.txt", b"++")
        .await
        .expect("append in the fork");
    merge().await.expect("the second merge");
    let (appended, layout) = family.layout(&family.main, "/b.txt").await;
    assert_eq!(appended, content_id, "the fork extends its own chain");
    assert_eq!(layout.creator_namespace_id, *family.fork.id());
    assert_eq!(layout.inline_extent_bytes, 0);
    assert_eq!(span_extents(&layout), [(content_id.clone(), 3, 0, 3)]);
    assert_ne!(
        layout.extents[0], merged.extents[0],
        "the second merge writes a span object of its own"
    );
    for namespace in [&family.main, &family.fork] {
        assert_eq!(family.fresh_read(namespace, "/b.txt").await, b"b++");
    }
}

/// Checks that a merge of a fork whose WAL tail has no commit takes its
/// snapshot on the fork's current manifest, so it publishes no manifest of
/// the fork.
#[tokio::test]
async fn a_merge_of_a_folded_fork_folds_nothing() {
    let family = family().await;
    family.fork.fold_wal().await.expect("fold the fork");
    let before = family.manifest_nos().await;
    family
        .main
        .merge_fork(family.fork.id())
        .await
        .expect("the merge");
    assert_eq!(family.manifest_nos().await[1], before[1]);
    assert_eq!(family.fresh_read(&family.main, "/b.txt").await, b"b");
}

/// Checks that a merge whose `through_seq` is at the start of its range is
/// refused before it takes a snapshot of the fork, so it folds nothing,
/// though the fork's tail has a commit.
#[tokio::test]
async fn a_merge_through_the_start_of_its_range_folds_nothing() {
    let family = family().await;
    let fork_point = family
        .runtime
        .maintenance()
        .diagnostics(family.fork.id())
        .await
        .expect("diagnostics")
        .fork_basis
        .expect("a fork basis")
        .fork_point_seq;
    let before = family.manifest_nos().await;
    let error = family
        .main
        .merge_fork_with_options(
            family.fork.id(),
            &MergeForkOptions {
                through_seq: Some(fork_point),
                ..MergeForkOptions::default()
            },
        )
        .await
        .expect_err("no commits through the range's start");
    assert_matches!(
        error,
        crate::Error::Core(CoreError::InvalidMerge {
            param: "source_through_seq",
            ..
        })
    );
    assert_eq!(family.manifest_nos().await, before);
}

/// Checks that a merge in a runtime with no session of the fork, while
/// another runtime writes the fork, claims the fork to fold its tail, so the
/// other runtime's next commit to the fork returns `writer_fenced`.
#[tokio::test]
async fn a_merge_claims_a_fork_that_another_runtime_writes() {
    let family = family().await;
    let merger = LoonFs::builder_with_store(family.store.clone(), crate::Context::Service)
        .writer_id(writer_id("merging-process"))
        .build()
        .await
        .expect("the merging runtime")
        .with_actor(loonfs_test_support::test_actor());
    let main = merger
        .open_namespace(family.main.id())
        .await
        .expect("open main in the merging runtime");
    main.merge_fork(family.fork.id()).await.expect("the merge");
    let refused = family
        .fork
        .put_file("/c.txt", b"c")
        .await
        .expect_err("the merge claimed the fork");
    assert_eq!(refused.code(), ErrorCode::WriterFenced);
    assert_eq!(family.fresh_read(&main, "/b.txt").await, b"b");
    merger
        .shutdown()
        .await
        .expect("shutdown the merging runtime");
}

/// Checks that a merge that folds its fork returns `writer_fenced` when
/// another process claimed the fork and replaced the fold's manifest before
/// the snapshot was verified, and that the merge sent again takes the fork's
/// snapshot, as the server's retry does.
///
/// The fork's tail has a commit, so the merge folds the fork as the fork's
/// writer session in this runtime. The
/// store blocks the snapshot record's write until a second runtime on the
/// same store has claimed the fork and published an extension's entry on
/// it. The verification then finds the newer manifests, so the fork's
/// session finds its position behind and loads it again, which finds the
/// claim. The merge sent again opens a new session of the fork, which finds
/// the fork's tail empty but for the claim's fence, so it takes the snapshot
/// at the newest manifest without a fold or a claim.
#[tokio::test]
async fn a_merge_snapshots_its_fork_after_another_process_replaced_the_folds_manifest() {
    use loonfs_test_support::stores::{BlockingStore, OperationSelector};
    let directory = tempfile::tempdir().expect("tempdir");
    let fork_id = namespace_id("main-fork");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::snapshot_prefix(&fork_id)),
        OperationSelector::PutCreateIfAbsent,
    ));
    let store: crate::SharedObjectStore = blocking.clone();
    let family = family_on(directory, store.clone()).await;
    let other = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(writer_id("other-process"))
        .build()
        .await
        .expect("the other process's runtime")
        .with_actor(loonfs_test_support::test_actor());
    let replace = async {
        blocking.wait_until_blocked().await;
        let fork = other.open_namespace(&fork_id).await.expect("open the fork");
        let basis = fork
            .load_extension_basis()
            .await
            .expect("the other process loads the fork's basis");
        let name = loonfs_types::ExtensionName::parse("grep").expect("extension name");
        let published = fork
            .install(crate::Build::Extension(crate::engine::ExtensionBuild::new(
                &basis,
                name,
                1,
                Vec::new(),
                serde_json::Map::new(),
            )))
            .await
            .expect("publish the extension's entry");
        assert_matches!(published, crate::InstallOutcome::Installed { .. });
        blocking.release();
    };
    blocking.block_next();
    let (merged, ()) = tokio::join!(family.main.merge_fork(&fork_id), replace);
    assert_eq!(
        merged
            .expect_err("the fork's session finds the claim")
            .code(),
        ErrorCode::WriterFenced
    );
    family
        .main
        .merge_fork(&fork_id)
        .await
        .expect("the merge sent again");
    assert_eq!(family.fresh_read(&family.main, "/b.txt").await, b"b");
    other.shutdown().await.expect("shutdown the other process");
}

/// Checks that a file's layout in `main` keeps each extent longer than every
/// extent after it across fork, append, and merge cycles, with every fold
/// writing objects. `main` folds a 4 KiB file, and in each cycle a new fork
/// appends 1 KiB, `main` merges it, appends 64 bytes, and folds. The merge
/// folds the fork, whose append started a chain of its own, and the fork's
/// fold, as that chain's creator, applies the doubling rule to the base
/// extents that take their whole objects, so the merge takes a layout that
/// the doubling rule already shaped.
#[tokio::test]
async fn fork_append_merge_cycles_keep_mains_layout_doubling() {
    let family = family_folding_to_objects().await;
    let main = &family.main;
    let mut expected = vec![b'a'; 4096];
    main.put_file("/log", &expected).await.expect("the file");
    let fold_main = || main.fold_wal();
    fold_main().await.expect("fold main");
    let doubling = |lengths: &[u64]| {
        lengths
            .iter()
            .enumerate()
            .all(|(index, length)| *length > lengths[index + 1..].iter().sum::<u64>())
    };
    for cycle in 1..=32 {
        let fork_id = namespace_id(&format!("cycle-{cycle}"));
        family
            .runtime
            .fork_namespace(main.id(), &fork_id)
            .await
            .expect("fork");
        let fork = family
            .runtime
            .open_namespace(&fork_id)
            .await
            .expect("open fork");
        fork.append_file("/log", &[b'f'; 1024])
            .await
            .expect("append in the fork");
        main.merge_fork(&fork_id).await.expect("merge");
        let (_, merged) = family.layout(main, "/log").await;
        let lengths: Vec<_> = merged.extents.iter().map(|extent| extent.length).collect();
        assert!(doubling(&lengths), "cycle {cycle}: {lengths:?}");
        main.append_file("/log", &[b'm'; 64])
            .await
            .expect("append in main");
        fold_main().await.expect("fold main");
        expected.extend([b'f'; 1024]);
        expected.extend([b'm'; 64]);
        let (_, folded) = family.layout(main, "/log").await;
        let lengths: Vec<_> = folded.extents.iter().map(|extent| extent.length).collect();
        assert!(doubling(&lengths), "cycle {cycle}: {lengths:?}");
    }
    assert_eq!(family.fresh_read(main, "/log").await, expected);
}

/// Checks that `main`'s folds keep a file within the extent cap across the
/// fork, append, and merge cycles of
/// [`fork_append_merge_cycles_keep_mains_layout_doubling`], at
/// the default inline threshold. Each of `main`'s folds sees only its
/// 64-byte append, which fits in an inline extent, so the fold would keep the
/// layout's extents as they are. Once those extents reach the cap, the fold
/// writes an object instead, whose write combines them.
#[tokio::test]
async fn fork_append_merge_cycles_keep_mains_layout_within_the_extent_cap_at_the_default_threshold()
{
    let family = family().await;
    let main = &family.main;
    let mut expected = vec![b'a'; 4096];
    main.put_file("/log", &expected).await.expect("the file");
    main.fold_wal().await.expect("fold main");
    let mut most_extents = 0;
    for cycle in 1..=48 {
        let fork_id = namespace_id(&format!("cycle-{cycle}"));
        family
            .runtime
            .fork_namespace(main.id(), &fork_id)
            .await
            .expect("fork");
        let fork = family
            .runtime
            .open_namespace(&fork_id)
            .await
            .expect("open fork");
        fork.append_file("/log", &[b'f'; 1024])
            .await
            .expect("append in the fork");
        main.merge_fork(&fork_id).await.expect("merge");
        main.append_file("/log", &[b'm'; 64])
            .await
            .expect("append in main");
        main.fold_wal().await.expect("fold main");
        expected.extend([b'f'; 1024]);
        expected.extend([b'm'; 64]);
        let (_, folded) = family.layout(main, "/log").await;
        // The extent cap is 32.
        assert!(
            folded.extents.len() <= 32,
            "cycle {cycle}: {} extents",
            folded.extents.len()
        );
        most_extents = most_extents.max(folded.extents.len());
    }
    assert!(
        most_extents > 16,
        "the cycles reach the cap: {most_extents}"
    );
    assert_eq!(family.fresh_read(main, "/log").await, expected);
}

/// The families of the rows that a merge's plan keeps for the writer.
const KEPT_FAMILIES: [MetadataRowFamily; 5] = [
    MetadataRowFamily::Inodes,
    MetadataRowFamily::DirentryBindings,
    MetadataRowFamily::DirentryBindingsByChild,
    MetadataRowFamily::Tombstones,
    MetadataRowFamily::FileRevisions,
];

/// Returns a family on a runtime with no block cache, over a store that
/// records its segment reads, whose fork creates `/b.txt`, replaces
/// `/a.txt`, deletes `/d/x.txt`, and moves `/d/y.txt` to `/y.txt`, with
/// `main`'s rows folded into its manifest's segments. Before the fork,
/// `main` deletes `/d` and restores it, so each path through `/d` has a
/// tombstone row to read, and the fork deletes the `/y.txt` of `main` before
/// the move takes its name, so the move's name has a binding to read.
async fn rows_family() -> (Family, Arc<RecordingStore<LocalFsStore>>) {
    let directory = tempfile::tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let store: crate::SharedObjectStore = recording.clone();
    let runtime = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(writer_id("merge-writer"))
        .metadata_cache(crate::MetadataCache::builder().max_segment_bytes(0).build())
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor());
    let main_id = namespace_id("main");
    runtime.create_namespace(&main_id).await.expect("main");
    let main = runtime.open_namespace(&main_id).await.expect("open main");
    for path in ["/a.txt", "/d/x.txt", "/d/y.txt", "/y.txt"] {
        main.put_file(path, b"a").await.expect("seed");
    }
    let directory_id = main.stat("/d").await.expect("stat /d").inode_id;
    let deleted = main
        .delete_path_with_options(
            "/d",
            &DeleteOptions {
                behavior: DeleteDirectoryBehavior::Recursive,
                ..DeleteOptions::default()
            },
        )
        .await
        .expect("delete /d");
    main.restore_deleted(directory_id, deleted.committed_seq)
        .await
        .expect("restore /d");
    let fork_id = namespace_id("main-fork");
    runtime
        .fork_namespace(&main_id, &fork_id)
        .await
        .expect("fork");
    let fork = runtime.open_namespace(&fork_id).await.expect("open fork");
    fork.put_file("/b.txt", b"b").await.expect("create");
    fork.put_file_with_options(
        "/a.txt",
        b"replaced",
        &crate::PutFileOptions {
            behavior: loonfs_types::DestinationBehavior::Replace,
            ..crate::PutFileOptions::default()
        },
    )
    .await
    .expect("replace");
    fork.delete_path("/d/x.txt").await.expect("delete");
    fork.delete_path("/y.txt").await.expect("free the name");
    fork.move_path("/d/y.txt", "/y.txt").await.expect("move");
    main.fold_wal().await.expect("fold main");
    let family = Family {
        _directory: directory,
        store,
        runtime,
        main,
        fork,
    };
    (family, recording)
}

/// Runs `merge`, and returns the number of segment GETs of each kept
/// family of `main`'s current manifest that it sent, then checks that
/// [`rows_family`]'s merge changed `main`.
async fn kept_family_reads<T>(
    family: &Family,
    recording: &RecordingStore<LocalFsStore>,
    merge: impl std::future::Future<Output = Result<T>>,
) -> std::collections::BTreeMap<MetadataRowFamily, usize> {
    let families: std::collections::HashMap<String, MetadataRowFamily> =
        loonfs_core::test_support::namespace_store(recording, family.main.id())
            .load_current_manifest()
            .await
            .expect("manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .filter(|segment| KEPT_FAMILIES.contains(&segment.family))
            .map(|segment| {
                (
                    loonfs_objectstore::keys::metadata_segment_object_key(segment),
                    segment.family,
                )
            })
            .collect();
    recording.reset();
    merge.await.expect("merge");
    let mut reads = std::collections::BTreeMap::new();
    for key in recording.take_get_keys() {
        if let Some(family) = families.get(&key) {
            *reads.entry(*family).or_insert(0) += 1;
        }
    }
    assert_eq!(
        family.main.read_file("/a.txt").await.expect("read").bytes,
        b"replaced"
    );
    assert!(family.main.read_file("/y.txt").await.is_ok());
    let deleted = family
        .main
        .read_file("/d/x.txt")
        .await
        .expect_err("deleted");
    assert_eq!(deleted.code(), ErrorCode::PathNotFound);
    reads
}

/// Checks that the runtime's writer plans a merge from the rows that the
/// merge's plan kept. The runtime has no block cache, and `main`'s rows are
/// in its manifest's segments, so the writer would read each row that the
/// rows don't answer from the store. The merge creates, replaces, deletes,
/// and moves files, and its publication sends no segment read of the inode,
/// both binding, the tombstone, or the revision family.
#[tokio::test]
async fn the_writer_plans_a_merge_from_the_rows_that_its_plan_kept() {
    let (family, recording) = rows_family().await;
    let planned = family.plan(&family.request("merge")).await;
    assert!(planned.candidate.loaded_rows().bytes() > 0);
    let reads = kept_family_reads(
        &family,
        &recording,
        family
            .main
            .submit_merge(planned.candidate, &planned.reservation),
    )
    .await;
    assert!(reads.is_empty(), "{reads:?}");
}

/// Checks that a merge candidate committed through `commit_candidate`,
/// which takes a fresh reservation that doesn't cover the candidate's rows,
/// commits without them: the writer reads each kept family from the
/// segments, and the merge changes `main` as it does with its rows.
#[tokio::test]
async fn a_merge_candidate_committed_through_commit_candidate_has_no_rows() {
    let (family, recording) = rows_family().await;
    let planned = family.plan(&family.request("merge")).await;
    assert!(planned.candidate.loaded_rows().bytes() > 0);
    drop(planned.reservation);
    let reads = kept_family_reads(
        &family,
        &recording,
        family.main.commit_candidate(planned.candidate),
    )
    .await;
    assert!(
        KEPT_FAMILIES.iter().all(|kept| reads.contains_key(kept)),
        "{reads:?}"
    );
}
