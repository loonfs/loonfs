//! Merge planning: the fork's net change over a range, its classification
//! against the merged-into namespace's head under the conflict rule, and the
//! commit that applies it in the order that its changes need.

use crate::common::{
    content_objects, default_writer, namespace_engine, namespace_fixture, put_inline, read_context,
    resolve_path, submit_commit,
};
use loonfs_core::publish::{
    CommitCandidate, CommitIntent, FilesystemOperation, NamespaceCommitEngine,
};
use loonfs_core::test_support::{
    administrator_of, namespace_store_with_segment_cache, NamespaceFixture, WriterAt,
};
use loonfs_core::{
    CoreError, MergeAllowance, MergeBound, MergePlan, MergeRequest, MergeReservation, MergeRoute,
    NamespaceWriterEngine, RuntimeReadContext,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{attribute_key, attribute_text, namespace_id};
use loonfs_test_support::stores::RecordingStore;
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::options::StatOptions;
use loonfs_types::{
    AbsolutePath, AccessGrants, AccessRight, AccessRights, Commit, CommitId, CommitSeq, ErrorCode,
    InodeId, Merge, MergeConflictKind, NamespaceId, NextMergeRange, NextMergeRangeOutcome,
    PathEntry, PrincipalId, RetentionTarget, RevisionNo, Subject,
};
use std::assert_matches;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tempfile::TempDir;

/// A namespace and a fork of it, over one local store.
struct Family {
    _directory: TempDir,
    store: LocalFsStore,
    main: NamespaceId,
    fork: NamespaceId,
    writer: WriterAt,
    /// The subject that writes and merges act as, or `None` for the service
    /// context.
    subject: Option<Subject>,
    /// The merge allowance that merges are planned against, which admits
    /// any merge unless a test lowers it.
    allowance: MergeAllowance,
}

impl Family {
    fn empty(subject: Option<Subject>) -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        Self {
            store: LocalFsStore::new(directory.path()).expect("store"),
            _directory: directory,
            main: namespace_id("main"),
            fork: namespace_id("main-fork"),
            writer: default_writer(),
            subject,
            allowance: MergeAllowance::unshared(std::num::NonZeroUsize::MAX, 3),
        }
    }

    /// Creates `main` with `/docs/a.txt`, `/docs/b.txt`, `/old/x.txt`, and
    /// `/p/q/f.txt`, each holding its own path, and forks it.
    async fn new() -> Self {
        let family = Self::empty(None);
        family.main().create().await.expect("create main");
        for path in ["/docs/a.txt", "/docs/b.txt", "/old/x.txt", "/p/q/f.txt"] {
            family
                .main()
                .write_file_bytes(path, path.as_bytes(), None)
                .await
                .expect("seed");
        }
        family.fork_main().await;
        family
    }

    /// Creates `main` with a root access row and the directory `/docs`, and
    /// forks it.
    /// `prn_root` administers the root, `prn_team` can read, write, create,
    /// and remove there, and writes and merges act as `prn_root`.
    async fn acl() -> Self {
        let family = Self::empty(Some(subject(&["prn_root"])));
        family.main().create().await.expect("create main");
        family
            .main()
            .set_root_access(grants(&[
                ("prn_root", &[AccessRight::Admin]),
                (
                    "prn_team",
                    &[
                        AccessRight::Read,
                        AccessRight::Write,
                        AccessRight::Create,
                        AccessRight::Remove,
                    ],
                ),
            ]))
            .await
            .expect("set the root access row");
        family
            .commit(&family.main, create_directory("/docs"))
            .await
            .expect("seed");
        family.fork_main().await;
        family
    }

    async fn fork_main(&self) {
        let engine = namespace_engine(&self.store, &self.main, &self.writer);
        engine
            .fork_namespace(
                &loonfs_core::test_support::administrator(&engine),
                namespace_fixture(&self.store, &self.main, &self.writer)
                    .fork_head(
                        engine
                            .find_fork_target(&self.fork)
                            .await
                            .expect("find the fork target"),
                    )
                    .await
                    .expect("snapshot the head"),
                &loonfs_test_support::test_actor(),
            )
            .await
            .expect("fork main");
    }

    fn main(&self) -> NamespaceFixture<&LocalFsStore> {
        NamespaceFixture::new(&self.store, &self.main, &self.writer)
    }

    fn fork(&self) -> NamespaceFixture<&LocalFsStore> {
        NamespaceFixture::new(&self.store, &self.fork, &self.writer)
    }

    /// Commits `operations` in `namespace_id` as the family's subject.
    async fn commit_all(
        &self,
        namespace_id: &NamespaceId,
        operations: Vec<FilesystemOperation>,
    ) -> Result<Commit, CoreError> {
        let intent = CommitIntent {
            commit_id: CommitId::generate(),
            actor_id: loonfs_test_support::test_actor(),
            subject: self.subject.clone(),
            message: None,
            operations,
            preconditions: Vec::new(),
        };
        submit_commit(&self.store, namespace_id, intent, &self.writer).await
    }

    async fn commit(
        &self,
        namespace_id: &NamespaceId,
        operation: FilesystemOperation,
    ) -> Result<Commit, CoreError> {
        self.commit_all(namespace_id, vec![operation]).await
    }

    fn request(&self, commit_id: &str, through_seq: Option<CommitSeq>) -> MergeRequest {
        MergeRequest {
            source_namespace_id: self.fork.clone(),
            through_seq,
            after_seq: None,
            commit_id: CommitId::parse(commit_id).expect("commit id"),
            actor_id: loonfs_test_support::test_actor(),
            message: None,
        }
    }

    /// Merges the fork into `main` through `through_seq` under `commit_id`.
    async fn merge(
        &self,
        commit_id: &str,
        through_seq: Option<CommitSeq>,
    ) -> Result<Commit, CoreError> {
        self.merge_as(&self.request(commit_id, through_seq), self.subject.as_ref())
            .await
    }

    /// Merges as the runtime does, as `subject`, with the receipt lookup and
    /// the plan at one view of `main`, the plan from the fork's current
    /// manifest and WAL tail, and the commit.
    async fn merge_as(
        &self,
        request: &MergeRequest,
        subject: Option<&Subject>,
    ) -> Result<Commit, CoreError> {
        let main = self.engine(&self.main, subject);
        let fork = self.engine(&self.fork, subject);
        let main_context = read_context(&self.store, &self.main).await;
        if let Some(merged) = main
            .find_merge(&main_context, request, MergeRoute::Merge)
            .await?
        {
            return Ok(merged.into_commit());
        }
        let fork_context = self.fork().snapshot_read_context().await?;
        let candidate = main
            .plan_merge(
                &main_context,
                &fork,
                &fork_context,
                request,
                self.writer.now_ms,
                self.allowance.clone(),
            )
            .await?
            .into_candidate()?;
        self.main()
            .publish_candidates(vec![candidate])
            .await
            .pop()
            .expect("one result")
    }

    /// Plans a merge of the fork's commits into `main` through `through_seq`,
    /// as [`Self::merge_as`] does, without committing it.
    async fn plan(&self, through_seq: Option<CommitSeq>) -> Result<MergePlan, CoreError> {
        let fork = self.engine(&self.fork, self.subject.as_ref());
        self.engine(&self.main, self.subject.as_ref())
            .plan_merge(
                &read_context(&self.store, &self.main).await,
                &fork,
                &self.fork().snapshot_read_context().await?,
                &self.request("plan", through_seq),
                self.writer.now_ms,
                self.allowance.clone(),
            )
            .await
    }

    /// Returns where the fork's next merge into `main` starts.
    async fn next_range(&self) -> NextMergeRange {
        namespace_engine(&self.store, &self.main, &self.writer)
            .next_merge_range(
                &administrator_of(&self.store, &self.main),
                &read_context(&self.store, &self.main).await,
                &namespace_engine(&self.store, &self.fork, &self.writer),
                &administrator_of(&self.store, &self.fork),
                &read_context(&self.store, &self.fork).await,
            )
            .await
            .expect("the next range")
    }

    /// Returns an engine over `namespace_id` that acts as `subject`, with a
    /// block cache of its own, as a runtime's engines have. Without one, a
    /// view's 2 MiB block memo is its only cache, and a merge whose lookups
    /// cycle through more blocks than that fetches them again for every
    /// lookup.
    fn engine(
        &self,
        namespace_id: &NamespaceId,
        subject: Option<&Subject>,
    ) -> NamespaceWriterEngine<&LocalFsStore> {
        let engine = NamespaceWriterEngine::writer(
            namespace_store_with_segment_cache(&self.store, namespace_id),
            self.writer.writer_id.clone(),
        );
        match subject {
            Some(subject) => engine.with_subject(subject.clone()),
            None => engine,
        }
    }

    async fn entry(&self, namespace_id: &NamespaceId, path: &str) -> Option<PathEntry> {
        self.engine(namespace_id, self.subject.as_ref())
            .resolve_path(
                path,
                StatOptions::default(),
                &read_context(&self.store, namespace_id).await,
            )
            .await
            .ok()
    }

    async fn inode(&self, namespace_id: &NamespaceId, path: &str) -> InodeId {
        self.entry(namespace_id, path)
            .await
            .unwrap_or_else(|| panic!("{path} in {namespace_id}"))
            .inode_id
    }

    /// Returns the bytes of the file at `path` in `main`, or `None` when
    /// it has no entry there. Any other error fails the test.
    async fn main_bytes(&self, path: &str) -> Option<Vec<u8>> {
        match crate::common::read_file_bytes(&self.store, &self.main, path).await {
            Ok(file) => Some(file.bytes),
            Err(CoreError::PathNotFound(_)) => None,
            Err(error) => panic!("read {path} in main: {error:?}"),
        }
    }

    async fn set_attribute(
        &self,
        fixture: NamespaceFixture<&LocalFsStore>,
        path: &str,
        value: &str,
    ) {
        fixture
            .submit_operation(CommitId::generate(), set_attribute(path, value), Vec::new())
            .await
            .expect("set an attribute");
    }

    /// Advances `namespace_id`'s retention floor to its folded head, and
    /// returns the floor.
    async fn advance_floor(&self, namespace_id: &NamespaceId) -> CommitSeq {
        let fixture = namespace_fixture(&self.store, namespace_id, &self.writer);
        fixture.folded_manifest().await.expect("fold");
        fixture
            .advance_retention_floor(RetentionTarget::Head {})
            .await
            .expect("advance the floor")
            .retention_floor_seq
    }
}

fn subject(principals: &[&str]) -> Subject {
    Subject {
        principals: loonfs_types::PrincipalSet::new(
            principals
                .iter()
                .map(|id| PrincipalId::parse(id).expect("principal id"))
                .collect(),
        )
        .expect("principals"),
    }
}

fn grants(entries: &[(&str, &[AccessRight])]) -> AccessGrants {
    AccessGrants::new(
        entries
            .iter()
            .map(|(id, rights)| {
                (
                    PrincipalId::parse(id).expect("principal"),
                    AccessRights::from_iter(rights.iter().copied()),
                )
            })
            .collect(),
    )
    .expect("grants")
}

fn create_directory(path: &str) -> FilesystemOperation {
    FilesystemOperation::CreateDirectory {
        path: AbsolutePath::parse(path).expect("path"),
        parents: true,
    }
}

fn set_attribute(path: &str, value: &str) -> FilesystemOperation {
    FilesystemOperation::UpdateAttributes {
        path: AbsolutePath::parse(path).expect("path"),
        set: [(attribute_key("stage"), attribute_text(value))].into(),
        remove: Vec::new(),
        expected_inode_id: None,
        expected_attributes_revision_no: None,
    }
}

fn update_access(path: &str, boundary: bool, grants: AccessGrants) -> FilesystemOperation {
    FilesystemOperation::UpdateAccess {
        path: AbsolutePath::parse(path).expect("path"),
        boundary,
        grants,
        expected_inode_id: None,
        expected_access_revision_no: None,
    }
}

/// Grants `prn_team` `history` on `path`, in addition to what it inherits.
fn grant_history(path: &str) -> FilesystemOperation {
    update_access(
        path,
        false,
        grants(&[("prn_team", &[AccessRight::History])]),
    )
}

fn content(entry: &PathEntry) -> Option<&loonfs_types::ContentRef> {
    match &entry.kind {
        loonfs_types::PathEntryKind::File { content_ref, .. } => content_ref.as_ref(),
        _ => None,
    }
}

/// Plans a merge of `family`'s fork from a live read of the fork, after a
/// commit in the fork's tail, and after a fold of that tail when `folded`.
async fn plan_from_a_live_read(folded: bool) {
    let family = Family::new().await;
    family
        .fork()
        .write_file_bytes("/c.txt", b"c", None)
        .await
        .expect("a commit in the fork's tail");
    let fork = namespace_engine(&family.store, &family.fork, &family.writer);
    if folded {
        fork.fold_in_new_session().await.expect("fold the fork");
    }
    let _ = namespace_engine(&family.store, &family.main, &family.writer)
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &fork,
            &read_context(&family.store, &family.fork).await,
            &family.request("live", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await;
}

/// Checks that a plan from a read of the fork's current manifest and WAL
/// tail panics, because the read would give the merge layouts that no
/// snapshot roots for pool collection.
#[tokio::test]
#[should_panic(expected = "a merge should read its fork through a snapshot")]
async fn a_plan_from_a_read_of_the_forks_tail_panics() {
    plan_from_a_live_read(false).await;
}

/// Checks that a plan from a read of the fork's folded current manifest,
/// not through a snapshot, panics as well.
#[tokio::test]
#[should_panic(expected = "a merge should read its fork through a snapshot")]
async fn a_plan_from_a_read_of_the_forks_current_manifest_panics() {
    plan_from_a_live_read(true).await;
}

/// Checks that a merge applies the fork's creates, an edit, a move, and a
/// directory delete as one commit with the merge record, that the inodes it
/// creates keep their IDs in the fork, and that a directory the fork
/// created is created before the file in it.
#[tokio::test]
async fn a_merge_applies_the_forks_net_change_as_one_commit() {
    let family = Family::new().await;
    family
        .fork()
        .write_file_bytes("/new/deep/c.txt", b"c", None)
        .await
        .expect("create");
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"edited", None)
        .await
        .expect("edit");
    family
        .fork()
        .move_path("/docs/b.txt", "/new/b.txt", None)
        .await
        .expect("move");
    family
        .fork()
        .delete_path("/old", None)
        .await
        .expect("delete");

    let commit = family.merge("merge-1", None).await.expect("merge");
    let merge = commit.merge.expect("the commit is a merge");
    assert_eq!(merge.source_namespace_id, family.fork);
    for path in ["/new", "/new/deep", "/new/deep/c.txt"] {
        assert_eq!(
            family.inode(&family.main, path).await,
            family.inode(&family.fork, path).await,
            "{path} keeps its ID"
        );
    }
    let edited = family
        .entry(&family.main, "/docs/a.txt")
        .await
        .expect("a.txt");
    let source = family
        .entry(&family.fork, "/docs/a.txt")
        .await
        .expect("a.txt");
    assert_eq!(content(&edited), content(&source));
    assert!(family.entry(&family.main, "/docs/b.txt").await.is_none());
    assert!(family.entry(&family.main, "/new/b.txt").await.is_some());
    assert!(family.entry(&family.main, "/old").await.is_none());
    assert!(family.entry(&family.main, "/old/x.txt").await.is_none());

    let repeat = family.merge("merge-1", None).await.expect("a retry");
    assert_eq!(
        repeat.committed_seq, commit.committed_seq,
        "a retry returns the merge"
    );
}

/// One case of the conflict rule: a change in `main` after the fork point,
/// the fork's change to the same inode, and the conflict that the merge
/// reports.
struct Case {
    name: &'static str,
    kind: MergeConflictKind,
    /// The inode's path in `main` at the fork point, or in the fork for an
    /// inode that the fork created.
    path: &'static str,
    /// The path of the conflict's base, which an inode that the fork
    /// created doesn't have.
    base: Option<&'static str>,
}

/// Checks each check of the conflict rule. The merge is refused with
/// `merge_conflict`, the details count the conflicting inodes and report
/// the first, with main's version at the fork point as the base, and
/// nothing is committed.
#[tokio::test]
async fn each_check_of_the_conflict_rule_refuses_the_merge() {
    let case = |name, kind, path, base| Case {
        name,
        kind,
        path,
        base,
    };
    let cases = [
        case(
            "content",
            MergeConflictKind::Content,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case(
            "binding",
            MergeConflictKind::Binding,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case(
            "attributes",
            MergeConflictKind::Attributes,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case(
            "visibility",
            MergeConflictKind::Visibility,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case(
            "visibility of a create's parent",
            MergeConflictKind::Visibility,
            "/docs/new.txt",
            None,
        ),
        case(
            "visibility of a move's parent",
            MergeConflictKind::Visibility,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case("name", MergeConflictKind::Name, "/docs/n.txt", None),
        case(
            "name of a move",
            MergeConflictKind::Name,
            "/docs/a.txt",
            Some("/docs/a.txt"),
        ),
        case("subtree", MergeConflictKind::Subtree, "/old", Some("/old")),
        case(
            "subtree of a move",
            MergeConflictKind::Subtree,
            "/old",
            Some("/old"),
        ),
    ];
    for case in cases {
        let family = Family::new().await;
        let main = family.main();
        let fork = family.fork();
        let existing = family.entry(&family.main, case.path).await;
        match case.name {
            "content" => {
                main.write_file_bytes(case.path, b"target", None)
                    .await
                    .expect("main");
                fork.write_file_bytes(case.path, b"source", None)
                    .await
                    .expect("fork");
            }
            "binding" => {
                main.move_path(case.path, "/docs/target.txt", None)
                    .await
                    .expect("main");
                fork.move_path(case.path, "/docs/source.txt", None)
                    .await
                    .expect("fork");
            }
            "attributes" => {
                family.set_attribute(main, case.path, "target").await;
                family.set_attribute(fork, case.path, "source").await;
            }
            "visibility" => {
                main.delete_path(case.path, None).await.expect("main");
                fork.write_file_bytes(case.path, b"source", None)
                    .await
                    .expect("fork");
            }
            "visibility of a create's parent" => {
                main.delete_path("/docs", None).await.expect("main");
                fork.write_file_bytes(case.path, b"source", None)
                    .await
                    .expect("fork");
            }
            "visibility of a move's parent" => {
                main.delete_path("/old", None).await.expect("main");
                fork.move_path(case.path, "/old/a.txt", None)
                    .await
                    .expect("fork");
            }
            "name" => {
                main.write_file_bytes(case.path, b"target", None)
                    .await
                    .expect("main");
                fork.write_file_bytes(case.path, b"source", None)
                    .await
                    .expect("fork");
            }
            "name of a move" => {
                main.write_file_bytes("/docs/n.txt", b"target", None)
                    .await
                    .expect("main");
                fork.move_path(case.path, "/docs/n.txt", None)
                    .await
                    .expect("fork");
            }
            "subtree" => {
                main.write_file_bytes("/old/y.txt", b"target", None)
                    .await
                    .expect("main");
                fork.delete_path(case.path, None).await.expect("fork");
            }
            "subtree of a move" => {
                main.write_file_bytes("/old/y.txt", b"target", None)
                    .await
                    .expect("main");
                fork.move_path(case.path, "/older", None)
                    .await
                    .expect("fork");
            }
            other => panic!("no setup for {other}"),
        }
        let head = resolve_path(&family.store, &family.main, "/")
            .await
            .expect("root")
            .head_seq;
        let error = family.merge("conflict", None).await.expect_err(case.name);
        assert_eq!(error.code(), ErrorCode::MergeConflict, "{}", case.name);
        let details = error.details().expect("details");
        assert_eq!(details.conflict_count, Some(1), "{}", case.name);
        let conflict = details.conflict.expect("the first conflict");
        assert_eq!(conflict.kind(), case.kind, "{}", case.name);
        let inode_id = match existing {
            Some(entry) => entry.inode_id,
            None => family.inode(&family.fork, case.path).await,
        };
        assert_eq!(conflict.inode_id(), inode_id, "{}", case.name);
        let base = conflict.base().map(|base| base.path.as_str());
        assert_eq!(base, case.base, "{}", case.name);
        assert_eq!(
            resolve_path(&family.store, &family.main, "/")
                .await
                .expect("root")
                .head_seq,
            head,
            "{} commits nothing",
            case.name
        );
    }
}

/// Checks that an inode that takes a name conflicts too when the change of
/// the inode that has the name conflicts. The fork replaces `a.txt` with a
/// new file, and `main` edited `a.txt` after the fork point, so the old
/// file's delete conflicts and the new file can't take its name.
#[tokio::test]
async fn a_create_that_needs_a_conflicting_inodes_name_conflicts_too() {
    let family = Family::new().await;
    let old = family.inode(&family.main, "/docs/a.txt").await;
    family
        .main()
        .write_file_bytes("/docs/a.txt", b"target", None)
        .await
        .expect("main");
    let fork = family.fork();
    fork.delete_path("/docs/a.txt", None).await.expect("delete");
    fork.write_file_bytes("/docs/a.txt", b"new", None)
        .await
        .expect("create");

    let error = family.merge("replace", None).await.expect_err("conflict");
    let details = error.details().expect("details");
    assert_eq!(details.conflict_count, Some(2));
    let conflict = details.conflict.expect("the first conflict");
    assert_eq!(conflict.inode_id(), old);
    assert_eq!(conflict.kind(), MergeConflictKind::Content);
}

/// Checks that a merge refused with `merge_conflict` writes no content
/// object, even for a file that doesn't conflict and whose bytes are
/// pieces in the fork's WAL tail.
#[tokio::test]
async fn a_merge_refused_for_a_conflict_writes_no_content() {
    let family = Family::new().await;
    family
        .main()
        .write_file_bytes("/docs/a.txt", b"target", None)
        .await
        .expect("main");
    // The fork's edit of a.txt conflicts, and its edit of b.txt doesn't.
    for path in ["/docs/a.txt", "/docs/b.txt"] {
        put_inline(&family.store, &family.fork, path, b"source", &family.writer).await;
    }
    let before = content_objects(&family.store).await;

    let error = family.merge("conflict", None).await.expect_err("conflict");
    assert_eq!(error.code(), ErrorCode::MergeConflict);
    assert_eq!(content_objects(&family.store).await, before);
}

/// Undoes the fork's deletion of `inode_id`, whose commit was `deleted`, so
/// the inode comes back where it was.
async fn restore_deleted_in_the_fork(family: &Family, inode_id: InodeId, deleted: &Commit) {
    family
        .fork()
        .submit_operation(
            CommitId::generate(),
            restore_deleted(inode_id, deleted),
            Vec::new(),
        )
        .await
        .expect("restore in the fork");
}

/// Builds the restore of `inode_id` from its deletion in `deleted`, to the
/// place where it was.
fn restore_deleted(inode_id: InodeId, deleted: &Commit) -> FilesystemOperation {
    FilesystemOperation::RestoreDeleted {
        inode_id,
        deletion_seq: deleted.committed_seq,
        destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
    }
}

/// Checks that a deletion that an earlier merge of the fork made, and that
/// the fork then undid, merges as a restore. The fork deletes `a.txt`, the
/// merge deletes it in `main`, the fork restores it, and the next merge
/// restores it in `main` under the same inode ID.
#[tokio::test]
async fn a_file_that_the_fork_restored_after_a_merge_merges() {
    let family = Family::new().await;
    let inode_id = family.inode(&family.main, "/docs/a.txt").await;
    let deleted = family
        .fork()
        .delete_path("/docs/a.txt", None)
        .await
        .expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    assert!(family.entry(&family.main, "/docs/a.txt").await.is_none());
    restore_deleted_in_the_fork(&family, inode_id, &deleted).await;

    family
        .merge("restore_deleted", None)
        .await
        .expect("merge the restore");
    assert_eq!(family.inode(&family.main, "/docs/a.txt").await, inode_id);
    assert_eq!(
        family.main_bytes("/docs/a.txt").await.as_deref(),
        Some(&b"/docs/a.txt"[..])
    );
}

/// Checks the restore of a directory. The items below it come back with it,
/// with no change of their own.
#[tokio::test]
async fn a_directory_that_the_fork_restored_after_a_merge_merges() {
    let family = Family::new().await;
    let inode_id = family.inode(&family.main, "/old").await;
    let deleted = family
        .fork()
        .delete_path("/old", None)
        .await
        .expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    restore_deleted_in_the_fork(&family, inode_id, &deleted).await;

    family
        .merge("restore_deleted", None)
        .await
        .expect("merge the restore");
    assert_eq!(
        family.main_bytes("/old/x.txt").await.as_deref(),
        Some(&b"/old/x.txt"[..])
    );
}

/// Commits, in the fork, the restore of `directory` from its deletion in
/// `deleted`, then `operations`, then new content `bytes` at `path`, in one
/// commit.
async fn restore_and_write_in_the_fork(
    family: &Family,
    (directory, deleted): (InodeId, &Commit),
    operations: Vec<FilesystemOperation>,
    (path, bytes): (&str, &[u8]),
) {
    let store = loonfs_core::test_support::namespace_store(&family.store, &family.fork);
    let stored = store
        .store_bytes_as_content(bytes)
        .await
        .expect("stage the content");
    let content_ref = stored.content_ref().clone();
    let live_context = store.load_manifest_context().await.expect("read context");
    let prepared = loonfs_core::content::prepare_stored_content(&live_context, stored);
    let write = FilesystemOperation::PutFile {
        path: AbsolutePath::parse(path).expect("path"),
        content: loonfs_types::FileContent::Ref(content_ref),
        behavior: loonfs_types::DestinationBehavior::Replace,
        expected_inode_id: None,
        expected_revision_no: None,
    };
    let intent = CommitIntent {
        commit_id: CommitId::generate(),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        operations: std::iter::once(restore_deleted(directory, deleted))
            .chain(operations)
            .chain([write])
            .collect(),
        preconditions: Vec::new(),
    };
    family
        .fork()
        .publish_candidates(vec![loonfs_core::publish::CommitCandidate::prepared(
            intent,
            vec![prepared],
        )])
        .await
        .pop()
        .expect("one result")
        .expect("restore and write in the fork");
}

/// Checks that the fork's change to a file below a directory that it
/// restored merges with the restore. The fork deletes `/docs`, the merge
/// deletes it in `main`, and the fork restores `/docs` and writes
/// `/docs/a.txt` in one commit. The next merge restores `/docs` in `main`
/// with the new content, and the file keeps its inode ID.
#[tokio::test]
async fn a_change_below_a_directory_that_the_fork_restored_merges_with_the_restore() {
    let family = Family::new().await;
    let directory = family.inode(&family.main, "/docs").await;
    let file = family.inode(&family.main, "/docs/a.txt").await;
    let deleted = family
        .fork()
        .delete_path("/docs", None)
        .await
        .expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    restore_and_write_in_the_fork(
        &family,
        (directory, &deleted),
        Vec::new(),
        ("/docs/a.txt", b"source"),
    )
    .await;

    family
        .merge("restore_and_write", None)
        .await
        .expect("merge the restore and the write");
    assert_eq!(
        family.main_bytes("/docs/a.txt").await.as_deref(),
        Some(&b"source"[..])
    );
    assert_eq!(family.inode(&family.main, "/docs/a.txt").await, file);
}

/// Checks that a change two levels below a restored directory merges, past
/// the directory between them, which has no change of its own.
#[tokio::test]
async fn a_change_two_levels_below_a_restored_directory_merges() {
    let family = Family::new().await;
    let directory = family.inode(&family.main, "/p").await;
    let deleted = family.fork().delete_path("/p", None).await.expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    restore_deleted_in_the_fork(&family, directory, &deleted).await;
    family
        .fork()
        .write_file_bytes("/p/q/f.txt", b"source", None)
        .await
        .expect("write below the restored directory");

    family
        .merge("restore_and_write", None)
        .await
        .expect("merge the restore and the write");
    assert_eq!(
        family.main_bytes("/p/q/f.txt").await.as_deref(),
        Some(&b"source"[..])
    );
}

/// Checks that a change below a directory that `main` deleted itself still
/// conflicts, because the merge can't undo a deletion that isn't the fork's
/// own.
#[tokio::test]
async fn a_change_below_a_directory_that_main_deleted_conflicts() {
    let family = Family::new().await;
    let file = family.inode(&family.main, "/docs/a.txt").await;
    family
        .main()
        .delete_path("/docs", None)
        .await
        .expect("main");
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"source", None)
        .await
        .expect("fork");

    let error = family.merge("foreign", None).await.expect_err("conflict");
    let conflict = error
        .details()
        .and_then(|details| details.conflict)
        .expect("the first conflict");
    assert_eq!(
        (conflict.kind(), conflict.inode_id()),
        (MergeConflictKind::Visibility, file)
    );
}

/// Checks that the fork's delete of a file below a directory that `main`
/// deleted has nothing to do. The deletion in `main` hides the file, and the
/// merge doesn't undo that deletion, so the file stays hidden there without
/// a delete of its own.
#[tokio::test]
async fn a_delete_below_a_directory_that_main_deleted_has_nothing_to_do() {
    let family = Family::new().await;
    family
        .main()
        .delete_path("/docs", None)
        .await
        .expect("main");
    family
        .fork()
        .delete_path("/docs/a.txt", None)
        .await
        .expect("fork");

    let commit = family.merge("both", None).await.expect("merge");
    assert!(commit.events.is_empty());
    assert!(family.entry(&family.main, "/docs").await.is_none());
}

/// Checks that the fork's change to a file below a directory that both
/// namespaces deleted has nothing to do. `main` writes `/docs/a.txt`, renames
/// it, and deletes `/docs`, and the fork writes `/docs/a.txt` and deletes
/// `/docs`. Both namespaces show nothing of the file at the end, so the merge
/// neither applies the fork's write nor deletes the file, and the file's
/// binding and revision rows in `main`, which are both foreign, don't
/// conflict, because no change replaces them.
#[tokio::test]
async fn a_change_below_a_directory_that_both_deleted_has_nothing_to_do() {
    let family = Family::new().await;
    family
        .main()
        .write_file_bytes("/docs/a.txt", b"target", None)
        .await
        .expect("write in main");
    family
        .main()
        .move_path("/docs/a.txt", "/docs/c.txt", None)
        .await
        .expect("rename in main");
    family
        .main()
        .delete_path("/docs", None)
        .await
        .expect("main");
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"source", None)
        .await
        .expect("write in the fork");
    family
        .fork()
        .delete_path("/docs", None)
        .await
        .expect("delete in the fork");

    let commit = family.merge("both", None).await.expect("merge");
    assert!(commit.events.is_empty());
    assert!(family.entry(&family.main, "/docs").await.is_none());
}

/// Deletes `/docs` in the fork, merges the delete, and returns the
/// directory's inode and the fork's commit of the delete.
async fn delete_docs_and_merge(family: &Family) -> (InodeId, Commit) {
    let directory = family.inode(&family.main, "/docs").await;
    let deleted = family
        .fork()
        .delete_path("/docs", None)
        .await
        .expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    (directory, deleted)
}

fn delete_path(path: &str) -> FilesystemOperation {
    FilesystemOperation::DeletePath {
        path: AbsolutePath::parse(path).expect("path"),
        behavior: loonfs_types::DeleteDirectoryBehavior::Recursive,
        expected_inode_id: None,
    }
}

/// Returns the kind of each of the commit's events, with its inode, in the
/// order of the commit's operations.
fn events(commit: &Commit) -> Vec<(&'static str, InodeId)> {
    commit
        .events
        .iter()
        .map(|event| {
            let inode_id = match event {
                loonfs_types::FilesystemEvent::FileCreated { inode_id, .. }
                | loonfs_types::FilesystemEvent::ContentChanged { inode_id, .. }
                | loonfs_types::FilesystemEvent::Moved { inode_id, .. }
                | loonfs_types::FilesystemEvent::Deleted { inode_id, .. }
                | loonfs_types::FilesystemEvent::Restored { inode_id, .. } => *inode_id,
                other => panic!("an event that these tests don't expect: {other:?}"),
            };
            (crate::common::event_kind(event), inode_id)
        })
        .collect()
}

/// Checks that the fork's delete of an item below a directory that it
/// restored merges. The fork deletes `/docs`, the merge deletes it in
/// `main`, and the fork then restores `/docs`, writes `/docs/a.txt`, and
/// deletes `/docs/b.txt` in one commit. The merge restores `/docs` before it
/// deletes `b.txt`, and `b.txt` stays deleted in `main`.
#[tokio::test]
async fn a_delete_below_a_directory_that_the_fork_restored_merges() {
    let family = Family::new().await;
    let a = family.inode(&family.main, "/docs/a.txt").await;
    let b = family.inode(&family.main, "/docs/b.txt").await;
    let (directory, deleted) = delete_docs_and_merge(&family).await;
    restore_and_write_in_the_fork(
        &family,
        (directory, &deleted),
        vec![delete_path("/docs/b.txt")],
        ("/docs/a.txt", b"source"),
    )
    .await;

    let commit = merges_to(
        &family,
        &[("/docs/a.txt", Some(b"source")), ("/docs/b.txt", None)],
    )
    .await;
    assert_eq!(
        events(&commit),
        [
            ("restored", directory),
            ("deleted", b),
            ("content_changed", a)
        ]
    );
}

/// Checks that the fork's create below a directory that its restored
/// directory contains merges. `main` has `/docs/sub/x.txt`. The fork deletes
/// `/docs`, the merge deletes it in `main`, and the fork then restores
/// `/docs` and creates `/docs/sub/new.txt`, whose parent only the restore
/// shows again.
#[tokio::test]
async fn a_create_below_a_directory_inside_a_restored_directory_merges() {
    let family = Family::new().await;
    family
        .fork()
        .write_file_bytes("/docs/sub/x.txt", b"x", None)
        .await
        .expect("create /docs/sub");
    family.merge("seed", None).await.expect("merge /docs/sub");
    let (directory, deleted) = delete_docs_and_merge(&family).await;
    restore_and_write_in_the_fork(
        &family,
        (directory, &deleted),
        Vec::new(),
        ("/docs/sub/new.txt", b"new"),
    )
    .await;

    let commit = merges_to(
        &family,
        &[
            ("/docs/sub/new.txt", Some(b"new")),
            ("/docs/sub/x.txt", Some(b"x")),
        ],
    )
    .await;
    let new = family.inode(&family.fork, "/docs/sub/new.txt").await;
    assert_eq!(
        events(&commit),
        [("restored", directory), ("file_created", new)]
    );
}

/// Checks that a name that an item below a restored directory has is taken
/// until the merge frees it. The fork deletes `/docs`, the merge deletes it
/// in `main`, and the fork then restores `/docs`, deletes `/docs/a.txt`, and
/// creates a new `/docs/a.txt` in one commit. The merge restores `/docs`,
/// deletes the old file, and then creates the new one.
#[tokio::test]
async fn a_name_below_a_restored_directory_is_free_after_its_delete() {
    let family = Family::new().await;
    let old = family.inode(&family.main, "/docs/a.txt").await;
    let (directory, deleted) = delete_docs_and_merge(&family).await;
    restore_and_write_in_the_fork(
        &family,
        (directory, &deleted),
        vec![delete_path("/docs/a.txt")],
        ("/docs/a.txt", b"new"),
    )
    .await;
    let new = family.inode(&family.fork, "/docs/a.txt").await;
    assert_ne!(new, old);

    let commit = merges_to(&family, &[("/docs/a.txt", Some(b"new"))]).await;
    assert_eq!(family.inode(&family.main, "/docs/a.txt").await, new);
    assert_eq!(
        events(&commit),
        [
            ("restored", directory),
            ("deleted", old),
            ("file_created", new)
        ]
    );
}

/// Checks that a move out of a restored directory merges after the restore.
/// The fork deletes `/docs`, the merge deletes it in `main`, and the fork
/// then restores `/docs` and moves `/docs/a.txt` to `/b.txt` in one commit.
#[tokio::test]
async fn a_move_out_of_a_restored_directory_merges_after_the_restore() {
    let family = Family::new().await;
    let file = family.inode(&family.main, "/docs/a.txt").await;
    let (directory, deleted) = delete_docs_and_merge(&family).await;
    family
        .commit_all(
            &family.fork,
            vec![
                restore_deleted(directory, &deleted),
                FilesystemOperation::MovePath {
                    source_path: AbsolutePath::parse("/docs/a.txt").expect("path"),
                    destination_path: AbsolutePath::parse("/b.txt").expect("path"),
                    precondition: loonfs_types::DestinationPrecondition::default(),
                },
            ],
        )
        .await
        .expect("restore and move in the fork");

    let commit = merges_to(
        &family,
        &[
            ("/b.txt", Some(b"/docs/a.txt")),
            ("/docs/a.txt", None),
            ("/docs/b.txt", Some(b"/docs/b.txt")),
        ],
    )
    .await;
    assert_eq!(events(&commit), [("restored", directory), ("moved", file)]);
}

/// Checks that a deletion that isn't the fork's own still conflicts. `main`
/// deleted `a.txt` after the fork point, and the fork changed the file.
#[tokio::test]
async fn a_deletion_that_isnt_the_forks_own_conflicts() {
    let family = Family::new().await;
    family
        .main()
        .delete_path("/docs/a.txt", None)
        .await
        .expect("main");
    family
        .set_attribute(family.fork(), "/docs/a.txt", "source")
        .await;

    let error = family.merge("foreign", None).await.expect_err("conflict");
    let conflict = error
        .details()
        .and_then(|details| details.conflict)
        .expect("the first conflict");
    assert_eq!(conflict.kind(), MergeConflictKind::Visibility);
}

/// Checks the `access` check of the conflict rule in a namespace with ACLs.
/// A directory whose access row `main` changed after the fork point, and
/// whose access row the fork changed too, conflicts.
#[tokio::test]
async fn a_changed_access_row_conflicts() {
    let family = Family::acl().await;
    family
        .commit(
            &family.main,
            update_access(
                "/docs",
                false,
                grants(&[("prn_team", &[AccessRight::Read])]),
            ),
        )
        .await
        .expect("main");
    family
        .commit(
            &family.fork,
            update_access(
                "/docs",
                false,
                grants(&[("prn_team", &[AccessRight::Write])]),
            ),
        )
        .await
        .expect("fork");

    let error = family.merge("access", None).await.expect_err("conflict");
    assert_eq!(error.code(), ErrorCode::MergeConflict);
    let conflict = error
        .details()
        .and_then(|details| details.conflict)
        .expect("the first conflict");
    assert_eq!(conflict.kind(), MergeConflictKind::Access);
    assert_eq!(
        conflict.inode_id(),
        family.inode(&family.main, "/docs").await
    );
}

/// Checks that the merge's subject has to be able to read each inode whose
/// change the merge applies in the fork. A subject that can write a
/// directory, but not read the directory, can't merge the fork's change to
/// the directory.
#[tokio::test]
async fn the_merges_subject_has_to_read_the_forks_change() {
    let family = Family::acl().await;
    family
        .commit_all(
            &family.fork,
            vec![
                create_directory("/docs/secret"),
                update_access(
                    "/docs/secret",
                    true,
                    grants(&[("prn_team", &[AccessRight::Write])]),
                ),
            ],
        )
        .await
        .expect("fork");

    let secret = family.inode(&family.fork, "/docs/secret").await;
    let error = family
        .merge_as(
            &family.request("unreadable", None),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("the subject can't read the change");
    assert_matches!(error, CoreError::Forbidden { inode_id } if inode_id == secret);
    family
        .merge("readable", None)
        .await
        .expect("an administrator can read it");
}

/// Records each size that a merge's reservation of the allowance grows to,
/// and admits every growth. Once the plan keeps rows, each report grows the
/// reservation to the merge's estimate and then to the estimate plus the
/// rows, so consecutive estimates are one or two growths apart.
#[derive(Default)]
struct RecordedReservation(std::sync::Mutex<Vec<usize>>);

impl MergeReservation for RecordedReservation {
    fn grow(&self, estimated_bytes: usize) -> bool {
        self.0.lock().expect("growths lock").push(estimated_bytes);
        true
    }
}

impl RecordedReservation {
    /// Returns an allowance that admits any merge and records its estimates
    /// in `self`, at `peak_per_planned_byte` times the planned bytes.
    fn allowance(self: &Arc<Self>, peak_per_planned_byte: usize) -> MergeAllowance {
        MergeAllowance {
            max_bytes: std::num::NonZeroUsize::MAX,
            peak_per_planned_byte,
            reservation: Arc::clone(self) as Arc<dyn MergeReservation>,
        }
    }

    /// Returns, in order, the increase of each growth over the two growths
    /// before it, so a step from one estimate to the next is among them.
    fn steps(&self) -> Vec<(usize, usize)> {
        let growths = self.0.lock().expect("growths lock").clone();
        (1..growths.len())
            .flat_map(|at| (at.saturating_sub(2)..at).map(move |from| (from, at)))
            .map(|(from, at)| (growths[from], growths[at].saturating_sub(growths[from])))
            .collect()
    }
}

/// The planned bytes of a layout of one extent (see `wal_size` in
/// loonfs-core, whose tests pin it).
const ONE_EXTENT_LAYOUT_BYTES: usize = 809;

/// A large multiple of the planned bytes, which makes a merge's estimate the
/// planned bytes' and not the planner's working memory.
const PEAK_PER_PLANNED_BYTE: usize = 1_000;

/// Checks that a merge whose plans pass the allowance only with their
/// layouts returns `merge_too_large` and not the error of a later inode,
/// which here is the `forbidden` of a directory that the subject can write
/// but not read. The merge counts the layouts that wait for a lookup before
/// it returns an inode's error, as the API's order of checks needs.
///
/// An administrator's plan of the same change, which nothing refuses,
/// records the estimate before the classification counts the 200 files'
/// layouts. That estimate includes the directory's operations, and the 200
/// layouts are larger, so an allowance of that estimate admits each plan
/// before the directory without its layout and refuses them with their
/// layouts.
#[tokio::test]
async fn a_merge_that_passes_the_allowance_with_its_layouts_is_too_large_before_a_later_error() {
    const FILES: usize = 200;
    let mut family = Family::acl().await;
    let paths: Vec<_> = (0..FILES)
        .map(|index| format!("/docs/f-{index:03}"))
        .collect();
    family
        .fork()
        .write_files_bytes(&paths, b"a file")
        .await
        .expect("files");
    family
        .commit_all(
            &family.fork,
            vec![
                create_directory("/docs/secret"),
                update_access(
                    "/docs/secret",
                    true,
                    grants(&[("prn_team", &[AccessRight::Write])]),
                ),
            ],
        )
        .await
        .expect("a directory that prn_team can't read");
    let recorded = Arc::new(RecordedReservation::default());
    family.allowance = recorded.allowance(PEAK_PER_PLANNED_BYTE);
    family.plan(None).await.expect("an administrator's plan");
    let layouts = PEAK_PER_PLANNED_BYTE * FILES * ONE_EXTENT_LAYOUT_BYTES;
    let (before_layouts, _) = recorded
        .steps()
        .into_iter()
        .find(|(_, step)| *step == layouts)
        .unwrap_or_else(|| panic!("no step adds the layouts: {:?}", recorded.steps()));

    family.allowance = MergeAllowance::unshared(
        std::num::NonZeroUsize::new(before_layouts).expect("nonzero"),
        PEAK_PER_PLANNED_BYTE,
    );
    let error = family
        .merge_as(
            &family.request("unreadable", None),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("too large");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::MergeAllowance,
            estimated_bytes,
            max_bytes,
            ..
        } if estimated_bytes > max_bytes && max_bytes == before_layouts
    );
}

/// Checks that the running size bound counts a full round of layouts while
/// the classification goes on. The fork creates 1,100 files, so the bound
/// counts the layouts of the first 1,024 together with the 1,024th file's
/// create, and the last 76 when the classification ends. A file create
/// without its layout plans 4,656 bytes (see `wal_size` in loonfs-core).
#[tokio::test]
async fn a_merge_counts_a_full_round_of_layouts_before_its_classification_ends() {
    const FILES: usize = 1_100;
    let mut family = Family::new().await;
    let paths: Vec<_> = (0..FILES).map(|index| format!("/f-{index:04}")).collect();
    family
        .fork()
        .write_files_bytes(&paths, b"a file")
        .await
        .expect("files");
    let recorded = Arc::new(RecordedReservation::default());
    family.allowance = recorded.allowance(PEAK_PER_PLANNED_BYTE);
    family.plan(None).await.expect("plan");
    let steps: Vec<_> = recorded.steps().into_iter().map(|(_, step)| step).collect();
    let round = PEAK_PER_PLANNED_BYTE * (4_656 + 1_024 * ONE_EXTENT_LAYOUT_BYTES);
    let rest = PEAK_PER_PLANNED_BYTE * (FILES - 1_024) * ONE_EXTENT_LAYOUT_BYTES;
    let round_at = steps.iter().position(|step| *step == round);
    let rest_at = steps.iter().position(|step| *step == rest);
    assert!(
        matches!((round_at, rest_at), (Some(round_at), Some(rest_at)) if round_at < rest_at),
        "{steps:?}"
    );
}

/// Checks that a merge through an earlier sequence of the fork checks the
/// subject's `read` at the fork's head, as a read of an earlier state does.
/// The fork sets an attribute on `/docs`, and a later commit of the fork
/// closes `/docs` to `prn_team`. A merge as `prn_team` through the commit
/// before the revocation gets the not-found error that a merge without the
/// right gets, and an administrator's merge through it commits.
#[tokio::test]
async fn a_merge_through_an_earlier_sequence_reads_the_subjects_rights_at_the_forks_head() {
    let family = Family::acl().await;
    let edited = family
        .commit(&family.fork, set_attribute("/docs", "source"))
        .await
        .expect("edit /docs in the fork");
    family
        .commit(
            &family.fork,
            update_access(
                "/docs",
                true,
                grants(&[("prn_other", &[AccessRight::Read])]),
            ),
        )
        .await
        .expect("close /docs in the fork");

    let error = family
        .merge_as(
            &family.request("revoked", Some(edited.committed_seq)),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("the subject can't read /docs at the fork's head");
    assert_eq!(error.code(), ErrorCode::InodeNotFound);
    family
        .merge("administrator", Some(edited.committed_seq))
        .await
        .expect("an administrator merges it");
}

/// Checks that a merge through an earlier sequence of the fork also needs
/// the subject's `read` at the end of the range. An earlier merge brings
/// `/docs/p`, where `prn_team` can write and create but not read, into
/// `main`. The fork then writes `/docs/p/a.txt` twice and grants `prn_team`
/// `read` and `history` on `/docs/p`, so only the check at the end of the
/// range can refuse the merge. A merge as `prn_team` through the first write
/// is refused: the subject couldn't read that revision when the fork wrote
/// it.
#[tokio::test]
async fn a_merge_through_an_earlier_sequence_needs_the_subjects_rights_at_the_end_too() {
    let family = Family::acl().await;
    let closed = family
        .commit_all(
            &family.fork,
            vec![
                create_directory("/docs/p"),
                update_access(
                    "/docs/p",
                    true,
                    grants(&[("prn_team", &[AccessRight::Write, AccessRight::Create])]),
                ),
            ],
        )
        .await
        .expect("create /docs/p in the fork");
    family
        .merge("directory", Some(closed.committed_seq))
        .await
        .expect("an administrator merges /docs/p");
    let private = family
        .fork()
        .write_file_bytes("/docs/p/a.txt", b"private", None)
        .await
        .expect("the first write");
    family
        .fork()
        .write_file_bytes("/docs/p/a.txt", b"public", None)
        .await
        .expect("the second write");
    family
        .commit(
            &family.fork,
            update_access(
                "/docs/p",
                true,
                grants(&[(
                    "prn_team",
                    &[
                        AccessRight::Read,
                        AccessRight::History,
                        AccessRight::Write,
                        AccessRight::Create,
                    ],
                )]),
            ),
        )
        .await
        .expect("grant read and history on /docs/p in the fork");

    let file = family.inode(&family.fork, "/docs/p/a.txt").await;
    let error = family
        .merge_as(
            &family.request("granted", Some(private.committed_seq)),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("the subject can't read the first write at the end of the range");
    assert_matches!(error, CoreError::Forbidden { inode_id } if inode_id == file);
    assert_eq!(family.main_bytes("/docs/p/a.txt").await, None);
}

/// Checks that a merge in pieces still applies a change that the fork
/// deleted or moved after the piece's end, while the subject can read the
/// file at both ends. The fork writes `/docs/sub/a.txt`, then deletes the
/// file, deletes its directory, or moves it within `/docs`, and `prn_team`
/// merges through the write. A deletion also grants `prn_team` `history` on
/// `/docs`, which the deleted file's revision needs at the fork's head. The
/// subject's rights at the fork's head come from the saved parent of the
/// deletion or from the file's new parent, so the merge commits and `main`
/// has the file.
#[tokio::test]
async fn a_merge_through_a_change_that_the_fork_later_deleted_or_moved_commits() {
    for (case, path) in [
        ("file", Some("/docs/sub/a.txt")),
        ("directory", Some("/docs/sub")),
        ("move", None),
    ] {
        let family = Family::acl().await;
        let written = family
            .fork()
            .write_file_bytes("/docs/sub/a.txt", b"a", None)
            .await
            .expect("write in the fork");
        match path {
            Some(path) => {
                family
                    .fork()
                    .delete_path(path, None)
                    .await
                    .expect("delete in the fork");
                family
                    .commit(&family.fork, grant_history("/docs"))
                    .await
                    .expect("grant history on /docs in the fork");
            }
            None => {
                family
                    .fork()
                    .move_path("/docs/sub/a.txt", "/docs/moved.txt", None)
                    .await
                    .expect("move in the fork");
            }
        }

        family
            .merge_as(
                &family.request("piece", Some(written.committed_seq)),
                Some(&subject(&["prn_team"])),
            )
            .await
            .unwrap_or_else(|error| panic!("the merge after the {case} change: {error:?}"));
        assert_eq!(
            family.main_bytes("/docs/sub/a.txt").await.as_deref(),
            Some(&b"a"[..]),
            "{case}"
        );
    }
}

/// Checks a move across parents that `prn_team` can and can't read, in both
/// directions, after the end of a merge in pieces. A file that the fork
/// moves into a directory closed to the subject after the end fails the
/// check at the fork's head, and a file that the fork moves out of a closed
/// directory after the end fails the check at the end of the range.
#[tokio::test]
async fn a_merge_through_a_change_that_the_fork_later_moved_across_a_boundary_is_refused() {
    let closed = |path: &str| {
        vec![
            create_directory(path),
            update_access(path, true, grants(&[("prn_other", &[AccessRight::Read])])),
        ]
    };

    let into = Family::acl().await;
    let written = into
        .fork()
        .write_file_bytes("/docs/a.txt", b"a", None)
        .await
        .expect("write in the fork");
    into.commit_all(&into.fork, closed("/docs/closed"))
        .await
        .expect("close a directory in the fork");
    into.fork()
        .move_path("/docs/a.txt", "/docs/closed/a.txt", None)
        .await
        .expect("move into the closed directory");
    let error = into
        .merge_as(
            &into.request("into", Some(written.committed_seq)),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("the subject can't read the file at the fork's head");
    assert_eq!(error.code(), ErrorCode::InodeNotFound);
    assert_eq!(into.main_bytes("/docs/a.txt").await, None);

    let out = Family::acl().await;
    let directory = out
        .commit_all(&out.fork, closed("/docs/closed"))
        .await
        .expect("close a directory in the fork");
    out.merge("directory", Some(directory.committed_seq))
        .await
        .expect("an administrator merges the directory");
    // `main` lets `prn_team` create in the directory without reading it, so
    // only the fork's rights at the end of the range refuse the merge.
    out.commit(
        &out.main,
        update_access(
            "/docs/closed",
            true,
            grants(&[
                ("prn_other", &[AccessRight::Read]),
                ("prn_team", &[AccessRight::Create, AccessRight::Write]),
            ]),
        ),
    )
    .await
    .expect("open the directory to creates in main");
    let written = out
        .fork()
        .write_file_bytes("/docs/closed/a.txt", b"a", None)
        .await
        .expect("write in the fork");
    out.fork()
        .move_path("/docs/closed/a.txt", "/docs/a.txt", None)
        .await
        .expect("move out of the closed directory");
    let error = out
        .merge_as(
            &out.request("out", Some(written.committed_seq)),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect_err("the subject can't read the file at the end of the range");
    assert_eq!(error.code(), ErrorCode::InodeNotFound);
    assert_eq!(out.main_bytes("/docs/closed/a.txt").await, None);
}

/// Checks that a merge through an earlier sequence of the fork needs the
/// subject's `history` at the fork's head on a file whose revision it takes,
/// when a later commit of the fork replaced that revision, as a read of the
/// revision does. In one case the fork creates `/docs/a.txt` and writes it
/// again. In the other, an administrator merges the file's first write, and
/// the fork writes the file and then restores its first revision. A merge as
/// `prn_team` through the write in the middle is refused while `prn_team`
/// can read the file but has no `history`, and commits once the fork grants
/// it `history` on `/docs`.
#[tokio::test]
async fn a_merge_of_a_revision_that_the_fork_later_replaced_needs_history() {
    for case in ["create", "update"] {
        let family = Family::acl().await;
        let mut before = None;
        if case == "update" {
            let first = family
                .fork()
                .write_file_bytes("/docs/a.txt", b"first", None)
                .await
                .expect("the first write");
            family
                .merge("first", Some(first.committed_seq))
                .await
                .expect("an administrator merges the first write");
            before = Some(b"first".to_vec());
        }
        let taken = family
            .fork()
            .write_file_bytes("/docs/a.txt", b"taken", None)
            .await
            .expect("the write that the merge takes");
        if case == "create" {
            family
                .fork()
                .write_file_bytes("/docs/a.txt", b"later", None)
                .await
                .expect("a later write");
        } else {
            family
                .fork()
                .restore_file_revision("/docs/a.txt", RevisionNo(1), None)
                .await
                .expect("restore the first revision");
        }

        let file = family.inode(&family.fork, "/docs/a.txt").await;
        let error = family
            .merge_as(
                &family.request("refused", Some(taken.committed_seq)),
                Some(&subject(&["prn_team"])),
            )
            .await
            .expect_err("the subject has no history on the replaced revision");
        assert_matches!(error, CoreError::Forbidden { inode_id } if inode_id == file, "{case}");
        assert_eq!(family.main_bytes("/docs/a.txt").await, before, "{case}");

        family
            .commit(&family.fork, grant_history("/docs"))
            .await
            .expect("grant history on /docs in the fork");
        family
            .merge_as(
                &family.request("granted", Some(taken.committed_seq)),
                Some(&subject(&["prn_team"])),
            )
            .await
            .unwrap_or_else(|error| panic!("the merge with history ({case}): {error:?}"));
        assert_eq!(
            family.main_bytes("/docs/a.txt").await.as_deref(),
            Some(&b"taken"[..]),
            "{case}"
        );
    }
}

/// Checks that a merge through an earlier sequence of the fork needs the
/// subject's `history` on a file that a later commit of the fork deleted,
/// because the fork's head has no current revision of the file. The fork
/// writes `/docs/sub/a.txt` and then deletes the file or its directory. A
/// merge as `prn_team`, which can read the file at both ends but has no
/// `history`, is refused. With `history`, the merge commits (see
/// `a_merge_through_a_change_that_the_fork_later_deleted_or_moved_commits`).
#[tokio::test]
async fn a_merge_of_a_file_that_the_fork_later_deleted_needs_history() {
    for path in ["/docs/sub/a.txt", "/docs/sub"] {
        let family = Family::acl().await;
        let written = family
            .fork()
            .write_file_bytes("/docs/sub/a.txt", b"a", None)
            .await
            .expect("write in the fork");
        let file = family.inode(&family.fork, "/docs/sub/a.txt").await;
        family
            .fork()
            .delete_path(path, None)
            .await
            .expect("delete in the fork");

        let error = family
            .merge_as(
                &family.request("refused", Some(written.committed_seq)),
                Some(&subject(&["prn_team"])),
            )
            .await
            .expect_err("the subject has no history on the deleted file");
        assert_matches!(error, CoreError::Forbidden { inode_id } if inode_id == file, "{path}");
        assert_eq!(family.main_bytes("/docs/sub/a.txt").await, None, "{path}");
    }
}

/// Checks the merges that take only the fork's current revisions, which
/// need `read` and no `history`. `prn_team` can read `/docs` and has no
/// `history`. The fork writes `/docs/a.txt`, and then writes `/docs/b.txt`
/// twice. A merge as `prn_team` through the write of `/docs/a.txt`, which no
/// later commit changed, commits, and so does a merge through the fork's
/// head, which takes the second write of `/docs/b.txt`.
#[tokio::test]
async fn a_merge_of_the_forks_current_revisions_needs_no_history() {
    let family = Family::acl().await;
    let written = family
        .fork()
        .write_file_bytes("/docs/a.txt", b"a", None)
        .await
        .expect("write a.txt in the fork");
    for bytes in [&b"first"[..], b"second"] {
        family
            .fork()
            .write_file_bytes("/docs/b.txt", bytes, None)
            .await
            .expect("write b.txt in the fork");
    }

    family
        .merge_as(
            &family.request("piece", Some(written.committed_seq)),
            Some(&subject(&["prn_team"])),
        )
        .await
        .expect("a merge of a file that no later commit changed");
    assert_eq!(
        family.main_bytes("/docs/a.txt").await.as_deref(),
        Some(&b"a"[..])
    );
    family
        .merge_as(&family.request("head", None), Some(&subject(&["prn_team"])))
        .await
        .expect("a merge through the fork's head");
    assert_eq!(
        family.main_bytes("/docs/b.txt").await.as_deref(),
        Some(&b"second"[..])
    );
}

/// Checks that a merge in the service context takes a revision that a later
/// commit of the fork replaced, because a read in the service context needs
/// no `history`.
#[tokio::test]
async fn a_merge_in_the_service_context_of_a_replaced_revision_commits() {
    let family = Family::acl().await;
    let taken = family
        .fork()
        .write_file_bytes("/docs/a.txt", b"taken", None)
        .await
        .expect("the write that the merge takes");
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"later", None)
        .await
        .expect("a later write");

    family
        .merge_as(&family.request("service", Some(taken.committed_seq)), None)
        .await
        .expect("a merge in the service context");
    assert_eq!(
        family.main_bytes("/docs/a.txt").await.as_deref(),
        Some(&b"taken"[..])
    );
}

/// Checks that the plan checks the merge's subject's rights in `main` as the
/// writer does, and returns the writer's error itself, so a commit's
/// `inode_not_found` means a change since the plan. `main` closes `/docs`
/// to `prn_team` after the fork point, and the fork sets an attribute on
/// `/docs`. A subject that can merge the rest of the fork has no rights on
/// `/docs` in `main`, so its plan returns `inode_not_found` for the
/// attribute update, and an administrator's merge commits.
#[tokio::test]
async fn the_plan_returns_the_writers_error_for_the_subjects_missing_rights() {
    let family = Family::acl().await;
    family
        .commit(
            &family.main,
            update_access(
                "/docs",
                true,
                grants(&[("prn_other", &[AccessRight::Read])]),
            ),
        )
        .await
        .expect("close /docs in main");
    family
        .commit(&family.fork, set_attribute("/docs", "source"))
        .await
        .expect("fork");

    let team = subject(&["prn_team"]);
    let main = family.engine(&family.main, Some(&team));
    let fork = family.engine(&family.fork, Some(&team));
    fork.fold_in_new_session().await.expect("fold the fork");
    let error = main
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &fork,
            &family
                .fork()
                .snapshot_read_context()
                .await
                .expect("read the fork through a snapshot"),
            &family.request("hidden", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await
        .expect_err("the plan checks the subject's rights");
    assert_eq!(error.code(), ErrorCode::InodeNotFound);
    family
        .merge("administrator", None)
        .await
        .expect("an administrator merges it");
}

/// Checks that a merge that would exceed one WAL object fails with
/// `merge_too_large` before the conflict check, so the error isn't
/// `merge_conflict` although a create's name conflicts. The error's
/// `split_at_seq` is the last commit through which the fork's net change
/// fits, and once the name is free, a merge through `split_at_seq` commits,
/// and so does a merge of the rest.
#[tokio::test]
async fn a_merge_over_one_wal_object_is_too_large_before_its_conflicts() {
    let family = Family::new().await;
    // Each directory's attribute update bounds about 66 KB, so 8,192 of them
    // bound more than one WAL object's 512 MiB, and 6,144 bound less.
    let mut batches = Vec::new();
    for batch in 0..4 {
        let directories: Vec<_> = (0..2_048)
            .map(|index| format!("/c{batch}-{index}"))
            .collect();
        let commit = family
            .commit_all(
                &family.fork,
                directories
                    .iter()
                    .map(|path| create_directory(path))
                    .chain(directories.iter().map(|path| set_attribute(path, "source")))
                    .collect(),
            )
            .await
            .expect("fork");
        batches.push(commit.committed_seq);
    }
    family
        .main()
        .write_file_bytes("/c0-0", b"target", None)
        .await
        .expect("a name that conflicts");

    let error = family
        .merge("too-large", None)
        .await
        .expect_err("too large");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::WalObject,
            estimated_bytes,
            max_bytes,
            split_at_seq: Some(split_at_seq),
        } if estimated_bytes > max_bytes && split_at_seq == batches[2]
    );
    family
        .commit(
            &family.main,
            FilesystemOperation::DeletePath {
                path: AbsolutePath::parse("/c0-0").expect("path"),
                behavior: loonfs_types::DeleteDirectoryBehavior::NonRecursive,
                expected_inode_id: None,
            },
        )
        .await
        .expect("free the name");
    family
        .merge("through-the-split", Some(batches[2]))
        .await
        .expect("a merge through the split");
    family.merge("the-rest", None).await.expect("the rest");
    for path in ["/c0-0", "/c2-2047", "/c3-0"] {
        assert!(family.entry(&family.main, path).await.is_some(), "{path}");
    }
}

/// Checks that a range whose commits touched more inodes than one WAL object
/// could contain operations for fails with `merge_too_large` before the plan
/// classifies those inodes. After a commit that writes one file, one commit
/// of the fork creates 291,328 directories in chains 128 deep, and the next
/// commit deletes the chains, so the net change is empty. The error's
/// `split_at_seq` is the file's commit, and a merge through it commits.
#[tokio::test]
#[ignore = "creates 291,328 directories, which takes about two minutes in a debug build"]
async fn a_range_that_touched_too_many_inodes_is_too_large() {
    let family = Family::new().await;
    let small = family
        .fork()
        .write_file_bytes("/small.txt", b"small", None)
        .await
        .expect("one file");
    let chain = (1..128).fold(String::new(), |path, _| path + "/a");
    let chains: Vec<_> = (0..2_276).map(|index| format!("/c{index}")).collect();
    family
        .commit_all(
            &family.fork,
            chains
                .iter()
                .map(|root| create_directory(&format!("{root}{chain}")))
                .collect(),
        )
        .await
        .expect("create the chains");
    family
        .commit_all(
            &family.fork,
            chains
                .iter()
                .map(|root| FilesystemOperation::DeletePath {
                    path: AbsolutePath::parse(root).expect("path"),
                    behavior: loonfs_types::DeleteDirectoryBehavior::Recursive,
                    expected_inode_id: None,
                })
                .collect(),
        )
        .await
        .expect("delete the chains");

    let error = family.merge("touched", None).await.expect_err("too large");
    assert_eq!(
        error.details().and_then(|details| details.split_at_seq),
        Some(small.committed_seq)
    );
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::TouchedInodes,
            ..
        }
    );
    family
        .merge("narrowed", Some(small.committed_seq))
        .await
        .expect("a merge through the split");
    assert!(family.entry(&family.main, "/small.txt").await.is_some());
}

/// Checks that the planner stops a merge whose estimated peak exceeds the
/// merge allowance with `merge_too_large` before the conflict check, that
/// the error reports the peak and the allowance, as admission does, and that
/// a merge through its `split_at_seq` fits and gets to the conflict check.
#[tokio::test]
async fn a_merge_over_the_allowance_is_too_large_before_its_conflicts() {
    let mut family = Family::new().await;
    // A file create plans about 5,400 bytes, which the allowance is charged
    // three times, so 64 KiB admits only a few creates.
    family.allowance =
        MergeAllowance::unshared(std::num::NonZeroUsize::new(64 * 1024).expect("nonzero"), 3);
    for index in 0..16 {
        family
            .fork()
            .write_file_bytes(&format!("/f{index}.txt"), b"source", None)
            .await
            .expect("fork");
    }
    family
        .main()
        .write_file_bytes("/f0.txt", b"target", None)
        .await
        .expect("a name that conflicts");

    let error = family
        .merge("over-the-allowance", None)
        .await
        .expect_err("too large");
    let split_at_seq = error
        .details()
        .and_then(|details| details.split_at_seq)
        .expect("a split hint");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::MergeAllowance,
            estimated_bytes,
            max_bytes,
            ..
        } if estimated_bytes > max_bytes && max_bytes == 64 * 1024 && estimated_bytes % 3 == 0
    );
    let error = family
        .merge("through-the-split", Some(split_at_seq))
        .await
        .expect_err("a conflict");
    assert_eq!(error.code(), ErrorCode::MergeConflict);
}

/// Checks that a merge whose first commit alone exceeds the merge allowance
/// has no `split_at_seq`, because no shorter range fits, although the commit
/// after it fits alone.
#[tokio::test]
async fn a_first_commit_over_the_allowance_has_no_split_hint() {
    let mut family = Family::new().await;
    // A directory's attribute update bounds about 66 KB, and the allowance is
    // charged three times that.
    family.allowance =
        MergeAllowance::unshared(std::num::NonZeroUsize::new(64 * 1024).expect("nonzero"), 3);
    family
        .commit_all(
            &family.fork,
            vec![create_directory("/big"), set_attribute("/big", "source")],
        )
        .await
        .expect("a large first commit");
    family
        .fork()
        .write_file_bytes("/small.txt", b"small", None)
        .await
        .expect("a small commit");

    let error = family
        .merge("first-too-large", None)
        .await
        .expect_err("too large");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::MergeAllowance,
            split_at_seq: None,
            ..
        }
    );
}

/// Checks that a merge that fits the allowance until ordering adds a
/// temporary move returns `merge_too_large` with a split hint. The fork
/// swaps `a.txt` and `b.txt` and then creates a file, and the allowance is
/// one byte less than the ordered commit's planned bytes, so the hint is the
/// swap's last commit.
#[tokio::test]
async fn a_merge_over_the_allowance_by_its_temporary_move_has_a_split_hint() {
    let mut family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/t.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    let swapped_seq = fork
        .move_path("/docs/t.txt", "/docs/b.txt", None)
        .await
        .expect("move t")
        .committed_seq;
    fork.write_file_bytes("/z.txt", b"z", None)
        .await
        .expect("create");

    family.allowance.peak_per_planned_byte = 1;
    let planned_bytes = family
        .plan(None)
        .await
        .and_then(MergePlan::into_candidate)
        .expect("the merge")
        .wal_record_bytes_upper_bound();
    family.allowance.max_bytes =
        std::num::NonZeroUsize::new(planned_bytes - 1).expect("a nonzero allowance");
    let error = family.plan(None).await.expect_err("too large");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::MergeAllowance,
            split_at_seq: Some(split_at_seq),
            ..
        } if split_at_seq == swapped_seq
    );
}

/// Checks that a merge with a conflict, whose commit goes over the allowance
/// only with both its temporary move and the layouts of its pending pieces,
/// returns `merge_too_large` with the create of `z.txt` as its split hint,
/// and writes no content. The merge writes no pieces, so its check of the
/// finished commit counts the layouts by the upper bounds on their extent
/// counts. The fork swaps `a.txt` and `b.txt` and creates `z.txt` as pending
/// pieces in its WAL tail, and the allowance is one byte less than that
/// commit's planned bytes with its layouts. Then the fork and `main` each set
/// an attribute of `x.txt`, which conflicts, and the merge leaves the
/// conflicting change out of its commit.
#[tokio::test]
async fn a_conflicting_merge_over_the_allowance_with_its_layouts_is_too_large() {
    let mut family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/t.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    fork.move_path("/docs/t.txt", "/docs/b.txt", None)
        .await
        .expect("move t");
    let created_seq = put_inline(&family.store, &family.fork, "/z.txt", b"z", &family.writer)
        .await
        .committed_seq;

    family.allowance.peak_per_planned_byte = 1;
    let planned_bytes = family
        .plan(None)
        .await
        .and_then(MergePlan::into_candidate)
        .expect("the merge")
        .wal_record_bytes_upper_bound();
    family.allowance.max_bytes =
        std::num::NonZeroUsize::new(planned_bytes - 1).expect("a nonzero allowance");
    family
        .set_attribute(family.fork(), "/old/x.txt", "source")
        .await;
    family
        .set_attribute(family.main(), "/old/x.txt", "target")
        .await;
    let before = content_objects(&family.store).await;

    let error = family.plan(None).await.expect_err("too large");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: MergeBound::MergeAllowance,
            split_at_seq: Some(split_at_seq),
            ..
        } if split_at_seq == created_seq
    );
    assert_eq!(content_objects(&family.store).await, before);
}

/// Checks that the split hint measures a range as the planner plans a merge
/// of it, when `main`'s rows are the fork's own at the range's start. After
/// a first merge, three commits of the fork restore, move, and delete a
/// file each, update an attribute and a file's content, and create a
/// directory and a file, and three more commits each create a file. With an
/// allowance of exactly the planned bytes of a merge of the first three
/// commits, a merge of all six has the third commit as its hint, and with
/// one byte less, it doesn't.
#[tokio::test]
async fn the_split_hint_measures_a_range_as_the_planner_plans_it() {
    let mut family = Family::new().await;
    let restored = family.inode(&family.fork, "/old/x.txt").await;
    let deleted = family
        .fork()
        .delete_path("/old/x.txt", None)
        .await
        .expect("delete");
    family
        .merge("delete", None)
        .await
        .expect("merge the delete");
    let path = |path: &str| AbsolutePath::parse(path).expect("path");
    let bindings = vec![
        FilesystemOperation::RestoreDeleted {
            inode_id: restored,
            deletion_seq: deleted.committed_seq,
            destination: loonfs_types::options::RestoreDeletedDestination::Recorded,
        },
        FilesystemOperation::MovePath {
            source_path: path("/docs/a.txt"),
            destination_path: path("/docs/a2.txt"),
            precondition: loonfs_types::DestinationPrecondition::default(),
        },
        FilesystemOperation::DeletePath {
            path: path("/docs/b.txt"),
            behavior: loonfs_types::DeleteDirectoryBehavior::NonRecursive,
            expected_inode_id: None,
        },
        set_attribute("/p/q", "source"),
        create_directory("/n"),
    ];
    family
        .commit_all(&family.fork, bindings)
        .await
        .expect("bindings");
    let fork = family.fork();
    fork.write_file_bytes("/p/q/f.txt", b"edited", None)
        .await
        .expect("content");
    let through_seq = fork
        .write_file_bytes("/n/c.txt", b"c", None)
        .await
        .expect("create")
        .committed_seq;
    for index in 0..3 {
        fork.write_file_bytes(&format!("/more-{index}.txt"), b"more", None)
            .await
            .expect("more");
    }

    family.allowance.peak_per_planned_byte = 1;
    let planned_bytes = family
        .plan(Some(through_seq))
        .await
        .and_then(MergePlan::into_candidate)
        .expect("a merge of the first three commits")
        .wal_record_bytes_upper_bound();
    // The first of the hint's probes ends at the third commit, and a range
    // that ends later creates another file.
    for (max_bytes, fits) in [(planned_bytes, true), (planned_bytes - 1, false)] {
        family.allowance.max_bytes =
            std::num::NonZeroUsize::new(max_bytes).expect("a nonzero allowance");
        let error = family.plan(None).await.expect_err("too large");
        let split_at_seq = error.details().and_then(|details| details.split_at_seq);
        assert_matches!(
            error,
            CoreError::MergeTooLarge {
                bound: MergeBound::MergeAllowance,
                ..
            }
        );
        assert_eq!(split_at_seq == Some(through_seq), fits, "{max_bytes}");
    }
}

/// Checks that a file that the fork replaced with a new file of the same
/// name merges. The merge deletes the old file before it creates the new
/// one, so the name is free when the create needs the name.
#[tokio::test]
async fn a_name_that_the_merge_frees_is_free_for_its_create() {
    let family = Family::new().await;
    let old = family.inode(&family.main, "/docs/a.txt").await;
    family
        .fork()
        .delete_path("/docs/a.txt", None)
        .await
        .expect("delete");
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"new", None)
        .await
        .expect("create");
    let new = family.inode(&family.fork, "/docs/a.txt").await;
    assert_ne!(new, old);

    family.merge("replace", None).await.expect("merge");
    assert_eq!(family.inode(&family.main, "/docs/a.txt").await, new);
}

/// Checks that a directory's delete covers the inodes below the directory.
/// The fork renames a directory below `/p` and then deletes `/p`, and the
/// merge deletes `/p` alone, which deletes the renamed directory too, with
/// no operation of its own.
#[tokio::test]
async fn a_directory_delete_covers_the_changes_below_it() {
    let family = Family::new().await;
    family
        .fork()
        .move_path("/p/q", "/p/r", None)
        .await
        .expect("rename");
    family.fork().delete_path("/p", None).await.expect("delete");

    let directory = family.inode(&family.main, "/p").await;

    let commit = family.merge("nested", None).await.expect("merge");
    assert_eq!(events(&commit), [("deleted", directory)]);
    assert!(family.entry(&family.main, "/p").await.is_none());
    assert!(family.entry(&family.main, "/p/q/f.txt").await.is_none());
}

/// Checks that an inode that the fork hides at the range's end is deleted
/// where `main` has it. `main` has `/keep` and an empty `/bin`, and the fork
/// moves `/keep` to `/bin/keep` and then deletes `/bin`. `/keep` isn't below
/// `/bin` in `main`, so the merge deletes it as well as `/bin`.
#[tokio::test]
async fn a_file_moved_into_a_directory_that_the_fork_deleted_is_deleted() {
    let family = Family::empty(None);
    family.main().create().await.expect("create main");
    family
        .main()
        .write_file_bytes("/keep", b"keep", None)
        .await
        .expect("seed");
    family
        .commit(&family.main, create_directory("/bin"))
        .await
        .expect("seed");
    family.fork_main().await;
    let keep = family.inode(&family.main, "/keep").await;
    let bin = family.inode(&family.main, "/bin").await;
    family
        .fork()
        .move_path("/keep", "/bin/keep", None)
        .await
        .expect("move");
    family
        .fork()
        .delete_path("/bin", None)
        .await
        .expect("delete");

    let commit = merges_to(&family, &[("/keep", None), ("/bin", None)]).await;
    let mut deleted = events(&commit);
    deleted.sort();
    let mut expected = [("deleted", keep), ("deleted", bin)];
    expected.sort();
    assert_eq!(deleted, expected);
}

/// Checks that a file that the fork renames inside a directory that it then
/// deletes adds no operation of its own. The file is below the directory in
/// `main` too, so the directory's recursive delete covers it.
#[tokio::test]
async fn a_file_renamed_inside_a_deleted_directory_adds_no_delete() {
    let family = Family::new().await;
    let directory = family.inode(&family.main, "/docs").await;
    family
        .fork()
        .move_path("/docs/a.txt", "/docs/renamed.txt", None)
        .await
        .expect("rename");
    family
        .fork()
        .delete_path("/docs", None)
        .await
        .expect("delete");

    let commit = merges_to(&family, &[("/docs", None), ("/docs/a.txt", None)]).await;
    assert_eq!(events(&commit), [("deleted", directory)]);
}

/// Checks that an inode that the fork created and then hid in the same
/// range has nothing to create. The fork creates `/tmp/item` and deletes
/// `/tmp` in one commit, and the merge commits its record alone.
#[tokio::test]
async fn an_item_that_the_fork_created_and_hid_has_nothing_to_merge() {
    let family = Family::new().await;
    family
        .commit_all(
            &family.fork,
            vec![create_directory("/tmp/item"), delete_path("/tmp")],
        )
        .await
        .expect("create and delete in the fork");

    let commit = merges_to(
        &family,
        &[("/tmp", None), ("/docs/a.txt", Some(b"/docs/a.txt"))],
    )
    .await;
    assert!(commit.events.is_empty(), "{:?}", commit.events);
}

/// Merges the fork and checks the bytes at each path in `main`, where
/// `None` means that the path has no entry.
async fn merges_to(family: &Family, expected: &[(&str, Option<&[u8]>)]) -> Commit {
    let commit = family.merge("ordered", None).await.expect("merge");
    for (path, bytes) in expected {
        match bytes {
            Some(bytes) => assert_eq!(
                family.main_bytes(path).await.as_deref(),
                Some(*bytes),
                "{path}"
            ),
            None => assert!(family.entry(&family.main, path).await.is_none(), "{path}"),
        }
    }
    commit
}

/// Checks `rm -r old && mkdir old`. The merge deletes the directory before
/// it creates the new directory with the same name.
#[tokio::test]
async fn a_directory_replaced_by_a_new_one_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.delete_path("/old", None).await.expect("delete");
    fork.write_file_bytes("/old/y.txt", b"y", None)
        .await
        .expect("create");
    merges_to(&family, &[("/old/y.txt", Some(b"y")), ("/old/x.txt", None)]).await;
}

/// Checks `mv old old.bak && mkdir old`. The merge moves the directory away
/// before it creates the new directory with the same name.
#[tokio::test]
async fn a_directory_moved_aside_for_a_new_one_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/old", "/old.bak", None)
        .await
        .expect("move");
    fork.write_file_bytes("/old/y.txt", b"y", None)
        .await
        .expect("create");
    merges_to(
        &family,
        &[
            ("/old.bak/x.txt", Some(b"/old/x.txt")),
            ("/old/y.txt", Some(b"y")),
        ],
    )
    .await;
}

/// Checks `mv a c && mv b a`. The merge moves `a` before `b` takes the name
/// `a`.
#[tokio::test]
async fn a_name_that_one_move_frees_is_free_for_another() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/c.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    merges_to(
        &family,
        &[
            ("/docs/c.txt", Some(b"/docs/a.txt")),
            ("/docs/a.txt", Some(b"/docs/b.txt")),
            ("/docs/b.txt", None),
        ],
    )
    .await;
}

/// Checks `rm -r old && mv docs old`. The merge deletes `old` before `docs`
/// takes the name `old`.
#[tokio::test]
async fn a_name_that_a_directory_delete_frees_is_free_for_a_move() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.delete_path("/old", None).await.expect("delete");
    fork.move_path("/docs", "/old", None).await.expect("move");
    merges_to(
        &family,
        &[
            ("/old/a.txt", Some(b"/docs/a.txt")),
            ("/old/x.txt", None),
            ("/docs", None),
        ],
    )
    .await;
}

/// Checks `/p/q` to `/q/p`. The merge moves `q` out of `p` before it moves
/// `p` into `q`, which would otherwise move `p` below itself.
#[tokio::test]
async fn a_parent_moved_below_its_child_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/p/q", "/q", None).await.expect("move q");
    fork.move_path("/p", "/q/p", None).await.expect("move p");
    merges_to(&family, &[("/q/f.txt", Some(b"/p/q/f.txt")), ("/p", None)]).await;
    assert!(family.entry(&family.main, "/q/p").await.is_some());
}

/// Replaces `/old` in the fork with a new directory and keeps `/old/x.txt`
/// in it: `mv /old /old.prev && mkdir /old && mv /old.prev/x.txt /old/ && rm
/// -r /old.prev`. The new directory waits for the old one to free its name,
/// the old one waits for `x.txt` to leave it, and `x.txt` waits for the new
/// directory, so the merge first moves `x.txt` to a temporary name in the
/// root, outside the directory that the merge deletes.
async fn replace_old_and_keep_its_file(family: &Family) {
    let fork = family.fork();
    fork.move_path("/old", "/old.prev", None)
        .await
        .expect("move aside");
    family
        .commit(&family.fork, create_directory("/old"))
        .await
        .expect("create the new directory");
    // The commit above claimed the fork in a session of its own, so the
    // fork's later commits go through a new fixture's session.
    let fork = family.fork();
    fork.move_path("/old.prev/x.txt", "/old/x.txt", None)
        .await
        .expect("keep the file");
    fork.delete_path("/old.prev", None)
        .await
        .expect("delete the old directory");
    let replaced = family.inode(&family.main, "/old").await;
    let kept = family.inode(&family.main, "/old/x.txt").await;
    merges_to(
        family,
        &[("/old/x.txt", Some(b"/old/x.txt")), ("/old.prev", None)],
    )
    .await;
    assert_eq!(family.inode(&family.main, "/old/x.txt").await, kept);
    assert_ne!(family.inode(&family.main, "/old").await, replaced);
}

/// Checks the directory replacement when the kept file's inode ID is above
/// the directory's.
#[tokio::test]
async fn a_directory_replaced_while_keeping_a_file_merges() {
    let family = Family::new().await;
    assert!(
        family.inode(&family.main, "/old").await < family.inode(&family.main, "/old/x.txt").await
    );
    replace_old_and_keep_its_file(&family).await;
}

/// Checks the directory replacement when the kept file's inode ID is below
/// the directory's, because the file was created before the directory and
/// moved into it.
#[tokio::test]
async fn a_directory_replaced_while_keeping_an_older_file_merges() {
    let family = Family::empty(None);
    family.main().create().await.expect("create main");
    family
        .main()
        .write_file_bytes("/x.txt", b"/old/x.txt", None)
        .await
        .expect("the file");
    family
        .commit(&family.main, create_directory("/old"))
        .await
        .expect("the directory");
    family
        .main()
        .move_path("/x.txt", "/old/x.txt", None)
        .await
        .expect("move the file in");
    family.fork_main().await;
    assert!(
        family.inode(&family.main, "/old").await > family.inode(&family.main, "/old/x.txt").await
    );
    replace_old_and_keep_its_file(&family).await;
}

/// Checks `mv /old/x.txt /docs/ && rm -r /old`. The merge moves the file out
/// before it deletes the directory.
#[tokio::test]
async fn a_file_moved_out_of_a_deleted_directory_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/old/x.txt", "/docs/x.txt", None)
        .await
        .expect("move out");
    fork.delete_path("/old", None).await.expect("delete");
    merges_to(
        &family,
        &[("/docs/x.txt", Some(b"/old/x.txt")), ("/old", None)],
    )
    .await;
}

/// Checks `mv /p/q /q && rm /q/f.txt && rm -r /p`. The file's delete stays,
/// because the file left `/p` with its directory, and the merge moves `q` out
/// before it deletes `/p`.
#[tokio::test]
async fn a_delete_below_a_moved_directory_stays_beside_a_directory_delete() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/p/q", "/q", None).await.expect("move q");
    fork.delete_path("/q/f.txt", None)
        .await
        .expect("delete the file");
    fork.delete_path("/p", None).await.expect("delete p");
    merges_to(&family, &[("/q/f.txt", None), ("/p", None)]).await;
    assert!(family.entry(&family.main, "/q").await.is_some());
}

/// Checks a swap of two directories' names.
#[tokio::test]
async fn a_swap_of_two_directories_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs", "/t", None)
        .await
        .expect("move docs");
    fork.move_path("/old", "/docs", None)
        .await
        .expect("move old");
    fork.move_path("/t", "/old", None).await.expect("move t");
    merges_to(
        &family,
        &[
            ("/docs/x.txt", Some(b"/old/x.txt")),
            ("/old/a.txt", Some(b"/docs/a.txt")),
        ],
    )
    .await;
}

/// Checks a cycle of three directory moves, where each directory takes the
/// next one's name.
#[tokio::test]
async fn a_cycle_of_three_directory_moves_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs", "/t", None)
        .await
        .expect("move docs");
    fork.move_path("/p", "/docs", None).await.expect("move p");
    fork.move_path("/old", "/p", None).await.expect("move old");
    fork.move_path("/t", "/old", None).await.expect("move t");
    merges_to(
        &family,
        &[
            ("/old/a.txt", Some(b"/docs/a.txt")),
            ("/docs/q/f.txt", Some(b"/p/q/f.txt")),
            ("/p/x.txt", Some(b"/old/x.txt")),
        ],
    )
    .await;
}

/// Checks a temporary move of a directory whose move goes below itself. `q`
/// takes the name `p`, and `p` moves into `q`, which is below `p`, so `p`
/// takes its temporary name in its current directory.
#[tokio::test]
async fn a_directory_that_moves_below_its_child_takes_a_temporary_name_beside_itself() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/p", "/t", None)
        .await
        .expect("move p aside");
    fork.move_path("/t/q", "/p", None).await.expect("move q up");
    fork.move_path("/t", "/p/p", None)
        .await
        .expect("move p into q");
    let commit = merges_to(&family, &[("/p/f.txt", Some(b"/p/q/f.txt")), ("/t", None)]).await;
    assert!(family.entry(&family.main, "/p/p").await.is_some());
    assert_eq!(commit.events.len(), 3, "{:?}", commit.events);
}

/// Checks that a temporary name that an inode in the directory already has
/// takes a suffix. `main` has a file whose name is the inode ID of `a.txt`,
/// which takes the temporary name when the fork swaps `a.txt` and `b.txt`.
#[tokio::test]
async fn a_temporary_name_that_is_taken_takes_a_suffix() {
    let family = Family::new().await;
    let a_id = family.inode(&family.main, "/docs/a.txt").await;
    let taken = format!("/docs/{a_id}");
    family
        .main()
        .write_file_bytes(&taken, b"taken", None)
        .await
        .expect("a file with the temporary name");
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/t.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    fork.move_path("/docs/t.txt", "/docs/b.txt", None)
        .await
        .expect("move t");
    merges_to(
        &family,
        &[
            ("/docs/a.txt", Some(b"/docs/b.txt")),
            ("/docs/b.txt", Some(b"/docs/a.txt")),
            (taken.as_str(), Some(b"taken")),
        ],
    )
    .await;
}

/// Checks that the search for a temporary name stops after the inode ID and
/// eight suffixes. `main` has a file under each of those names, so the swap
/// of `a.txt` and `b.txt` can't take a temporary name, and the merge returns
/// `invalid_request`.
#[tokio::test]
async fn a_temporary_name_search_gives_up_after_eight_suffixes() {
    let family = Family::new().await;
    let a_id = family.inode(&family.main, "/docs/a.txt").await;
    for suffix in 0..=8 {
        let name = match suffix {
            0 => format!("/docs/{a_id}"),
            _ => format!("/docs/{a_id}-{suffix}"),
        };
        family
            .main()
            .write_file_bytes(&name, b"taken", None)
            .await
            .expect("a taken name");
    }
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/t.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    fork.move_path("/docs/t.txt", "/docs/b.txt", None)
        .await
        .expect("move t");

    let error = family.merge("no-name", None).await.expect_err("no name");
    assert_matches!(
        error,
        CoreError::InvalidMerge {
            param: "source_through_seq",
            ..
        }
    );
}

/// Checks a swap of two names. Each move waits for the other, so the merge
/// first moves one file to a temporary name in the same commit, and the
/// commit shows three moves.
#[tokio::test]
async fn a_swap_of_two_names_merges_through_a_temporary_name() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/docs/a.txt", "/docs/t.txt", None)
        .await
        .expect("move a");
    fork.move_path("/docs/b.txt", "/docs/a.txt", None)
        .await
        .expect("move b");
    fork.move_path("/docs/t.txt", "/docs/b.txt", None)
        .await
        .expect("move t");
    let commit = merges_to(
        &family,
        &[
            ("/docs/a.txt", Some(b"/docs/b.txt")),
            ("/docs/b.txt", Some(b"/docs/a.txt")),
        ],
    )
    .await;
    assert_eq!(commit.events.len(), 3, "{:?}", commit.events);
}

/// Checks `mv old tmp && mkdir old && mv tmp old/prev`. The directory that
/// the move goes into takes the moved directory's name, so the merge first
/// moves the moved directory to a temporary name in its current directory.
#[tokio::test]
async fn a_directory_moved_into_its_replacement_merges() {
    let family = Family::new().await;
    let fork = family.fork();
    fork.move_path("/old", "/tmp", None).await.expect("move");
    fork.write_file_bytes("/old/new.txt", b"new", None)
        .await
        .expect("create");
    fork.move_path("/tmp", "/old/prev", None)
        .await
        .expect("move back");
    merges_to(
        &family,
        &[
            ("/old/prev/x.txt", Some(b"/old/x.txt")),
            ("/old/new.txt", Some(b"new")),
            ("/tmp", None),
        ],
    )
    .await;
}

/// Checks that a row that an earlier merge from the fork wrote is the fork's
/// own. A second edit of a file that the first merge created and a second
/// edit of a file that the first merge edited both merge, and the file that
/// the first merge created is changed in place, not created again.
#[tokio::test]
async fn rows_that_an_earlier_merge_wrote_are_the_forks_own() {
    let family = Family::new().await;
    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"first", None)
        .await
        .expect("edit");
    family
        .fork()
        .write_file_bytes("/docs/n.txt", b"first", None)
        .await
        .expect("create");
    family.merge("first", None).await.expect("first merge");

    family
        .fork()
        .write_file_bytes("/docs/a.txt", b"second", None)
        .await
        .expect("edit");
    family
        .fork()
        .write_file_bytes("/docs/n.txt", b"second", None)
        .await
        .expect("edit");
    let second = family.merge("second", None).await.expect("second merge");
    assert_eq!(
        second.events.len(),
        2,
        "two revisions and no create: {:?}",
        second.events
    );
    for path in ["/docs/a.txt", "/docs/n.txt"] {
        let target = family.entry(&family.main, path).await.expect("main");
        let source = family.entry(&family.fork, path).await.expect("fork");
        assert_eq!(content(&target), content(&source), "{path}");
    }
}

/// Checks that a change below a directory that an earlier merge from the
/// fork made doesn't conflict with the fork's later delete of the directory.
#[tokio::test]
async fn a_subtree_change_from_an_earlier_merge_is_the_forks_own() {
    let family = Family::new().await;
    family
        .fork()
        .write_file_bytes("/old/y.txt", b"y", None)
        .await
        .expect("create");
    family.merge("first", None).await.expect("first merge");
    family
        .fork()
        .delete_path("/old", None)
        .await
        .expect("delete");

    family.merge("second", None).await.expect("second merge");
    assert!(family.entry(&family.main, "/old").await.is_none());
}

/// Checks that a fork that undid its own change in the range has an empty
/// net change, so the merge commits its record with no operations and
/// advances the merge index.
#[tokio::test]
async fn an_empty_net_change_commits_the_record_alone() {
    let family = Family::new().await;
    family
        .set_attribute(family.fork(), "/docs/a.txt", "draft")
        .await;
    family
        .fork()
        .submit_operation(
            CommitId::generate(),
            FilesystemOperation::UpdateAttributes {
                path: AbsolutePath::parse("/docs/a.txt").expect("path"),
                set: Default::default(),
                remove: vec![attribute_key("stage")],
                expected_inode_id: None,
                expected_attributes_revision_no: None,
            },
            Vec::new(),
        )
        .await
        .expect("undo");
    let commit = family.merge("empty", None).await.expect("merge");
    assert!(commit.events.is_empty());
    let through = commit.merge.expect("merge record").source_through_seq;

    family
        .fork()
        .write_file_bytes("/docs/z.txt", b"z", None)
        .await
        .expect("create");
    let next = family.merge("next", None).await.expect("next merge");
    assert_eq!(next.merge.expect("merge record").source_after_seq, through);
}

/// Checks that a merge through a sequence below the fork's head applies the
/// fork's commits through that sequence, and the next merge applies the
/// rest. The next-range query reports a start at the fork point before the
/// first merge, and at each merge's end after it.
#[tokio::test]
async fn a_merge_through_a_sequence_below_the_head_leaves_the_rest() {
    let family = Family::new().await;
    let fork_point = resolve_path(&family.store, &family.main, "/")
        .await
        .expect("root")
        .head_seq;
    let first = family
        .fork()
        .write_file_bytes("/p.txt", b"p", None)
        .await
        .expect("p");
    let second = family
        .fork()
        .write_file_bytes("/q.txt", b"q", None)
        .await
        .expect("q");
    assert_eq!(
        family.next_range().await,
        NextMergeRange {
            namespace_id: family.main.clone(),
            source_namespace_id: family.fork.clone(),
            fork_point_seq: fork_point,
            source_head_seq: second.committed_seq,
            outcome: NextMergeRangeOutcome::Open {
                merge: None,
                next_after_seq: fork_point,
            },
        }
    );

    family
        .merge("through-p", Some(first.committed_seq))
        .await
        .expect("merge through p");
    assert!(family.entry(&family.main, "/p.txt").await.is_some());
    assert!(family.entry(&family.main, "/q.txt").await.is_none());
    assert_eq!(
        family.next_range().await.outcome,
        NextMergeRangeOutcome::Open {
            merge: Some(Merge {
                source_namespace_id: family.fork.clone(),
                source_after_seq: fork_point,
                source_through_seq: first.committed_seq,
            }),
            next_after_seq: first.committed_seq,
        }
    );
    family.merge("rest", None).await.expect("merge the rest");
    assert!(family.entry(&family.main, "/q.txt").await.is_some());
    assert_matches!(
        family.next_range().await.outcome,
        NextMergeRangeOutcome::Open { next_after_seq, .. } if next_after_seq == second.committed_seq
    );

    let error = family
        .merge("nothing", None)
        .await
        .expect_err("nothing to merge");
    assert_eq!(error.code(), ErrorCode::InvalidRequest);
}

/// Checks the `invalid_request` errors for `source_through_seq`. A sequence ahead of
/// the fork's head, one at or below the range's start, and no sequence when
/// the fork has no commits after the range's start all return it with
/// `param` set to `/source_through_seq`.
#[tokio::test]
async fn a_through_seq_outside_the_forks_range_is_an_invalid_request() {
    let family = Family::new().await;
    let fork_point = resolve_path(&family.store, &family.fork, "/")
        .await
        .expect("root")
        .head_seq;
    let nothing = family.merge("nothing", None).await.expect_err("no commits");
    family
        .fork()
        .write_file_bytes("/f.txt", b"f", None)
        .await
        .expect("fork");
    let ahead = family
        .merge("ahead", Some(CommitSeq(fork_point.0 + 5)))
        .await
        .expect_err("ahead of the head");
    let at_start = family
        .merge("at-start", Some(fork_point))
        .await
        .expect_err("at the range's start");
    for error in [nothing, ahead, at_start] {
        assert_matches!(
            error,
            CoreError::InvalidMerge {
                param: "source_through_seq",
                ..
            }
        );
    }
}

/// Checks that a retry with the commit ID of a merge returns the merge, and
/// that a request under that ID with another message or another
/// `source_through_seq` is `commit_id_reuse_conflict`.
#[tokio::test]
async fn a_reused_commit_id_with_another_request_conflicts() {
    let family = Family::new().await;
    let first = family
        .fork()
        .write_file_bytes("/p.txt", b"p", None)
        .await
        .expect("p");
    let second = family
        .fork()
        .write_file_bytes("/q.txt", b"q", None)
        .await
        .expect("q");
    let merged = family
        .merge("merge", Some(first.committed_seq))
        .await
        .expect("merge");

    let retried = family.merge("merge", None).await.expect("a retry");
    assert_eq!(retried.committed_seq, merged.committed_seq);
    let mut message = family.request("merge", None);
    message.message = Some("another message".to_owned());
    let another_range = family.request("merge", Some(second.committed_seq));
    for request in [message, another_range] {
        let error = family
            .merge_as(&request, None)
            .await
            .expect_err("another request");
        assert_eq!(
            error.code(),
            ErrorCode::CommitIdReuseConflict,
            "{request:?}"
        );
    }
}

/// Checks that a merge that needs history below a retention floor returns
/// `below_retention_floor`, and that the details say which floor: `main`'s
/// floor above the fork point, or the fork's own floor above the range's
/// start. The next-range query reports which floor refuses the merge, and
/// no start when the fork point is below `main`'s floor.
#[tokio::test]
async fn a_merge_below_either_floor_returns_below_retention_floor() {
    let family = Family::new().await;
    let fork_point = resolve_path(&family.store, &family.main, "/")
        .await
        .expect("root")
        .head_seq;
    family
        .fork()
        .write_file_bytes("/f.txt", b"f", None)
        .await
        .expect("fork");
    family
        .main()
        .write_file_bytes("/m.txt", b"m", None)
        .await
        .expect("main");
    let floor = family.advance_floor(&family.main).await;
    assert!(floor > fork_point);
    let error = family
        .merge("main-floor", None)
        .await
        .expect_err("main's floor");
    assert_eq!(error.code(), ErrorCode::BelowRetentionFloor);
    let details = error.details().expect("details");
    assert_eq!(details.fork_point_seq, Some(fork_point));
    assert_eq!(details.retention_floor_seq, Some(floor));
    assert_eq!(
        family.next_range().await.outcome,
        NextMergeRangeOutcome::ForkPointBelowFloor {
            retention_floor_seq: floor,
        }
    );

    let family = Family::new().await;
    let fork_point = resolve_path(&family.store, &family.main, "/")
        .await
        .expect("root")
        .head_seq;
    for path in ["/f.txt", "/g.txt"] {
        family
            .fork()
            .write_file_bytes(path, b"f", None)
            .await
            .expect("fork");
    }
    let floor = family.advance_floor(&family.fork).await;
    assert!(floor > fork_point);
    let error = family
        .merge("fork-floor", None)
        .await
        .expect_err("fork's floor");
    assert_eq!(error.code(), ErrorCode::BelowRetentionFloor);
    let details = error.details().expect("details");
    assert_eq!(details.source_namespace_id, Some(family.fork.clone()));
    assert_eq!(details.source_after_seq, Some(fork_point));
    assert_eq!(details.actual_after_seq, None);
    assert_eq!(details.source_retention_floor_seq, Some(floor));
    assert_eq!(details.fork_point_seq, None);
    assert_eq!(
        family.next_range().await.outcome,
        NextMergeRangeOutcome::RangeStartBelowFloor {
            merge: None,
            next_after_seq: fork_point,
            source_retention_floor_seq: floor,
        }
    );
}

/// Checks that a plan whose context of `main` reads below `main`'s head is
/// refused with `invalid_request`, because the plan's preconditions and its
/// loaded rows are of the head.
#[tokio::test]
async fn a_plan_below_mains_head_is_refused() {
    let family = Family::new().await;
    let head = read_context(&family.store, &family.main).await;
    let below = head
        .at_seq(CommitSeq(head.visible_seq().0 - 1))
        .expect("below the head");
    let error = family
        .engine(&family.main, None)
        .plan_merge(
            &below,
            &family.engine(&family.fork, None),
            &family.fork().snapshot_read_context().await.expect("fork"),
            &family.request("below", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await
        .expect_err("below the head");
    assert_matches!(
        error,
        CoreError::InvalidMerge {
            param: "context",
            ..
        }
    );
}

/// Checks that a namespace that isn't a fork of `main` can't be merged into
/// it, and that the request fails before anything is read from the fork.
#[tokio::test]
async fn a_namespace_that_isnt_a_fork_of_main_is_refused() {
    let family = Family::new().await;
    let other = namespace_id("other");
    let other_fixture = NamespaceFixture::new(&family.store, &other, &family.writer);
    other_fixture.create().await.expect("create other");
    let request = MergeRequest {
        source_namespace_id: other.clone(),
        through_seq: None,
        after_seq: None,
        commit_id: CommitId::generate(),
        actor_id: loonfs_test_support::test_actor(),
        message: None,
    };
    let main = namespace_engine(&family.store, &family.main, &family.writer);
    let error = main
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &namespace_engine(&family.store, &other, &family.writer),
            &other_fixture
                .snapshot_read_context()
                .await
                .expect("read other through a snapshot"),
            &request,
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await
        .expect_err("not a fork");
    assert_matches!(
        error,
        CoreError::InvalidMerge {
            param: "source_namespace_id",
            ..
        }
    );
}

/// A store over the family's directory that records the metadata segment
/// reads of one namespace's engine and the most GETs of data blocks in
/// flight at once.
type WatchedStore = loonfs_test_support::stores::InterceptStore<
    loonfs_test_support::stores::RecordingStore<LocalFsStore>,
    DataGetWatch,
>;

/// Counts the ranged GETs of segments' data blocks alone, without a filter
/// or index block (so not the GET of a whole segment), as they enter and
/// leave the store, and keeps the most in flight at once. Each counted GET yields
/// once before it goes on, so GETs that one task polls together are all
/// counted before the first of them finishes.
#[derive(Debug)]
struct DataGetWatch {
    /// Where each segment's data blocks end, by the segment's object key.
    data_ends: std::collections::BTreeMap<String, u64>,
    in_flight: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    peak: std::sync::atomic::AtomicUsize,
}

/// Counts one data-block GET out when it finishes or is dropped.
struct DataGetGuard(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl Drop for DataGetGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl loonfs_test_support::stores::Interceptor for DataGetWatch {
    type Guard = Option<DataGetGuard>;

    async fn before(
        &self,
        context: &loonfs_test_support::stores::OperationContext<'_>,
    ) -> (loonfs_test_support::stores::Intercept, Self::Guard) {
        use loonfs_test_support::stores::{Intercept, OperationKind};
        use std::sync::atomic::Ordering;
        let data = match context.kind() {
            OperationKind::Get { range: Some(range) } => self
                .data_ends
                .get(context.key())
                .is_some_and(|data_end| range.end_exclusive <= *data_end),
            _ => false,
        };
        if !data {
            return (Intercept::Continue, None);
        }
        let current = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(current, Ordering::SeqCst);
        let guard = DataGetGuard(std::sync::Arc::clone(&self.in_flight));
        tokio::task::yield_now().await;
        (Intercept::Continue, Some(guard))
    }
}

/// Returns a family whose fork rewrote files spread over the inode ID range
/// after both namespaces folded their rows, a read context of the fork
/// through a snapshot of its head, and where each segment's data blocks end,
/// by the segment's object key. The files are created between commits of
/// many directories, so their rows are spread over the blocks of each
/// family.
async fn scattered_family() -> (
    Family,
    RuntimeReadContext,
    std::collections::BTreeMap<String, u64>,
) {
    use std::collections::BTreeMap;
    const COMMITS: usize = 8;
    const DIRECTORIES_PER_COMMIT: usize = 4_000;
    const FILES_PER_COMMIT: usize = 32;

    let family = Family::empty(None);
    family.main().create().await.expect("create main");
    let mut files = Vec::new();
    for commit in 0..COMMITS {
        let directories = (0..DIRECTORIES_PER_COMMIT)
            .map(|index| create_directory(&format!("/c{commit}/d{index}")))
            .collect();
        family
            .commit_all(&family.main, directories)
            .await
            .expect("create directories");
        let paths: Vec<String> = (0..FILES_PER_COMMIT)
            .map(|index| format!("/c{commit}/f{index}.txt"))
            .collect();
        family
            .main()
            .write_files_bytes(&paths, b"main")
            .await
            .expect("create files");
        files.extend(paths);
    }
    family.main().folded_manifest().await.expect("fold main");
    family.fork_main().await;
    family
        .fork()
        .write_files_bytes(&files, b"fork")
        .await
        .expect("rewrite in the fork");
    let fork_context = family
        .fork()
        .snapshot_read_context()
        .await
        .expect("read the fork through a snapshot");

    // Each segment's data blocks end where its filter and index blocks
    // start.
    let mut data_ends = BTreeMap::new();
    for namespace_id in [&family.main, &family.fork] {
        let manifest = loonfs_core::test_support::namespace_store(&family.store, namespace_id)
            .load_current_manifest()
            .await
            .expect("load the manifest");
        for segment in manifest.payload().runs.iter().flat_map(|run| &run.segments) {
            data_ends.insert(
                loonfs_objectstore::keys::metadata_segment_object_key(segment),
                segment.index_block.offset.min(segment.filter_block.offset),
            );
        }
    }
    (family, fork_context, data_ends)
}

/// The block cache of an engine whose merges load their inodes' blocks: the
/// test helpers' 64 MiB, whose eighth is each load's limit.
const LOADS: usize = 64 * 1024 * 1024;

/// The block cache of an engine whose merges don't load: one that keeps
/// nothing gives a load limit of zero, so each lookup fetches its own blocks.
const NO_LOADS: usize = 0;

/// Plans a merge of the family's fork, read through `fork_context`, on cold
/// block caches of `cache_bytes`, with the main namespace's engine reading
/// through `main_store` and the fork's through `fork_store`.
async fn plan_through<S: loonfs_objectstore::ObjectStore + 'static>(
    family: &Family,
    fork_context: &RuntimeReadContext,
    main_store: &S,
    fork_store: &S,
    cache_bytes: usize,
) -> loonfs_core::Result<MergePlan> {
    let engine = |store, namespace_id| {
        NamespaceWriterEngine::writer(
            loonfs_core::test_support::namespace_store_with_segment_cache_bytes(
                store,
                namespace_id,
                cache_bytes,
            ),
            family.writer.writer_id.clone(),
        )
    };
    engine(main_store, &family.main)
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &engine(fork_store, &family.fork),
            fork_context,
            &family.request("plan", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await
}

/// Checks that a merge of files spread over the inode ID range, planned on
/// cold caches, keeps several GETs of data blocks in flight while it
/// classifies the inodes, fetches no segment byte twice for one engine, and
/// sends few GETs of data blocks. With loads, this merge sends 8 to 10 GETs
/// of data blocks alone (not counting the GETs of whole segments), up to 3
/// at a time to each engine's store. Without loads, it sends 38, one at a
/// time, because the merge's lookups run one after another.
#[tokio::test]
async fn a_merge_loads_the_rows_of_its_inodes_together() {
    use loonfs_test_support::stores::RecordingStore;
    let (family, fork_context, data_ends) = scattered_family().await;
    let watched = || -> WatchedStore {
        WatchedStore::with_interceptor(
            RecordingStore::metadata_segments(
                LocalFsStore::new(family._directory.path()).expect("store"),
            ),
            DataGetWatch {
                data_ends: data_ends.clone(),
                in_flight: std::sync::Arc::default(),
                peak: std::sync::atomic::AtomicUsize::new(0),
            },
        )
    };
    let (main_store, fork_store) = (watched(), watched());
    let plan = plan_through(&family, &fork_context, &main_store, &fork_store, LOADS)
        .await
        .expect("plan");
    plan.into_candidate().expect("no conflict");

    let mut data_gets = 0;
    for store in [&main_store, &fork_store] {
        let peak = store
            .interceptor()
            .peak
            .load(std::sync::atomic::Ordering::SeqCst);
        assert!(peak > 1, "{peak} GETs of data blocks in flight at most");
        let mut gets = store.inner().take_gets();
        gets.sort();
        for pair in gets.windows(2) {
            let ((key, earlier), (next_key, later)) = (&pair[0], &pair[1]);
            let (Some(earlier), Some(later)) = (earlier, later) else {
                panic!("a whole-object read of {key}");
            };
            assert!(
                key != next_key || earlier.1 <= later.0,
                "{key} read twice: {earlier:?} and {later:?}"
            );
        }
        // The same GETs that the watch counts in flight: of data blocks
        // alone.
        data_gets += gets
            .iter()
            .filter(|(key, range)| {
                let end = range.expect("a ranged read").1;
                data_ends.get(key).is_some_and(|data_end| end <= *data_end)
            })
            .count();
    }
    assert!(data_gets <= 16, "{data_gets} GETs of data blocks");
}

/// Plans a merge of the family's fork, read through `fork_context`, on cold
/// block caches of `cache_bytes`, through a store for each engine that
/// `wrap` builds from a store over the family's directory and the object
/// keys of the namespaces' segments of binding rows, and returns the plan's
/// result with the main and fork stores.
async fn plan_with_binding_reads<S: loonfs_objectstore::ObjectStore + 'static>(
    family: &Family,
    fork_context: &RuntimeReadContext,
    cache_bytes: usize,
    wrap: impl Fn(LocalFsStore, std::collections::BTreeSet<String>) -> S,
) -> (loonfs_core::Result<MergePlan>, S, S) {
    use loonfs_types::format::manifest::MetadataRowFamily;

    let mut binding_segments = std::collections::BTreeSet::new();
    for namespace_id in [&family.main, &family.fork] {
        let manifest = loonfs_core::test_support::namespace_store(&family.store, namespace_id)
            .load_current_manifest()
            .await
            .expect("load the manifest");
        binding_segments.extend(
            manifest
                .payload()
                .runs
                .iter()
                .flat_map(|run| &run.segments)
                .filter(|segment| segment.family == MetadataRowFamily::DirentryBindingsByChild)
                .map(loonfs_objectstore::keys::metadata_segment_object_key),
        );
    }
    assert!(
        binding_segments.len() > 1,
        "the namespaces have binding segments"
    );
    let store = || {
        wrap(
            LocalFsStore::new(family._directory.path()).expect("store"),
            binding_segments.clone(),
        )
    };
    let (main_store, fork_store) = (store(), store());
    let engine = |store, namespace_id| {
        NamespaceWriterEngine::writer(
            loonfs_core::test_support::namespace_store_with_segment_cache_bytes(
                store,
                namespace_id,
                cache_bytes,
            ),
            family.writer.writer_id.clone(),
        )
    };
    let plan = engine(&main_store, &family.main)
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &engine(&fork_store, &family.fork),
            fork_context,
            &family.request("plan", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await;
    (plan, main_store, fork_store)
}

/// Returns the family of [`Family::new`] after the fork rewrote
/// `/docs/a.txt` and created `/docs/new.txt`, with both namespaces' rows
/// folded into segments, and a read context of the fork through a snapshot
/// of its head.
async fn folded_family_with_a_change() -> (Family, RuntimeReadContext) {
    let family = Family::new().await;
    family.main().folded_manifest().await.expect("fold main");
    family
        .fork()
        .write_files_bytes(
            &["/docs/a.txt".to_owned(), "/docs/new.txt".to_owned()],
            b"fork",
        )
        .await
        .expect("write in the fork");
    let fork_context = family
        .fork()
        .snapshot_read_context()
        .await
        .expect("read the fork through a snapshot");
    (family, fork_context)
}

/// The GETs that a [`FailFirstGet`] fails.
#[derive(Debug)]
enum FailedGets {
    /// Every GET of these segments, by object key.
    Segments(std::collections::BTreeSet<String>),
    /// The ranged GETs of segments' data blocks alone (not of a whole
    /// segment, a filter, or an index), by where each segment's data blocks
    /// end.
    DataBlocks(std::collections::BTreeMap<String, u64>),
}

/// Fails the first GET that `gets` selects with a transport error, which a
/// merge returns as `server_error`, and records it. The stores of a plan's
/// two engines share `failed`, so the plan's first selected GET fails, in
/// either engine. With `fail_later`, the store also fails each later
/// selected GET of the same segment that overlaps the failed GET's range
/// with a permission error, as if those bytes couldn't be read at all.
///
/// A merge loads the blocks of its inodes' rows before its lookups read
/// them, a load stops at its first failed GET, and a lookup doesn't retry a
/// failed read. So when a merge with loads plans what it plans without the
/// failure, the failed GET came from a load, and the lookups read the bytes
/// again. Without loads, the first GET comes from a lookup, so the same
/// failure fails the merge with `server_error`.
#[derive(Debug)]
struct FailFirstGet {
    gets: FailedGets,
    fail_later: bool,
    /// The failed GET's segment object key and stored byte range.
    failed: std::sync::Arc<std::sync::Mutex<Option<(String, u64, u64)>>>,
}

#[async_trait::async_trait]
impl loonfs_test_support::stores::Interceptor for FailFirstGet {
    type Guard = ();

    async fn before(
        &self,
        context: &loonfs_test_support::stores::OperationContext<'_>,
    ) -> (loonfs_test_support::stores::Intercept, Self::Guard) {
        use loonfs_test_support::stores::{Intercept, OperationKind};
        let key = context.key();
        let OperationKind::Get { range } = context.kind() else {
            return (Intercept::Continue, ());
        };
        let range = range.map_or((0, u64::MAX), |range| {
            (range.start_inclusive, range.end_exclusive)
        });
        let selected = match &self.gets {
            FailedGets::Segments(keys) => keys.contains(key),
            FailedGets::DataBlocks(data_ends) => {
                range.1 != u64::MAX
                    && data_ends
                        .get(key)
                        .is_some_and(|data_end| range.1 <= *data_end)
            }
        };
        if !selected {
            return (Intercept::Continue, ());
        }
        let mut failed = self.failed.lock().expect("the failed GET");
        let Some((failed_key, start, end)) = failed.as_ref() else {
            *failed = Some((key.to_owned(), range.0, range.1));
            let error = loonfs_objectstore::ObjectStoreError::transport(key, "injected failure");
            return (Intercept::FailBefore(error), ());
        };
        if self.fail_later && failed_key == key && range.0 < *end && *start < range.1 {
            let error = loonfs_objectstore::ObjectStoreError::PermissionDenied {
                object_key: key.to_owned(),
                message: "injected later failure".to_owned(),
            };
            return (Intercept::FailBefore(error), ());
        }
        (Intercept::Continue, ())
    }
}

/// Returns a function that wraps a store in a [`FailFirstGet`] of the GETs
/// that `gets` builds from the namespaces' binding segments, sharing one
/// failed GET across the stores that it wraps, and that failed GET.
#[allow(clippy::type_complexity, reason = "a closure and the state it shares")]
fn fail_first_get(
    gets: impl Fn(std::collections::BTreeSet<String>) -> FailedGets,
    fail_later: bool,
) -> (
    impl Fn(
        LocalFsStore,
        std::collections::BTreeSet<String>,
    ) -> loonfs_test_support::stores::InterceptStore<LocalFsStore, FailFirstGet>,
    std::sync::Arc<std::sync::Mutex<Option<(String, u64, u64)>>>,
) {
    let failed = std::sync::Arc::<std::sync::Mutex<_>>::default();
    let shared = std::sync::Arc::clone(&failed);
    let wrap = move |store, keys| {
        loonfs_test_support::stores::InterceptStore::with_interceptor(
            store,
            FailFirstGet {
                gets: gets(keys),
                fail_later,
                failed: std::sync::Arc::clone(&shared),
            },
        )
    };
    (wrap, failed)
}

/// Checks that when a merge's first GET of a segment of binding rows fails,
/// a merge with loads plans what it plans without the failure, because the
/// GET is a load's and the lookups read the segment again, and that a merge
/// without loads fails, because the GET is a lookup's.
#[tokio::test]
async fn a_merge_plan_is_the_same_when_the_reads_of_its_load_fail() {
    use loonfs_core::test_support::merge_commit_parts;

    let (family, fork_context) = folded_family_with_a_change().await;
    let (expected, _, _) =
        plan_with_binding_reads(&family, &fork_context, LOADS, |store, _| store).await;
    let (wrap, failed) = fail_first_get(FailedGets::Segments, false);
    let (plan, _, _) = plan_with_binding_reads(&family, &fork_context, LOADS, wrap).await;
    assert!(failed.lock().expect("failed").is_some(), "no GET failed");
    let (plan, expected) = (plan.expect("plan"), expected.expect("plan"));
    assert_eq!(plan.record(), expected.record());
    assert_eq!(
        merge_commit_parts(&plan.into_candidate().expect("no conflict")),
        merge_commit_parts(&expected.into_candidate().expect("no conflict"))
    );

    let (wrap, _) = fail_first_get(FailedGets::Segments, false);
    let (plan, _, _) = plan_with_binding_reads(&family, &fork_context, NO_LOADS, wrap).await;
    let error = plan.expect_err("a lookup's GET fails");
    assert_eq!(error.code(), ErrorCode::ServerError, "{error}");
}

/// Checks that when a merge's first GET of a segment of binding rows fails,
/// a load's, and every later GET of the same bytes fails too, the merge
/// returns the error of its lookup's later GET.
#[tokio::test]
async fn a_merge_returns_the_error_of_a_lookups_failed_read() {
    let (family, fork_context) = folded_family_with_a_change().await;
    let (wrap, failed) = fail_first_get(FailedGets::Segments, true);
    let (plan, _, _) = plan_with_binding_reads(&family, &fork_context, LOADS, wrap).await;
    let error = plan.expect_err("a lookup's read fails");
    assert_eq!(error.code(), ErrorCode::StoragePermissionDenied, "{error}");
    assert!(failed.lock().expect("failed").is_some(), "no GET failed");
}

/// Checks that when a merge's first GET of segments' data blocks fails, a
/// merge with loads plans what it plans without the failure, because the
/// GET is a load's and the lookups fetch the blocks themselves, and that a
/// merge without loads fails, because the GET is a lookup's. When a lookup
/// can't read the bytes of the failed GET either, the merge with loads
/// returns the lookup's error.
#[tokio::test]
async fn a_failed_fetch_of_a_load_changes_nothing_unless_a_lookup_fails_too() {
    use loonfs_core::test_support::merge_commit_parts;

    let (family, fork_context, data_ends) = scattered_family().await;
    let store = || LocalFsStore::new(family._directory.path()).expect("store");
    let expected = plan_through(&family, &fork_context, &store(), &store(), LOADS)
        .await
        .expect("plan");
    let plan = |fail_later, cache_bytes| {
        let (family, fork_context, data_ends) = (&family, &fork_context, &data_ends);
        async move {
            let (wrap, failed) =
                fail_first_get(|_| FailedGets::DataBlocks(data_ends.clone()), fail_later);
            let keys = std::collections::BTreeSet::new;
            let (main_store, fork_store) = (wrap(store(), keys()), wrap(store(), keys()));
            let plan =
                plan_through(family, fork_context, &main_store, &fork_store, cache_bytes).await;
            assert!(failed.lock().expect("failed").is_some(), "no GET failed");
            plan
        }
    };

    let planned = plan(false, LOADS).await.expect("plan");
    assert_eq!(planned.record(), expected.record());
    assert_eq!(
        merge_commit_parts(&planned.into_candidate().expect("no conflict")),
        merge_commit_parts(&expected.into_candidate().expect("no conflict"))
    );
    let error = plan(false, NO_LOADS)
        .await
        .expect_err("a lookup's GET fails");
    assert_eq!(error.code(), ErrorCode::ServerError, "{error}");
    let error = plan(true, LOADS).await.expect_err("a lookup's read fails");
    assert_eq!(error.code(), ErrorCode::StoragePermissionDenied, "{error}");
}

/// Checks the documented rule that a merge reports the errors of the blocks
/// that its lookups need, and not of a block that a cold lookup would fetch
/// with its first block without needing it.
///
/// The fork writes `/big.txt` 12,000 times and then creates `/after.txt`,
/// and the merge ends before `/after.txt`, below the fork's folded head. So
/// the merge looks up the newest revision of `/big.txt` at the range's end
/// as a key range over the revision rows, which sort newest first, and the
/// first page of 16 rows comes from the first block of the rows. The rows
/// take several blocks of one segment too large to fetch whole, and the
/// second block is damaged. Without loads (a block cache that keeps
/// nothing), the cold lookup fetches both blocks in one GET and fails on the
/// second, so the merge fails with `namespace_corrupt`. With loads, the load
/// fetches the same two blocks, inserts the first into the block cache, and
/// drops the error of the second. The lookup then starts from the cached
/// block, ends its refill at the first block that the cache doesn't have,
/// and fills its page from the cached block, so the merge succeeds with the
/// plan that it makes before the damage. A scan with the first block in the
/// cache does the same without a load (see the segment test
/// `a_damaged_block_after_a_cached_block_fails_only_a_cold_scan`).
#[tokio::test]
async fn a_merge_with_loads_reports_only_the_damaged_blocks_that_its_lookups_need() {
    use loonfs_core::test_support::merge_commit_parts;
    use loonfs_objectstore::ObjectStore;
    use loonfs_types::format::manifest::{MetadataRow, MetadataRowFamily};
    use loonfs_types::format::segment_blocks::{decode_data_block, decode_index_block};
    const REVISIONS: usize = 12_000;
    const PER_COMMIT: usize = 500;

    let family = Family::new().await;
    family.main().folded_manifest().await.expect("fold main");
    let fork = family.fork();
    let mut through_seq = CommitSeq(0);
    for _ in 0..REVISIONS / PER_COMMIT {
        through_seq = fork
            .write_files_bytes(&vec!["/big.txt".to_owned(); PER_COMMIT], b"big")
            .await
            .expect("rewrite the file")
            .committed_seq;
    }
    fork.write_file_bytes("/after.txt", b"after", None)
        .await
        .expect("write after the range");
    let fork_context = fork
        .snapshot_read_context()
        .await
        .expect("read the fork through a snapshot");
    let big = family.inode(&family.fork, "/big.txt").await;

    // The fork's segment of revision rows, which is too large to fetch whole.
    let manifest = loonfs_core::test_support::namespace_store(&family.store, &family.fork)
        .load_current_manifest()
        .await
        .expect("load the manifest");
    let segments: Vec<_> = manifest
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| {
            segment.family == MetadataRowFamily::FileRevisions
                && segment.index_block.offset.min(segment.filter_block.offset) > 256 * 1024
        })
        .collect();
    let [segment] = segments[..] else {
        panic!("{} large segments of revision rows", segments.len());
    };
    let key = loonfs_objectstore::keys::metadata_segment_object_key(segment);
    let section = |bytes: &[u8], handle: &loonfs_types::format::segment_blocks::BlockHandle| {
        let start = usize::try_from(handle.offset).expect("offset");
        bytes[start..start + handle.stored_bytes as usize].to_vec()
    };
    let mut bytes = family
        .store
        .get(&key, None)
        .await
        .expect("read the segment")
        .expect("the segment")
        .to_vec();
    let index = decode_index_block(&section(&bytes, &segment.index_block), &segment.index_block)
        .expect("index");
    assert!(index.len() > 2, "{} blocks", index.len());
    let first = decode_data_block(&section(&bytes, &index[0].block), &index[0].block)
        .expect("the first block");
    let rows_of_big = first
        .rows
        .iter()
        .filter(
            |row| matches!(row, MetadataRow::FileRevision(revision) if revision.inode_id == big),
        )
        .count();
    assert!(
        rows_of_big >= 16,
        "{rows_of_big} rows of the file in the first block"
    );
    assert!(
        index[1].block.offset + u64::from(index[1].block.stored_bytes) - index[0].block.offset
            <= 1024 * 1024,
        "a cold lookup fetches the first two blocks in one GET"
    );
    let plan = |cache_bytes: usize| {
        let (family, fork_context) = (&family, &fork_context);
        async move {
            let engine = |namespace_id| {
                NamespaceWriterEngine::writer(
                    loonfs_core::test_support::namespace_store_with_segment_cache_bytes(
                        &family.store,
                        namespace_id,
                        cache_bytes,
                    ),
                    family.writer.writer_id.clone(),
                )
            };
            engine(&family.main)
                .plan_merge(
                    &read_context(&family.store, &family.main).await,
                    &engine(&family.fork),
                    fork_context,
                    &family.request("plan", Some(through_seq)),
                    family.writer.now_ms,
                    family.allowance.clone(),
                )
                .await
        }
    };
    let expected = plan(64 * 1024 * 1024)
        .await
        .expect("plan before the damage")
        .into_candidate()
        .expect("no conflict");
    bytes[usize::try_from(index[1].block.offset).expect("offset")] ^= 1;
    loonfs_test_support::stores::replace_object(&family.store, &key, bytes.into())
        .await
        .expect("damage the second block");

    let error = plan(0)
        .await
        .expect_err("the cold lookup decodes the damaged block");
    assert_eq!(error.code(), ErrorCode::NamespaceCorrupt, "{error}");
    let candidate = plan(64 * 1024 * 1024)
        .await
        .expect("the lookup reads the cached first block alone")
        .into_candidate()
        .expect("no conflict");
    assert_eq!(
        merge_commit_parts(&candidate),
        merge_commit_parts(&expected)
    );
}

/// Returns a family shaped like the lab's clean merge at a fifth of its
/// size, a read context of the fork through a snapshot of its head, and, by
/// each segment's object key, whether the segment has child binding rows and
/// where its data blocks end. `main` has 20,000 files, 100 to a directory,
/// written 1,000 to a commit, which create their directories as they go, and
/// folds after every 5,000 files, so each fold's segment of child binding
/// rows is too large to fetch whole. The fork rewrites the first file of each
/// even directory and creates a file in each odd one, in one commit, which
/// the snapshot folds, as a merge's snapshot of its fork does.
///
/// A directory's binding row is next to its first file's, so the even
/// directories' rows are in blocks that the rewritten files' rows load. The
/// odd directories' rows are in blocks between those.
async fn directories_family() -> (
    Family,
    RuntimeReadContext,
    std::collections::BTreeMap<String, (bool, u64)>,
) {
    const FILES: usize = 20_000;
    const PER_DIRECTORY: usize = 100;
    const PER_FOLD: usize = 5_000;
    let family = Family::empty(None);
    family.main().create().await.expect("create main");
    let path = |index: usize| {
        format!(
            "/d{:03}/f{:03}.txt",
            index / PER_DIRECTORY,
            index % PER_DIRECTORY
        )
    };
    for start in (0..FILES).step_by(1_000) {
        let paths: Vec<String> = (start..start + 1_000).map(path).collect();
        family
            .main()
            .write_files_bytes(&paths, b"main")
            .await
            .expect("write files");
        if (start + 1_000) % PER_FOLD == 0 {
            family.main().folded_manifest().await.expect("fold main");
        }
    }
    family.fork_main().await;
    let changed: Vec<String> = (0..FILES / PER_DIRECTORY)
        .map(|directory| {
            if directory % 2 == 0 {
                path(directory * PER_DIRECTORY)
            } else {
                format!("/d{directory:03}/new.txt")
            }
        })
        .collect();
    family
        .fork()
        .write_files_bytes(&changed, b"fork")
        .await
        .expect("write in the fork");
    let fork_context = family
        .fork()
        .snapshot_read_context()
        .await
        .expect("read the fork through a snapshot");
    let mut data_ends = std::collections::BTreeMap::new();
    for namespace_id in [&family.main, &family.fork] {
        let manifest = loonfs_core::test_support::namespace_store(&family.store, namespace_id)
            .load_current_manifest()
            .await
            .expect("load the manifest");
        for segment in manifest.payload().runs.iter().flat_map(|run| &run.segments) {
            data_ends.insert(
                loonfs_objectstore::keys::metadata_segment_object_key(segment),
                (
                    segment.family
                        == loonfs_types::format::manifest::MetadataRowFamily::DirentryBindingsByChild,
                    segment.index_block.offset.min(segment.filter_block.offset),
                ),
            );
        }
    }
    (family, fork_context, data_ends)
}

/// Checks that a cold merge loads the rows of its inodes' ancestors with
/// their own rows, so the lookups of the ancestors that the merge's state
/// reads make find their blocks in the cache.
///
/// The merge reads the fork's 200 changed files and, on the way up, their
/// 200 directories. A lookup of an odd directory's binding row would fetch
/// the directory's block alone, because the blocks around it are cached. So
/// with the loads of the files' rows but without the ancestors' loads, the
/// merge sends 216 GETs of the child binding segments' data blocks (224 of
/// data blocks alone in all), up to 27 in one segment, and without any
/// loads it sends 416 (616 in all), up to 52 in one segment. With the
/// ancestors' loads, it sends 16 (24 to 26 in all), at most two in any
/// segment. The count depends on the fixture, not on timing: the inode IDs
/// are random, so the segments' sizes and filters differ between fixtures,
/// and a filter that admits a key that its segment doesn't hold makes a load
/// fetch a block there. So the test checks the GETs of each segment, and
/// allows twice the count for the child binding segments together. The
/// engines have the runtime's default block cache of 256 MiB, so each load's
/// limit is the 32 MiB that it is in a runtime.
#[tokio::test]
async fn a_merge_loads_the_rows_of_its_inodes_ancestors_too() {
    use loonfs_test_support::stores::RecordingStore;
    const RUNTIME_SEGMENT_CACHE_BYTES: usize = 256 * 1024 * 1024;
    let (family, fork_context, data_ends) = directories_family().await;
    let store = || {
        RecordingStore::metadata_segments(
            LocalFsStore::new(family._directory.path()).expect("store"),
        )
    };
    let (main_store, fork_store) = (store(), store());
    let engine = |store, namespace_id| {
        NamespaceWriterEngine::writer(
            loonfs_core::test_support::namespace_store_with_segment_cache_bytes(
                store,
                namespace_id,
                RUNTIME_SEGMENT_CACHE_BYTES,
            ),
            family.writer.writer_id.clone(),
        )
    };
    engine(&main_store, &family.main)
        .plan_merge(
            &read_context(&family.store, &family.main).await,
            &engine(&fork_store, &family.fork),
            &fork_context,
            &family.request("plan", None),
            family.writer.now_ms,
            family.allowance.clone(),
        )
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    // The GETs of data blocks alone in each segment, by store, and whether
    // the segment holds child bindings.
    let mut data_gets: std::collections::BTreeMap<(usize, String), (bool, usize)> =
        std::collections::BTreeMap::new();
    for (side, store) in [&main_store, &fork_store].into_iter().enumerate() {
        for (key, range) in store.take_gets() {
            let Some(&(bindings, data_end)) = data_ends.get(&key) else {
                continue;
            };
            if range.is_some_and(|range| range.1 <= data_end) {
                data_gets.entry((side, key)).or_insert((bindings, 0)).1 += 1;
            }
        }
    }
    assert!(
        data_gets.values().any(|(bindings, _)| *bindings),
        "the loads fetched the child binding segments' blocks"
    );
    for ((_, key), (_, gets)) in &data_gets {
        assert!(*gets <= 2, "{gets} GETs of data blocks of {key}");
    }
    let binding_gets: usize = data_gets
        .values()
        .filter(|(bindings, _)| *bindings)
        .map(|(_, gets)| gets)
        .sum();
    assert!(
        binding_gets <= 32,
        "{binding_gets} GETs of the child binding segments' data blocks"
    );
}

/// The paths that [`changed_family`]'s merge changes in `main`.
const CHANGED_PATHS: [&str; 5] = [
    "/docs/new.txt",
    "/docs/a.txt",
    "/old/x.txt",
    "/p/q/f.txt",
    "/docs/f.txt",
];

/// Returns a family whose fork creates `/docs/new.txt`, replaces
/// `/docs/a.txt`, deletes `/old/x.txt`, and moves `/p/q/f.txt` to
/// `/docs/f.txt` after it deletes the `/docs/f.txt` of `main`, with `main`'s
/// rows folded into its manifest's segments. Before the fork, `main` has a
/// root access row, and an attribute on each file that the merge changes,
/// so its manifest has segments of those families too, and it deletes
/// `/docs` and restores it, so each path through `/docs` has a tombstone row
/// to read. The move's name has a binding in `main` to read.
async fn changed_family() -> Family {
    let family = Family::empty(None);
    family.main().create().await.expect("create main");
    for path in [
        "/docs/a.txt",
        "/docs/b.txt",
        "/docs/f.txt",
        "/old/x.txt",
        "/p/q/f.txt",
    ] {
        family
            .main()
            .write_file_bytes(path, path.as_bytes(), None)
            .await
            .expect("seed");
    }
    for path in ["/docs/a.txt", "/old/x.txt", "/p/q/f.txt"] {
        family.set_attribute(family.main(), path, "seed").await;
    }
    family
        .main()
        .set_root_access(grants(&[("prn_team", &[AccessRight::Read])]))
        .await
        .expect("set the root access row");
    let docs = family.inode(&family.main, "/docs").await;
    let deleted = family
        .main()
        .delete_path("/docs", None)
        .await
        .expect("delete /docs");
    family
        .main()
        .submit_operation(
            CommitId::generate(),
            restore_deleted(docs, &deleted),
            Vec::new(),
        )
        .await
        .expect("restore /docs");
    family.fork_main().await;
    let fork = family.fork();
    fork.write_file_bytes("/docs/new.txt", b"new", None)
        .await
        .expect("create");
    fork.write_file_bytes("/docs/a.txt", b"replaced", None)
        .await
        .expect("replace");
    fork.delete_path("/old/x.txt", None).await.expect("delete");
    fork.delete_path("/docs/f.txt", None)
        .await
        .expect("free the name");
    fork.move_path("/p/q/f.txt", "/docs/f.txt", None)
        .await
        .expect("move");
    family.main().folded_manifest().await.expect("fold main");
    family
}

/// Returns the merge's commit's event kinds, and the bytes of each of
/// [`CHANGED_PATHS`] in `main` after it, or `None` for a path with no
/// entry.
async fn merged(family: &Family, commit: &Commit) -> (Vec<&'static str>, Vec<Option<Vec<u8>>>) {
    let kinds = commit
        .events
        .iter()
        .map(crate::common::event_kind)
        .collect();
    let mut bytes = Vec::new();
    for path in CHANGED_PATHS {
        bytes.push(family.main_bytes(path).await);
    }
    (kinds, bytes)
}

/// A writer session over `main` whose block cache is empty, over a store
/// that records its segment reads.
type RecordedWriter = NamespaceCommitEngine<Arc<RecordingStore<LocalFsStore>>>;

/// Opens a writer session over `main` and claims the namespace, as the
/// runtime opens its writer session before a merge plans. The claim
/// publishes a manifest, which the plan then reads.
async fn recorded_writer(family: &Family) -> (Arc<RecordingStore<LocalFsStore>>, RecordedWriter) {
    let store = Arc::new(RecordingStore::metadata_segments(
        LocalFsStore::new(family._directory.path()).expect("store"),
    ));
    let mut writer = NamespaceCommitEngine::new(
        loonfs_core::test_support::namespace_store(Arc::clone(&store), &family.main),
        family.writer.writer_id.clone(),
    );
    writer.claim_alone().await.expect("claim main");
    (store, writer)
}

/// Publishes `candidate` through `writer`, and returns the commit and the
/// number of segment GETs of each family of `main`'s current manifest that
/// the publication sent.
async fn publish_counting_reads(
    family: &Family,
    (store, writer): &mut (Arc<RecordingStore<LocalFsStore>>, RecordedWriter),
    candidate: CommitCandidate,
) -> (Commit, BTreeMap<MetadataRowFamily, usize>) {
    let families: HashMap<String, MetadataRowFamily> =
        loonfs_core::test_support::namespace_store(store.as_ref(), &family.main)
            .load_current_manifest()
            .await
            .expect("manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .map(|segment| {
                (
                    loonfs_objectstore::keys::metadata_segment_object_key(segment),
                    segment.family,
                )
            })
            .collect();
    store.reset();
    let commit = writer
        .publish_batch_alone(vec![candidate], &family.writer.clock())
        .await
        .results
        .remove(0)
        .expect("the merge commits")
        .into_commit();
    let mut reads = BTreeMap::new();
    for key in store.take_get_keys() {
        let family = families
            .get(&key)
            .unwrap_or_else(|| panic!("a segment of another manifest: {key}"));
        *reads.entry(*family).or_insert(0) += 1;
    }
    (commit, reads)
}

/// The families of the rows that a merge's plan keeps for the writer.
const KEPT_FAMILIES: [MetadataRowFamily; 5] = [
    MetadataRowFamily::Inodes,
    MetadataRowFamily::DirentryBindings,
    MetadataRowFamily::DirentryBindingsByChild,
    MetadataRowFamily::Tombstones,
    MetadataRowFamily::FileRevisions,
];

/// Checks that the writer plans a merge that creates, replaces, deletes, and
/// moves files from the rows that the merge's plan kept, so on an empty
/// block cache it sends no segment read of the inode, both binding, the
/// tombstone, or the revision family. It still reads the commit receipts,
/// for the merge's commit ID, and the merge index, for the merge's range,
/// which need the writer's own state. The same merge without its rows reads
/// those families, and commits the same change.
#[tokio::test]
async fn the_writer_plans_a_merge_from_the_rows_that_its_plan_kept() {
    let family = changed_family().await;
    let mut writer = recorded_writer(&family).await;
    let candidate = family
        .plan(None)
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    assert!(candidate.loaded_rows().bytes() > 0);
    let (commit, reads) = publish_counting_reads(&family, &mut writer, candidate).await;
    assert!(
        reads.keys().all(|family| matches!(
            family,
            MetadataRowFamily::CommitReceipts | MetadataRowFamily::Merges
        )),
        "{reads:?}"
    );

    let without_rows = changed_family().await;
    let mut writer = recorded_writer(&without_rows).await;
    let candidate = without_rows
        .plan(None)
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    candidate.loaded_rows().clear();
    let (commit_without_rows, reads_without_rows) =
        publish_counting_reads(&without_rows, &mut writer, candidate).await;
    assert!(
        KEPT_FAMILIES
            .iter()
            .all(|kept| reads_without_rows.contains_key(kept)),
        "{reads_without_rows:?}"
    );
    assert_eq!(
        merged(&family, &commit).await,
        merged(&without_rows, &commit_without_rows).await
    );
}

/// Checks that a merge whose allowance has room for its estimate and not
/// for its rows commits without rows, and commits the same change as with
/// them. The allowance is one byte below the largest growth of the merge's
/// reservation, which is a growth to an estimate plus the rows, so every
/// estimate fits and those rows don't.
#[tokio::test]
async fn a_merge_without_room_for_its_rows_commits_without_them() {
    let mut family = changed_family().await;
    let recorded = Arc::new(RecordedReservation::default());
    family.allowance = recorded.allowance(PEAK_PER_PLANNED_BYTE);
    family.plan(None).await.expect("plan");
    let largest = *recorded
        .0
        .lock()
        .expect("growths lock")
        .iter()
        .max()
        .expect("a growth");
    family.allowance = MergeAllowance::unshared(
        std::num::NonZeroUsize::new(largest - 1).expect("nonzero"),
        PEAK_PER_PLANNED_BYTE,
    );
    let candidate = family
        .plan(None)
        .await
        .expect("the estimate fits")
        .into_candidate()
        .expect("no conflict");
    assert_eq!(candidate.loaded_rows().bytes(), 0);
    let commit = family
        .main()
        .publish_candidates(vec![candidate])
        .await
        .pop()
        .expect("one result")
        .expect("the merge commits");

    let with_rows = changed_family().await;
    let commit_with_rows = with_rows.merge("plan", None).await.expect("merge");
    assert_eq!(
        merged(&family, &commit).await,
        merged(&with_rows, &commit_with_rows).await
    );
}

/// Checks that when the allowance has room, a merge's reservation covers
/// its estimate and its rows: the plan's last report grows the reservation
/// to its estimate, and then to that estimate plus the weight of the rows
/// that the merge's commit includes.
#[tokio::test]
async fn a_merges_reservation_covers_its_estimate_and_its_rows() {
    let mut family = changed_family().await;
    let recorded = Arc::new(RecordedReservation::default());
    family.allowance = recorded.allowance(PEAK_PER_PLANNED_BYTE);
    let candidate = family
        .plan(None)
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    let rows = candidate.loaded_rows().bytes();
    assert!(rows > 0);
    let growths = recorded.0.lock().expect("growths lock").clone();
    let [.., estimate, with_rows] = growths[..] else {
        panic!("two growths: {growths:?}");
    };
    assert_eq!(with_rows, estimate + rows);
}

/// Admits every growth of a merge's reservation except the first that adds
/// more than nothing and less than 1 MiB to the growth before it, and
/// records each growth and the position of the refused one. With a peak
/// factor of 100,000, the plan's estimates change by more than that, so the
/// refused growth is the plan's first growth by its rows.
#[derive(Default)]
struct RefusesFirstRows(std::sync::Mutex<(Vec<usize>, Option<usize>)>);

impl MergeReservation for RefusesFirstRows {
    fn grow(&self, bytes: usize) -> bool {
        let mut state = self.0.lock().expect("growths lock");
        let refused = state.1.is_none()
            && state
                .0
                .last()
                .is_some_and(|previous| (1..1024 * 1024).contains(&bytes.wrapping_sub(*previous)));
        if refused {
            state.1 = Some(state.0.len());
        }
        state.0.push(bytes);
        !refused
    }
}

/// Checks that a merge whose reservation refuses an early growth by its
/// rows, and has room for every later growth, keeps its rows closed: the
/// plan grows its reservation after the refusal, by its estimate alone, and
/// its commit has no rows. The fork replaces 200 files of `main`, and with
/// room for each growth, the same merge keeps more than the 64 KiB that
/// bounds an ordinary request's rows.
#[tokio::test]
async fn a_merge_whose_reservation_refuses_its_rows_once_keeps_them_closed() {
    const FILES: usize = 200;
    const PEAK: usize = 100_000;
    let mut family = Family::empty(None);
    family.main().create().await.expect("create main");
    let paths: Vec<_> = (0..FILES).map(|index| format!("/f-{index:03}")).collect();
    family
        .main()
        .write_files_bytes(&paths, b"a file")
        .await
        .expect("files");
    family.fork_main().await;
    family
        .fork()
        .write_files_bytes(&paths, b"replaced")
        .await
        .expect("replace the files");
    family.main().folded_manifest().await.expect("fold main");
    family.allowance = Arc::new(RecordedReservation::default()).allowance(PEAK);
    let with_room = family
        .plan(None)
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    assert!(with_room.loaded_rows().bytes() > 64 * 1024);

    let refusing = Arc::new(RefusesFirstRows::default());
    family.allowance = MergeAllowance {
        max_bytes: std::num::NonZeroUsize::MAX,
        peak_per_planned_byte: PEAK,
        reservation: Arc::clone(&refusing) as Arc<dyn MergeReservation>,
    };
    let candidate = family
        .plan(None)
        .await
        .unwrap_or_else(|error| panic!("{error:?}: {:?}", refusing.0.lock().expect("lock")))
        .into_candidate()
        .expect("no conflict");
    assert_eq!(candidate.loaded_rows().bytes(), 0);
    let (growths, refused_at) = refusing.0.lock().expect("growths lock").clone();
    let refused_at = refused_at.expect("a refused growth by the rows");
    assert!(refused_at + 1 < growths.len(), "{growths:?}");
}

/// Checks that a merge whose rows are for a manifest that a fold replaced
/// between the plan and the publication isn't planned from them. Between
/// the two, `main` moves `/old/x.txt`, whose bindings the rows loaded, and
/// folds the move into a new manifest. The writer finds no answers in the
/// rows, reads the new manifest's segments, and refuses the merge's delete
/// of `/old/x.txt`, which expects the binding that the move replaced.
#[tokio::test]
async fn a_merge_planned_before_a_fold_reads_the_new_manifest() {
    let family = changed_family().await;
    let mut writer = recorded_writer(&family).await;
    let candidate = family
        .plan(None)
        .await
        .expect("plan")
        .into_candidate()
        .expect("no conflict");
    assert!(candidate.loaded_rows().bytes() > 0);
    let moved = CommitCandidate::new(CommitIntent::single(
        CommitId::generate(),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse("/old/x.txt").expect("source"),
            destination_path: AbsolutePath::parse("/old/moved.txt").expect("destination"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: loonfs_types::DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        },
    ));
    writer
        .1
        .publish_batch_alone(vec![moved], &family.writer.clock())
        .await
        .results
        .remove(0)
        .expect("move /old/x.txt in main");
    writer.1.fold().await.expect("fold main");
    let error = writer
        .1
        .publish_batch_alone(vec![candidate], &family.writer.clock())
        .await
        .results
        .remove(0)
        .expect_err("the delete's binding moved");
    assert_eq!(error.code(), ErrorCode::BindingVersionMismatch, "{error:?}");
}
