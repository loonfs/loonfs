//! Differential coverage for tombstone visibility versus root reachability:
//! after every mutation shape, each tracked inode's reported visibility, its
//! derived current path, and the forward resolution of that path must agree
//! with one hand-written expectation.

use crate::common::read_context;
use loonfs_core::content::prepare_stored_content;
use loonfs_core::publish::{CommitCandidate, CommitIntent, FilesystemOperation};
use loonfs_core::test_support::kept_inodes::compact_groups_without_false_positives;
use loonfs_core::test_support::{namespace_store, NamespaceFixture};
use loonfs_core::{
    CompactionUnitOutcome, CoreError, CreateNamespaceOptions, CurrentFile, ErrorCode,
    NamespaceWriterEngine, RuntimeReadContext,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::ManualClock;
use loonfs_types::options::StatOptions;
use loonfs_types::Commit;
use loonfs_types::ROOT_INODE_ID;
use loonfs_types::{
    AbsolutePath, CommitId, CommitSeq, DeleteDirectoryBehavior, DestinationBehavior, InodeId,
    MetadataFamilyGroup, NamespaceId, PageRequest, RevisionNo,
};
use std::sync::Arc;
use tempfile::{tempdir, TempDir};

struct VisibilityHarness {
    _temp_dir: TempDir,
    store: Arc<LocalFsStore>,
    clock: Arc<ManualClock>,
    fixture: NamespaceFixture<Arc<LocalFsStore>>,
    engine: NamespaceWriterEngine<Arc<LocalFsStore>>,
}

impl VisibilityHarness {
    async fn new(namespace: &str) -> Self {
        let temp_dir = tempdir().expect("tempdir");
        let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
        let namespace_id = NamespaceId::parse(namespace).expect("valid namespace id");
        let clock = Arc::new(ManualClock::new(1_000));
        let fixture = NamespaceFixture::writer(
            loonfs_core::NamespaceStore::new(
                Arc::clone(&store),
                namespace_id.clone(),
                std::sync::Arc::new(loonfs_core::cache::MetadataSegmentCache::unshared(0)),
                std::sync::Arc::new(loonfs_core::cache::HeadAndWalTailCache::unshared(0)),
                std::sync::Arc::new(loonfs_core::cache::ObjectCache::unshared(0, 0)),
                clock.clone(),
                loonfs_core::test_support::std_timer(),
                std::sync::Arc::new(loonfs_core::test_support::content_writes()),
                std::sync::Arc::new(loonfs_core::test_support::content_writes()),
                loonfs_core::MetadataRunPolicy::default(),
                loonfs_core::limits::DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES,
                loonfs_core::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
            ),
            loonfs_types::WriterId::parse("visibility-equivalence").expect("writer id"),
        );
        let engine = fixture.engine();
        engine
            .bootstrap_namespace(
                &loonfs_test_support::test_actor(),
                &CreateNamespaceOptions::default(),
            )
            .await
            .expect("bootstrap namespace");
        let results = fixture
            .publish_candidates(vec![CommitCandidate::new(CommitIntent::single(
                CommitId::parse("acquire-for-base").expect("commit id"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse("/").expect("root"),
                    parents: false,
                },
            ))])
            .await;
        results[0]
            .as_ref()
            .expect_err("creating the root directory should fail");
        fixture
            .folded_manifest()
            .await
            .expect("fold the acquisition fence into a base run");
        Self {
            _temp_dir: temp_dir,
            store,
            clock,
            fixture,
            engine,
        }
    }

    fn namespace_id(&self) -> &NamespaceId {
        self.engine.namespace_id()
    }

    async fn publish(&self, candidate: CommitCandidate) -> Result<Commit, CoreError> {
        let mut results = self.fixture.publish_candidates(vec![candidate]).await;
        assert_eq!(results.len(), 1, "one candidate must produce one result");
        results.pop().expect("one publish result")
    }

    /// Publishes one operation as its own single-operation request, the shape
    /// every scenario below drives except where it deliberately batches.
    async fn publish_operation(&self, operation: FilesystemOperation) -> Result<Commit, CoreError> {
        self.publish(CommitCandidate::new(CommitIntent::single(
            CommitId::generate(),
            loonfs_test_support::test_actor(),
            None,
            operation,
        )))
        .await
    }

    async fn create_directory(&self, path: &str) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse(path).expect("valid path"),
            parents: false,
        })
        .await
    }

    async fn put_file(
        &self,
        path: &str,
        bytes: &[u8],
        behavior: DestinationBehavior,
    ) -> Result<Commit, CoreError> {
        let stored = namespace_store(&self.store, self.namespace_id())
            .store_bytes_as_content(bytes)
            .await
            .expect("stage content");
        let content_ref = stored.content_ref().clone();
        let live_context = namespace_store(&self.store, self.namespace_id())
            .load_manifest_context()
            .await
            .expect("load the namespace's read context");
        let prepared = prepare_stored_content(&live_context, stored);
        self.publish(CommitCandidate::prepared(
            CommitIntent::single(
                CommitId::generate(),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::PutFile {
                    path: AbsolutePath::parse(path).expect("valid path"),
                    content: loonfs_types::FileContent::Ref(content_ref),
                    behavior,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            ),
            vec![prepared],
        ))
        .await
    }

    async fn delete(
        &self,
        path: &str,
        behavior: DeleteDirectoryBehavior,
    ) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::DeletePath {
            path: AbsolutePath::parse(path).expect("valid path"),
            behavior,
            expected_inode_id: None,
        })
        .await
    }

    async fn move_path(
        &self,
        source_path: &str,
        destination_path: &str,
    ) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::MovePath {
            source_path: AbsolutePath::parse(source_path).expect("valid source path"),
            destination_path: AbsolutePath::parse(destination_path)
                .expect("valid destination path"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        })
        .await
    }

    async fn copy_file(
        &self,
        source_path: &str,
        destination_path: &str,
    ) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::CopyPath {
            source_path: AbsolutePath::parse(source_path).expect("valid source path"),
            destination_path: AbsolutePath::parse(destination_path)
                .expect("valid destination path"),
            precondition: loonfs_types::DestinationPrecondition {
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        })
        .await
    }

    async fn restore_revision(
        &self,
        path: &str,
        source_revision_no: RevisionNo,
    ) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::RestoreRevision {
            path: AbsolutePath::parse(path).expect("valid path"),
            source_revision_no,
        })
        .await
    }

    async fn restore_deleted(
        &self,
        inode_id: InodeId,
        deletion_seq: CommitSeq,
        path: &str,
    ) -> Result<Commit, CoreError> {
        self.publish_operation(FilesystemOperation::RestoreDeleted {
            inode_id,
            deletion_seq,
            destination: loonfs_types::options::RestoreDeletedDestination::Path(
                AbsolutePath::parse(path).expect("valid path"),
            ),
        })
        .await
    }

    /// Publishes several operations as one commit, so later operations in the
    /// batch resolve against what the earlier ones would persist.
    async fn batched_commit(
        &self,
        operations: Vec<FilesystemOperation>,
    ) -> Result<Commit, CoreError> {
        self.publish(CommitCandidate::new(CommitIntent {
            preconditions: Vec::new(),
            commit_id: CommitId::generate(),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations,
        }))
        .await
    }

    async fn read_context(&self) -> RuntimeReadContext {
        read_context(&self.store, self.namespace_id()).await
    }

    /// The inode rows that the current manifest's segments store.
    async fn inode_rows(&self) -> u64 {
        namespace_store(&*self.store, self.namespace_id())
            .load_statistics()
            .await
            .expect("load the namespace's statistics")
            .inode_count
    }

    async fn inode_id(&self, path: &str) -> InodeId {
        let context = self.read_context().await;
        self.engine
            .resolve_path(path, StatOptions::default(), &context)
            .await
            .expect("resolve tracked path")
            .inode_id
    }

    async fn assert_path_missing(&self, path: &str) {
        let context = self.read_context().await;
        let error = self
            .engine
            .resolve_path(path, StatOptions::default(), &context)
            .await
            .expect_err("path should be hidden");
        assert_eq!(error.code(), ErrorCode::PathNotFound);
    }

    async fn assert_equivalence(
        &self,
        context: &RuntimeReadContext,
        stage: &str,
        expected: &[ExpectedInode<'_>],
    ) {
        let inode_ids: Vec<InodeId> = expected
            .iter()
            .map(|expectation| expectation.inode_id)
            .collect();
        let states = self
            .engine
            .stat_current_files_by_inode(&inode_ids, context)
            .await
            .expect("resolve current state for the tracked inodes");
        assert_eq!(
            states.len(),
            expected.len(),
            "{stage}: every requested inode must be answered"
        );

        for (expectation, state) in expected.iter().zip(states) {
            assert_eq!(
                state.inode_id, expectation.inode_id,
                "{stage}: answers must come back in request order"
            );
            // The two oracles meet here: an inode is reported visible
            // exactly when the tombstone rules admit it and its bindings
            // still reach the root, and the expectations below are written
            // by hand, so a disagreement between the two shows up as a
            // visible inode with no expected path or the reverse.
            let current_path = match state.file {
                CurrentFile::Visible { path, .. } => Some(path),
                CurrentFile::Hidden { .. } => None,
            };
            assert_eq!(
                current_path.is_some(),
                expectation.path.is_some(),
                "{stage}: inode {} visibility disagrees with its expected path",
                expectation.inode_id
            );
            assert_eq!(
                current_path.as_ref().map(AbsolutePath::as_str),
                expectation.path,
                "{stage}: inode {} derived an unexpected root path",
                expectation.inode_id
            );

            if let Some(path) = current_path {
                let resolved = self
                    .engine
                    .resolve_path(&path, StatOptions::default(), context)
                    .await
                    .expect("forward path resolution must confirm a root-reaching chain");
                assert_eq!(
                    resolved.inode_id, expectation.inode_id,
                    "{stage}: derived path resolved to a different inode"
                );
            }
        }
    }
}

#[derive(Clone, Copy)]
struct ExpectedInode<'a> {
    inode_id: InodeId,
    path: Option<&'a str>,
}

impl<'a> ExpectedInode<'a> {
    fn visible(inode_id: InodeId, path: &'a str) -> Self {
        Self {
            inode_id,
            path: Some(path),
        }
    }

    fn hidden(inode_id: InodeId) -> Self {
        Self {
            inode_id,
            path: None,
        }
    }
}

#[tokio::test]
async fn ordinary_mutations_preserve_visibility_equivalence() {
    let harness = VisibilityHarness::new("visibility-ordinary").await;
    harness
        .create_directory("/docs")
        .await
        .expect("create docs");
    harness
        .create_directory("/empty")
        .await
        .expect("create empty directory");
    harness
        .put_file(
            "/docs/original.txt",
            b"revision one",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create original file");
    harness
        .put_file(
            "/docs/original.txt",
            b"revision two",
            DestinationBehavior::Replace,
        )
        .await
        .expect("replace original file");
    harness
        .restore_revision("/docs/original.txt", RevisionNo(1))
        .await
        .expect("restore original revision");
    harness
        .copy_file("/docs/original.txt", "/docs/copy.txt")
        .await
        .expect("copy original file");

    let docs = harness.inode_id("/docs").await;
    let empty = harness.inode_id("/empty").await;
    let original = harness.inode_id("/docs/original.txt").await;
    let copy = harness.inode_id("/docs/copy.txt").await;
    let before_delete = harness.read_context().await;
    harness
        .assert_equivalence(
            &before_delete,
            "before non-recursive delete",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(docs, "/docs"),
                ExpectedInode::visible(empty, "/empty"),
                ExpectedInode::visible(original, "/docs/original.txt"),
                ExpectedInode::visible(copy, "/docs/copy.txt"),
            ],
        )
        .await;

    harness
        .delete("/empty", DeleteDirectoryBehavior::NonRecursive)
        .await
        .expect("delete empty directory non-recursively");
    let after_delete = harness.read_context().await;
    harness
        .assert_equivalence(
            &after_delete,
            "after non-recursive delete",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(docs, "/docs"),
                ExpectedInode::hidden(empty),
                ExpectedInode::visible(original, "/docs/original.txt"),
                ExpectedInode::visible(copy, "/docs/copy.txt"),
            ],
        )
        .await;
}

#[tokio::test]
async fn recursive_delete_covers_descendants_without_enumerating_them() {
    let harness = VisibilityHarness::new("visibility-recursive-delete").await;
    harness
        .put_file(
            "/tree/a/b/leaf.txt",
            b"leaf",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create deep leaf");
    harness
        .put_file(
            "/tree/sibling.txt",
            b"sibling",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create sibling");

    let tree = harness.inode_id("/tree").await;
    let a = harness.inode_id("/tree/a").await;
    let b = harness.inode_id("/tree/a/b").await;
    let leaf = harness.inode_id("/tree/a/b/leaf.txt").await;
    let sibling = harness.inode_id("/tree/sibling.txt").await;
    let before_delete = harness.read_context().await;

    harness
        .delete("/tree", DeleteDirectoryBehavior::Recursive)
        .await
        .expect("recursive delete");
    let after_delete = harness.read_context().await;
    let before_expected = [
        ExpectedInode::visible(ROOT_INODE_ID, "/"),
        ExpectedInode::visible(tree, "/tree"),
        ExpectedInode::visible(a, "/tree/a"),
        ExpectedInode::visible(b, "/tree/a/b"),
        ExpectedInode::visible(leaf, "/tree/a/b/leaf.txt"),
        ExpectedInode::visible(sibling, "/tree/sibling.txt"),
    ];
    harness
        .assert_equivalence(
            &before_delete,
            "historical snapshot before recursive delete",
            &before_expected,
        )
        .await;
    harness
        .assert_equivalence(
            &after_delete,
            "snapshot after recursive delete",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(tree),
                ExpectedInode::hidden(a),
                ExpectedInode::hidden(b),
                ExpectedInode::hidden(leaf),
                ExpectedInode::hidden(sibling),
            ],
        )
        .await;
}

#[tokio::test]
async fn reused_path_keeps_the_old_subtree_hidden() {
    let harness = VisibilityHarness::new("visibility-path-reuse").await;
    harness
        .put_file("/slot/deep/old.txt", b"old", DestinationBehavior::NoReplace)
        .await
        .expect("create old subtree");
    let old_slot = harness.inode_id("/slot").await;
    let old_deep = harness.inode_id("/slot/deep").await;
    let old_file = harness.inode_id("/slot/deep/old.txt").await;

    harness
        .delete("/slot", DeleteDirectoryBehavior::Recursive)
        .await
        .expect("delete old subtree");
    let deleted_snapshot = harness.read_context().await;
    harness
        .put_file("/slot/new.txt", b"new", DestinationBehavior::NoReplace)
        .await
        .expect("reuse deleted path");
    let new_slot = harness.inode_id("/slot").await;
    let new_file = harness.inode_id("/slot/new.txt").await;
    assert_ne!(old_slot, new_slot, "path reuse must allocate a fresh root");

    harness
        .assert_equivalence(
            &deleted_snapshot,
            "after delete and before path reuse",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(old_slot),
                ExpectedInode::hidden(old_deep),
                ExpectedInode::hidden(old_file),
            ],
        )
        .await;
    let reused_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &reused_snapshot,
            "after path reuse",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(old_slot),
                ExpectedInode::hidden(old_deep),
                ExpectedInode::hidden(old_file),
                ExpectedInode::visible(new_slot, "/slot"),
                ExpectedInode::visible(new_file, "/slot/new.txt"),
            ],
        )
        .await;
}

#[tokio::test]
async fn move_across_a_delete_boundary_preserves_visibility_equivalence() {
    let harness = VisibilityHarness::new("visibility-move-delete").await;
    harness
        .put_file(
            "/source/branch/file.txt",
            b"escaped",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create source subtree");
    harness
        .put_file(
            "/reverse/branch/file.txt",
            b"must stay",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create reverse-order subtree");
    harness
        .create_directory("/safe")
        .await
        .expect("create safe directory");

    let source = harness.inode_id("/source").await;
    let branch = harness.inode_id("/source/branch").await;
    let file = harness.inode_id("/source/branch/file.txt").await;
    let reverse = harness.inode_id("/reverse").await;
    let reverse_branch = harness.inode_id("/reverse/branch").await;
    let reverse_file = harness.inode_id("/reverse/branch/file.txt").await;
    let safe = harness.inode_id("/safe").await;

    // Operations inside one commit resolve in order, so the move sees what
    // the delete before it would persist: the whole subtree is gone, and
    // there is no longer a source path to move out. The failure names the
    // move as the operation that stopped the commit.
    let rejected = harness
        .batched_commit(vec![
            FilesystemOperation::DeletePath {
                path: AbsolutePath::parse("/reverse").expect("valid path"),
                behavior: DeleteDirectoryBehavior::Recursive,
                expected_inode_id: None,
            },
            FilesystemOperation::MovePath {
                source_path: AbsolutePath::parse("/reverse/branch").expect("valid source path"),
                destination_path: AbsolutePath::parse("/safe/reverse-branch")
                    .expect("valid destination path"),
                precondition: loonfs_types::DestinationPrecondition {
                    behavior: DestinationBehavior::NoReplace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            },
        ])
        .await
        .expect_err("moving out after the ancestor delete must be rejected");
    assert_eq!(rejected.code(), ErrorCode::PathNotFound);
    assert_eq!(
        rejected
            .details()
            .expect("a rejected multi-operation commit names its operation")
            .operation_index,
        Some(1)
    );

    let deletion = harness
        .batched_commit(vec![
            FilesystemOperation::MovePath {
                source_path: AbsolutePath::parse("/source/branch").expect("valid source path"),
                destination_path: AbsolutePath::parse("/safe/branch")
                    .expect("valid destination path"),
                precondition: loonfs_types::DestinationPrecondition {
                    behavior: DestinationBehavior::NoReplace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            },
            FilesystemOperation::DeletePath {
                path: AbsolutePath::parse("/source").expect("valid path"),
                behavior: DeleteDirectoryBehavior::Recursive,
                expected_inode_id: None,
            },
        ])
        .await
        .expect("moving out before the ancestor delete should commit");

    let deleted_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &deleted_snapshot,
            "after ordered rename and delete",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(source),
                ExpectedInode::visible(safe, "/safe"),
                ExpectedInode::visible(branch, "/safe/branch"),
                ExpectedInode::visible(file, "/safe/branch/file.txt"),
                ExpectedInode::visible(reverse, "/reverse"),
                ExpectedInode::visible(reverse_branch, "/reverse/branch"),
                ExpectedInode::visible(reverse_file, "/reverse/branch/file.txt"),
            ],
        )
        .await;

    harness
        .restore_deleted(source, deletion.committed_seq, "/restored-source")
        .await
        .expect("restore source root");
    harness
        .move_path("/safe/branch", "/restored-source/branch")
        .await
        .expect("move branch into restored subtree");
    let restored_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &restored_snapshot,
            "after crossing the revived boundary",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(source, "/restored-source"),
                ExpectedInode::visible(safe, "/safe"),
                ExpectedInode::visible(branch, "/restored-source/branch"),
                ExpectedInode::visible(file, "/restored-source/branch/file.txt"),
                ExpectedInode::visible(reverse, "/reverse"),
                ExpectedInode::visible(reverse_branch, "/reverse/branch"),
                ExpectedInode::visible(reverse_file, "/reverse/branch/file.txt"),
            ],
        )
        .await;
}

#[tokio::test]
async fn a_restore_of_a_deleted_subtree_preserves_later_interior_mutations_and_nested_deletions() {
    let harness = VisibilityHarness::new("visibility-restore-interior").await;
    harness
        .put_file(
            "/tree/branch/kept.txt",
            b"one",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create kept file");
    harness
        .put_file(
            "/tree/branch/hidden.txt",
            b"hidden",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create independently deleted file");
    let tree = harness.inode_id("/tree").await;
    let branch = harness.inode_id("/tree/branch").await;
    let kept = harness.inode_id("/tree/branch/kept.txt").await;
    let hidden = harness.inode_id("/tree/branch/hidden.txt").await;

    harness
        .delete(
            "/tree/branch/hidden.txt",
            DeleteDirectoryBehavior::NonRecursive,
        )
        .await
        .expect("delete child independently");
    harness
        .put_file(
            "/tree/branch/kept.txt",
            b"two",
            DestinationBehavior::Replace,
        )
        .await
        .expect("mutate retained child");
    harness
        .restore_revision("/tree/branch/kept.txt", RevisionNo(1))
        .await
        .expect("restore retained child revision");
    harness
        .move_path("/tree/branch/kept.txt", "/tree/branch/moved.txt")
        .await
        .expect("rename retained child");
    harness
        .copy_file("/tree/branch/moved.txt", "/tree/branch/copied.txt")
        .await
        .expect("copy retained child");
    let copied = harness.inode_id("/tree/branch/copied.txt").await;

    let first_deletion = harness
        .delete("/tree", DeleteDirectoryBehavior::Recursive)
        .await
        .expect("delete mutated subtree");
    let first_deleted_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &first_deleted_snapshot,
            "after deleting a mutated subtree",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(tree),
                ExpectedInode::hidden(branch),
                ExpectedInode::hidden(kept),
                ExpectedInode::hidden(hidden),
                ExpectedInode::hidden(copied),
            ],
        )
        .await;

    harness
        .restore_deleted(tree, first_deletion.committed_seq, "/restored")
        .await
        .expect("restore mutated subtree");
    let restored_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &restored_snapshot,
            "after first restore",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(tree, "/restored"),
                ExpectedInode::visible(branch, "/restored/branch"),
                ExpectedInode::visible(kept, "/restored/branch/moved.txt"),
                ExpectedInode::hidden(hidden),
                ExpectedInode::visible(copied, "/restored/branch/copied.txt"),
            ],
        )
        .await;

    harness
        .put_file(
            "/restored/branch/moved.txt",
            b"after restore",
            DestinationBehavior::Replace,
        )
        .await
        .expect("mutate interior after restore");
    let second_deletion = harness
        .delete("/restored", DeleteDirectoryBehavior::Recursive)
        .await
        .expect("delete subtree again");
    harness
        .restore_deleted(tree, second_deletion.committed_seq, "/again")
        .await
        .expect("restore newer position");
    let second_restored_snapshot = harness.read_context().await;
    harness
        .assert_equivalence(
            &second_restored_snapshot,
            "after mutation and second restore",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(tree, "/again"),
                ExpectedInode::visible(branch, "/again/branch"),
                ExpectedInode::visible(kept, "/again/branch/moved.txt"),
                ExpectedInode::hidden(hidden),
                ExpectedInode::visible(copied, "/again/branch/copied.txt"),
            ],
        )
        .await;
}

#[derive(Clone, Copy)]
enum MaintenanceOrder {
    CompactThenRetain,
    RetainThenCompact,
}

#[tokio::test]
async fn retention_and_compaction_in_both_orders_preserve_ancestor_bindings() {
    run_maintenance_order(
        "visibility-maintenance-a",
        MaintenanceOrder::CompactThenRetain,
    )
    .await;
    run_maintenance_order(
        "visibility-maintenance-b",
        MaintenanceOrder::RetainThenCompact,
    )
    .await;
}

async fn run_maintenance_order(namespace: &str, order: MaintenanceOrder) {
    let harness = VisibilityHarness::new(namespace).await;

    harness
        .put_file(
            "/old/branch/live.txt",
            b"live one",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create movable subtree");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold first run");
    let old = harness.inode_id("/old").await;
    let branch = harness.inode_id("/old/branch").await;
    let live = harness.inode_id("/old/branch/live.txt").await;

    harness
        .put_file(
            "/grave/deep/dead.txt",
            b"retained revision",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create subtree retained under a tombstone");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold second run");
    let grave = harness.inode_id("/grave").await;
    let deep = harness.inode_id("/grave/deep").await;
    let dead = harness.inode_id("/grave/deep/dead.txt").await;

    harness
        .move_path("/old/branch", "/moved")
        .await
        .expect("move branch out of old parent");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold third run");
    harness
        .delete("/old", DeleteDirectoryBehavior::NonRecursive)
        .await
        .expect("delete empty old parent");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold fourth run");
    harness
        .put_file(
            "/old/reused.txt",
            b"new root",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("reuse old path");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold fifth run");
    let reused_old = harness.inode_id("/old").await;
    let reused_file = harness.inode_id("/old/reused.txt").await;
    harness
        .delete("/grave", DeleteDirectoryBehavior::Recursive)
        .await
        .expect("delete retained descendant subtree");
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold sixth run");
    for (index, bytes) in [b"live two".as_slice(), b"live three".as_slice()]
        .into_iter()
        .enumerate()
    {
        harness
            .put_file("/moved/live.txt", bytes, DestinationBehavior::Replace)
            .await
            .unwrap_or_else(|error| panic!("replace for run {} failed: {error}", index + 7));
        harness
            .fixture
            .folded_manifest()
            .await
            .unwrap_or_else(|error| panic!("fold run {} failed: {error}", index + 7));
    }

    let expected = [
        ExpectedInode::visible(ROOT_INODE_ID, "/"),
        ExpectedInode::hidden(old),
        ExpectedInode::visible(branch, "/moved"),
        ExpectedInode::visible(live, "/moved/live.txt"),
        ExpectedInode::hidden(grave),
        ExpectedInode::hidden(deep),
        ExpectedInode::hidden(dead),
        ExpectedInode::visible(reused_old, "/old"),
        ExpectedInode::visible(reused_file, "/old/reused.txt"),
    ];
    let after_folds = harness.read_context().await;
    harness
        .assert_equivalence(&after_folds, "after eight WAL folds", &expected)
        .await;

    // Every commit is now a grace window old, so the floor can reach the
    // head.
    harness
        .clock
        .advance_ms(loonfs_core::limits::GC_GRACE_WINDOW_MS);
    match order {
        MaintenanceOrder::CompactThenRetain => {
            drain_compaction(&harness, &expected, "before retention").await;
            harness
                .fixture
                .advance_retention_floor(loonfs_types::RetentionTarget::Head {})
                .await
                .expect("advance retention after compaction");
        }
        MaintenanceOrder::RetainThenCompact => {
            harness
                .fixture
                .advance_retention_floor(loonfs_types::RetentionTarget::Head {})
                .await
                .expect("advance retention before compaction");
            // The floor has passed the deletions of /old and /grave, so both
            // have expired. The next commit's WAL object records the new
            // floor, its fold acknowledges the floor, and each group's base
            // compaction then removes the rows of the four inodes that the
            // deletions hide.
            harness
                .put_file(
                    "/moved/live.txt",
                    b"live four",
                    DestinationBehavior::Replace,
                )
                .await
                .expect("a commit after the advance");
            harness
                .fixture
                .folded_manifest()
                .await
                .expect("fold the commit");
            let inode_rows = harness.inode_rows().await;
            // The low bits of an inode ID are random, so the kept inode
            // filter could keep one of the four rows by a false positive. The
            // inodes group is compacted with a seed whose filter keeps none of
            // them, and the engine then compacts the other groups.
            compact_groups_without_false_positives(
                &harness.fixture,
                &[MetadataFamilyGroup::Inodes],
                &[old, grave, deep, dead],
            )
            .await;
            drain_compaction(&harness, &expected, "after retention").await;
            assert_eq!(harness.inode_rows().await, inode_rows - 4);
        }
    }

    let after_maintenance = harness.read_context().await;
    harness
        .assert_equivalence(
            &after_maintenance,
            "after retention and compaction",
            &expected,
        )
        .await;
}

async fn drain_compaction(
    harness: &VisibilityHarness,
    expected: &[ExpectedInode<'_>],
    stage: &str,
) {
    let mut published_units = 0usize;
    for _ in 0..16 {
        let report = harness
            .fixture
            .compact_from_current()
            .await
            .expect("compact metadata");
        match report {
            CompactionUnitOutcome::NotNeeded => {
                assert!(published_units > 0, "scenario must force compaction");
                return;
            }
            CompactionUnitOutcome::Published { .. } => {
                published_units += 1;
                let context = harness.read_context().await;
                harness.assert_equivalence(&context, stage, expected).await;
            }
            other => panic!("a single-writer test's unit should publish, got {other:?}"),
        }
    }
    panic!("compaction did not drain within the family-group bound");
}

#[tokio::test]
async fn directory_move_sequences_cannot_create_parent_cycles() {
    let harness = VisibilityHarness::new("visibility-cycles").await;
    harness
        .put_file(
            "/a/b/c/file.txt",
            b"cycle precondition",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create nested tree");
    let a = harness.inode_id("/a").await;
    let b = harness.inode_id("/a/b").await;
    let c = harness.inode_id("/a/b/c").await;
    let file = harness.inode_id("/a/b/c/file.txt").await;

    harness
        .move_path("/a/b", "/b")
        .await
        .expect("move descendant out first");
    harness
        .move_path("/a", "/b/a")
        .await
        .expect("move former ancestor below the detached subtree");
    let error = harness
        .move_path("/b", "/b/a/b")
        .await
        .expect_err("moving a directory below its descendant must fail");
    assert_eq!(error.code(), ErrorCode::WouldCycle);

    let context = harness.read_context().await;
    harness
        .assert_equivalence(
            &context,
            "after legal moves and rejected cycle",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::visible(b, "/b"),
                ExpectedInode::visible(a, "/b/a"),
                ExpectedInode::visible(c, "/b/c"),
                ExpectedInode::visible(file, "/b/c/file.txt"),
            ],
        )
        .await;
}

#[tokio::test]
async fn inode_revision_reads_remain_identity_addressed_after_visibility_is_lost() {
    let harness = VisibilityHarness::new("visibility-inode-history").await;
    harness
        .put_file(
            "/history.txt",
            b"revision one",
            DestinationBehavior::NoReplace,
        )
        .await
        .expect("create history file");
    harness
        .put_file(
            "/history.txt",
            b"revision two",
            DestinationBehavior::Replace,
        )
        .await
        .expect("replace history file");
    let inode_id = harness.inode_id("/history.txt").await;
    harness
        .delete("/history.txt", DeleteDirectoryBehavior::NonRecursive)
        .await
        .expect("delete history file");
    let context = harness.read_context().await;

    harness
        .assert_equivalence(
            &context,
            "after file deletion",
            &[
                ExpectedInode::visible(ROOT_INODE_ID, "/"),
                ExpectedInode::hidden(inode_id),
            ],
        )
        .await;
    harness.assert_path_missing("/history.txt").await;

    let revisions = harness
        .engine
        .list_file_revisions_by_inode_page(
            inode_id,
            PageRequest {
                limit: loonfs_test_support::ids::page_limit(32),
                cursor: None,
            },
            &context,
        )
        .await
        .expect("inode history remains readable by stable identity");
    assert_eq!(
        revisions
            .items
            .iter()
            .map(|revision| revision.revision_no)
            .collect::<Vec<_>>(),
        vec![RevisionNo(2), RevisionNo(1)]
    );
    let bytes = harness
        .engine
        .read_file_revision_by_inode(inode_id, RevisionNo(1), &context, None)
        .await
        .expect("retained revision bytes remain readable by inode");
    assert_eq!(bytes, b"revision one");
}

#[tokio::test]
async fn revision_history_pages_survive_wal_folds_and_compaction() {
    let harness = VisibilityHarness::new("revision-history-storage").await;
    for revision in 1..=8u8 {
        harness
            .put_file(
                "/history.txt",
                &[revision],
                if revision == 1 {
                    DestinationBehavior::NoReplace
                } else {
                    DestinationBehavior::Replace
                },
            )
            .await
            .expect("write revision");
        if revision < 8 {
            harness
                .fixture
                .folded_manifest()
                .await
                .expect("fold revision");
        }
    }
    let inode_id = harness.inode_id("/history.txt").await;

    async fn assert_history(harness: &VisibilityHarness, inode_id: InodeId) {
        let context = harness.read_context().await;
        let mut cursor = None;
        let mut numbers = Vec::new();
        for page_no in 0..4 {
            let page = harness
                .engine
                .list_file_revisions_by_inode_page(
                    inode_id,
                    PageRequest {
                        limit: loonfs_test_support::ids::page_limit(2),
                        cursor,
                    },
                    &context,
                )
                .await
                .expect("read revision page");
            assert_eq!(page.items.len(), 2);
            numbers.extend(page.items.iter().map(|row| row.revision_no.0));
            cursor = page.next_cursor;
            assert_eq!(cursor.is_some(), page_no < 3);
        }
        assert_eq!(numbers, vec![8, 7, 6, 5, 4, 3, 2, 1]);
        for revision in 1..=8u8 {
            let bytes = harness
                .engine
                .read_file_revision_by_inode(
                    inode_id,
                    RevisionNo(u64::from(revision)),
                    &context,
                    None,
                )
                .await
                .expect("read exact historical revision");
            assert_eq!(bytes, vec![revision]);
        }
    }

    // The first page combines a WAL revision with stored revisions. After
    // compaction, the same history comes entirely from the single family.
    assert_history(&harness, inode_id).await;
    harness
        .fixture
        .folded_manifest()
        .await
        .expect("fold last revision");
    drain_compaction(
        &harness,
        &[
            ExpectedInode::visible(ROOT_INODE_ID, "/"),
            ExpectedInode::visible(inode_id, "/history.txt"),
        ],
        "after revision compaction",
    )
    .await;
    assert_history(&harness, inode_id).await;
}
