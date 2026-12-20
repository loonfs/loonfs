//! Copies, restores, appends, merges, and direct downloads of chains whose
//! layouts end in an inline extent, each of which writes the inline extent's
//! bytes to one span object, because a commit's layout never has an inline
//! extent. A copy or a restore writes the object only for a source with an
//! object extent or over the inline threshold, and the copy of any other
//! source is a put of its bytes (see `copies`).

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::storage::content_admission::PreparedContent;
use crate::storage::content_location::extent_object_key;
use crate::{MergeAllowance, MergeRequest, NamespaceWriterEngine, ObjectRange};
use loonfs_objectstore::keys::content_blob;
use loonfs_objectstore::layout::content_id_of;
use loonfs_test_support::stores::{write_keys, FailStore, InjectedError, OperationKind};
use std::num::NonZeroUsize;

/// The layouts that real folds give a file's chain in the tests (see
/// [`split_file`]): how many of the file's bytes a fold writes to an object
/// before a later fold writes the rest to an inline extent, where 0 means that
/// one fold writes the whole file to an inline extent. The object is more than
/// twice as long as the inline extent in every test, so a write of the inline
/// extent keeps the object by the doubling rule.
const SPLITS: [(&str, u64); 2] = [
    ("inline extent alone", 0),
    ("object then inline extent", 22),
];

impl InlineFile {
    /// Returns a file at `path` in the file's namespace whose chain is a new
    /// chain of `bytes`, which no revision refers to.
    fn with_chain(&self, path: &str, bytes: &[u8]) -> InlineFile {
        InlineFile {
            directory: Arc::clone(&self.directory),
            store: Arc::clone(&self.store),
            namespace_id: self.namespace_id.clone(),
            path: path.to_owned(),
            inode_id: self.inode_id,
            content_ref: ContentRef::blob_v1(
                ContentId::generate(),
                bytes,
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            ),
            bytes: bytes.to_vec(),
            revision_no: RevisionNo(1),
            folded: self.folded.clone(),
            head_seq: self.head_seq,
        }
    }

    /// Returns the same file in `namespace_id`, a fork of the file's
    /// namespace.
    fn in_fork(&self, namespace_id: &NamespaceId) -> InlineFile {
        InlineFile {
            directory: Arc::clone(&self.directory),
            store: Arc::clone(&self.store),
            namespace_id: namespace_id.clone(),
            path: self.path.clone(),
            inode_id: self.inode_id,
            content_ref: self.content_ref.clone(),
            bytes: self.bytes.clone(),
            revision_no: self.revision_no,
            folded: self.folded.clone(),
            head_seq: self.head_seq,
        }
    }

    /// Commits `operation` in the file's namespace through `engine`.
    async fn commit(
        &self,
        engine: &mut RecordingEngine,
        commit_id: &str,
        operation: FilesystemOperation,
    ) {
        publish(
            engine,
            &crate::test_support::writer_at("writer", 1_000),
            request(commit_id, vec![operation]),
        )
        .await
        .expect(commit_id);
    }

    /// Returns revision `revision_no` of `path` in the file's namespace.
    async fn revision(&self, path: &str, revision_no: u64) -> Vec<u8> {
        revision_bytes(&self.store, &self.namespace_id, path, revision_no).await
    }

    /// Returns the keys of the content objects that requests wrote since the
    /// store's last reset.
    fn written_content_keys(&self) -> Vec<String> {
        write_keys(&self.store.snapshot(), &KeyPredicate::any())
            .into_iter()
            .filter(|key| content_id_of(key).is_some())
            .collect()
    }

    /// Returns the chain and the layout of each file revision delta in the
    /// newest WAL object of the file's namespace.
    async fn newest_layouts(&self) -> Vec<(ContentId, Option<ContentLayout>)> {
        newest_records(&self.store, &self.namespace_id)
            .await
            .into_iter()
            .flat_map(|record| record.deltas)
            .filter_map(|delta| match delta.delta {
                WalDelta::AppendFileRevision {
                    content_ref,
                    layout,
                    ..
                } => Some((content_ref.content_id, layout)),
                _ => None,
            })
            .collect()
    }

    /// Checks that the store's one content write since its last reset is a
    /// span object of the file's chain that stores `bytes`, and that
    /// `written`, a layout that an operation built, lists the object extents
    /// of `layout` followed by that object, with `creator_namespace_id` as
    /// the creator.
    async fn assert_one_object(
        &self,
        layout: &ContentLayout,
        written: &ContentLayout,
        creator_namespace_id: &NamespaceId,
        bytes: &[u8],
    ) {
        let keys = self.written_content_keys();
        assert_eq!(keys.len(), 1, "expected one content write, got {keys:?}");
        self.assert_chain_object(layout, written, creator_namespace_id, bytes)
            .await;
    }

    /// Checks that the store's content writes since its last reset include
    /// one write of the file's chain, a span object that stores `bytes`,
    /// and that `written` lists the object extents of `layout` followed by
    /// that object, as [`Self::assert_one_object`] does.
    async fn assert_chain_object(
        &self,
        layout: &ContentLayout,
        written: &ContentLayout,
        creator_namespace_id: &NamespaceId,
        bytes: &[u8],
    ) {
        let pool_id =
            crate::test_support::load_pool_id(self.store.inner(), &self.namespace_id).await;
        let chain_key = content_blob(&pool_id, &self.content_ref.content_id);
        let keys: Vec<_> = self
            .written_content_keys()
            .into_iter()
            .filter(|key| key.starts_with(&chain_key))
            .collect();
        let [key] = keys.as_slice() else {
            panic!("expected one content write of the chain, got {keys:?}");
        };
        assert!(key.starts_with(&format!("{chain_key}-")), "{key}");
        assert_eq!(
            self.store
                .get(key, None)
                .await
                .expect("get the object")
                .expect("the object")
                .as_ref(),
            bytes
        );
        let (last, object) = written.extents.split_last().expect("an extent");
        assert_eq!(extent_object_key(&pool_id, last), *key);
        assert_eq!(
            (last.content_id.clone(), last.offset, last.length),
            (self.content_ref.content_id.clone(), 0, bytes.len() as u64)
        );
        assert_eq!(object, layout.extents.as_slice());
        assert_eq!(written.inline_extent_bytes, 0);
        assert_eq!(written.creator_namespace_id, *creator_namespace_id);
    }

    /// Merges every commit of the fork `fork` into the file's namespace, as
    /// a runtime plans and commits a merge: it reads the fork through a
    /// snapshot of its folded head.
    async fn merge(&self, fork: &NamespaceId) {
        let plan = self
            .plan_merge(fork, MergeAllowance::unshared(NonZeroUsize::MAX, 3))
            .await
            .expect("plan the merge");
        publish(
            &mut self.commit_engine().await,
            &crate::test_support::writer_at("writer", 1_000),
            plan.into_candidate().expect("a merge without conflicts"),
        )
        .await
        .expect("merge");
    }

    /// Plans a merge of every commit of the fork `fork` into the file's
    /// namespace against `allowance`, reading the fork through a snapshot
    /// of its folded head.
    async fn plan_merge(
        &self,
        fork: &NamespaceId,
        allowance: MergeAllowance,
    ) -> Result<crate::MergePlan> {
        let fork_context = crate::test_support::NamespaceFixture::new(
            Arc::clone(&self.store),
            fork,
            &crate::test_support::writer_at("writer", 1_000),
        )
        .snapshot_read_context()
        .await
        .expect("read the fork through a snapshot");
        let writer = |namespace_id: &NamespaceId| {
            NamespaceWriterEngine::writer(
                crate::test_support::namespace_store(Arc::clone(&self.store), namespace_id),
                WriterId::parse("writer").expect("writer"),
            )
        };
        let request = MergeRequest {
            source_namespace_id: fork.clone(),
            through_seq: None,
            after_seq: None,
            commit_id: CommitId::parse("merge").expect("commit"),
            actor_id: loonfs_test_support::test_actor(),
            message: None,
        };
        writer(&self.namespace_id)
            .plan_merge(
                &self.context().await,
                &writer(fork),
                &fork_context,
                &request,
                1_000,
                allowance,
            )
            .await
    }
}

/// Checks that a copy of a file whose layout is an object extent and an inline
/// extent, and whose reference needs no pending pieces, writes the inline
/// extent's bytes to one span object, and that the chain's later copy, the
/// creator's append to the chain's newest revision, and a restore write
/// none: the copy's layout, which is as long as the inline extent's layout and
/// newer, is the chain's greatest layout. Every revision reads its bytes
/// before and after a fold.
#[tokio::test]
async fn a_copy_writes_the_inline_extent_to_one_object_that_later_writes_use() {
    // A copy of a file in an inline extent alone is a put of the file's bytes.
    for (case, split) in SPLITS.into_iter().filter(|&(_, split)| split > 0) {
        let (file, layout) = split_file(b"a file whose last bytes are rows", split).await;
        let revision_no = file.revision_no.0;
        let mut engine = file.commit_engine().await;
        file.store.reset();
        file.commit(&mut engine, "copy", copy(&file.path, "/copy"))
            .await;
        let layouts = file.newest_layouts().await;
        let [(_, Some(written))] = layouts.as_slice() else {
            panic!("{case}: expected one layout, got {layouts:?}");
        };
        file.assert_one_object(
            &layout,
            written,
            &file.namespace_id,
            &file.bytes[usize_from_u64(split)..],
        )
        .await;
        let written = written.clone();
        for (commit_id, operation, expected) in [
            ("copy-again", copy(&file.path, "/again"), Some(&written)),
            ("append", append(&file.path, b"!"), None),
            ("restore", restore(&file.path, revision_no), Some(&written)),
        ] {
            file.store.reset();
            file.commit(&mut engine, commit_id, operation).await;
            assert_eq!(
                file.written_content_keys(),
                Vec::<String>::new(),
                "{case}: {commit_id}"
            );
            assert_eq!(
                file.newest_layouts().await,
                [(file.content_ref.content_id.clone(), expected.cloned())],
                "{case}: {commit_id}"
            );
        }
        let appended = [file.bytes.as_slice(), b"!"].concat();
        for folded in [false, true] {
            if folded {
                engine.fold().await.expect("fold");
            }
            for (path, revision_no, expected) in [
                ("/copy", 1, &file.bytes),
                ("/again", 1, &file.bytes),
                (file.path.as_str(), revision_no + 1, &appended),
                (file.path.as_str(), revision_no + 2, &file.bytes),
            ] {
                assert_eq!(
                    file.revision(path, revision_no).await,
                    *expected,
                    "{case}: {path} revision {revision_no}, folded: {folded}"
                );
            }
        }
    }
}

/// Checks that a copy of a file, whose chain's layout is an own extent
/// followed by an inline extent and the creator's appended piece, keeps the
/// own extent as the layout row records it, wherever it starts in its
/// object, and writes the inline extent's bytes and the piece to the new
/// object. The extent takes the first 13 bytes of an object whose later
/// bytes are the inline extent's, or 2 bytes from offset 2 of a 4-byte object.
/// Each copy's layout is valid and reads the file's bytes.
#[tokio::test]
async fn a_copy_keeps_a_last_own_extent_as_its_layout_row_records_it() {
    for case in ["from the start", "from offset 2"] {
        let file = inline_file(if case == "from the start" {
            &b"an object that the rows repeat"[..]
        } else {
            b"abcd"
        })
        .await;
        let size = file.bytes.len() as u64;
        let (object, inline_start, expected) = if case == "from the start" {
            (
                file.object_prefix(13),
                13,
                (
                    vec![file.object_prefix(13)],
                    [file.part(13, size), b"!"].concat(),
                ),
            )
        } else {
            let object = file.span_object_of(b"xyab", 2, 2).await;
            (object.clone(), 2, (vec![object], b"cd!".to_vec()))
        };
        file.publish_runs(vec![vec![file.layout(vec![object], size - inline_start)]])
            .await;
        let mut engine = file.commit_engine().await;
        file.commit(&mut engine, "append", append(&file.path, b"!"))
            .await;
        file.store.reset();
        file.commit(&mut engine, "copy", copy(&file.path, "/copy"))
            .await;
        let layouts = file.newest_layouts().await;
        let [(_, Some(written))] = layouts.as_slice() else {
            panic!("{case}: expected one layout, got {layouts:?}");
        };
        let (extents, object_bytes) = expected;
        let before = ContentLayout {
            creator_namespace_id: file.namespace_id.clone(),
            extents,
            inline_extent_bytes: 0,
        };
        file.assert_one_object(&before, written, &file.namespace_id, &object_bytes)
            .await;
        written.validate(size + 1).expect(case);
        let appended = [file.bytes.as_slice(), b"!"].concat();
        for folded in [false, true] {
            if folded {
                engine.fold().await.expect("fold");
            }
            assert_eq!(
                file.revision("/copy", 1).await,
                appended,
                "{case}, folded: {folded}"
            );
        }
    }
}

/// Checks that a fold never makes a last own extent longer than the layout
/// row records it. The layout row takes the first bytes of a 150-byte span
/// object whose later bytes are stale, as a layout row can after a merge
/// brings a reference shorter than the object, and the creator appends 50
/// other bytes in place. The fold runs with an inline threshold of 0, so
/// that it takes the object case, and writes the bytes after the extent,
/// the inline extent's and then the piece's, to a new object. The new layout
/// is valid, and a whole read and ranged reads return the new bytes.
#[tokio::test]
async fn a_fold_keeps_a_last_own_extent_that_its_layout_row_cuts() {
    for (case, recorded) in [("pieces alone", 100), ("inline extent then a piece", 60)] {
        let bytes: Vec<u8> = (0..100_u8).collect();
        let file = inline_file(&bytes).await;
        let stale = vec![0xee; 150 - recorded];
        let appended = [0xaa; 50];
        let object = file
            .span_object_of(&[&bytes[..recorded], &stale].concat(), 0, recorded as u64)
            .await;
        file.publish_runs(vec![vec![
            file.layout(vec![object.clone()], 100 - recorded as u64)
        ]])
        .await;
        let mut engine = file.commit_engine().await;
        file.commit(&mut engine, "append", append(&file.path, &appended))
            .await;
        engine.namespace.inline_content_threshold_bytes = 0;
        file.store.reset();
        engine.fold().await.expect("fold");
        let layout = file.greatest_layout().await;
        let before = ContentLayout {
            creator_namespace_id: file.namespace_id.clone(),
            extents: vec![object],
            inline_extent_bytes: 0,
        };
        file.assert_one_object(
            &before,
            &layout,
            &file.namespace_id,
            &[&bytes[recorded..], &appended[..]].concat(),
        )
        .await;
        layout.validate(150).expect(case);
        let whole = [bytes.as_slice(), &appended].concat();
        assert_eq!(file.revision(&file.path, 2).await, whole, "{case}");
        for (start, end) in [(90, 150), (100, 150), (149, 150)] {
            assert_eq!(
                file.read_range(start, end).await.expect("ranged read"),
                &whole[usize_from_u64(start)..usize_from_u64(end)],
                "{case}: {start}..{end}"
            );
        }
    }
}

/// Checks the case that makes a commit's layout never read inline extents. A
/// chain has a layout of an inline extent alone, and no revision in the basis refers to
/// it. A commit in the WAL tail refers to the chain's first 90 bytes with a
/// layout of one object, as a replay commit can. A copy of that file
/// includes the 90 bytes that it reads from the inline extent, as a new chain with no
/// layout, and an append to that file starts a new chain that writes the
/// cut inline extent's bytes to an object, so a base compaction of every run,
/// which drops the chain's layout and inline extents, leaves every revision
/// readable before and after a fold.
#[tokio::test]
async fn a_copy_survives_a_compaction_that_drops_an_inline_extent_no_revision_refers_to() {
    let file = inline_file(b"main").await;
    let bytes: Vec<u8> = (0..100_u8).collect();
    let chain = file.with_chain("/shared", &bytes);
    chain
        .publish_runs(vec![vec![chain.layout(vec![], 100)]])
        .await;
    let prefix = ContentRef::blob_v1(
        chain.content_ref.content_id.clone(),
        &bytes[..90],
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let object = ContentLayout {
        creator_namespace_id: file.namespace_id.clone(),
        extents: vec![chain.span_object_of(&bytes[..90], 0, 90).await],
        inline_extent_bytes: 0,
    };
    let mut engine = file.commit_engine().await;
    publish(
        &mut engine,
        &crate::test_support::writer_at("writer", 1_000),
        CommitCandidate::prepared(
            CommitIntent {
                commit_id: CommitId::parse("shared").expect("commit"),
                actor_id: loonfs_test_support::test_actor(),
                subject: None,
                message: None,
                preconditions: Vec::new(),
                operations: vec![put(&chain.path, &prefix)],
            },
            vec![PreparedContent::for_pool_member(
                file.namespace_id.clone(),
                prefix.clone(),
                object,
                u64::MAX,
            )],
        ),
    )
    .await
    .expect("commit the shared file");
    file.store.reset();
    file.commit(&mut engine, "copy", copy(&chain.path, "/copy"))
        .await;
    assert_eq!(file.written_content_keys(), Vec::<String>::new());
    let layouts = file.newest_layouts().await;
    let [(content_id, None)] = layouts.as_slice() else {
        panic!("expected one revision with no layout, got {layouts:?}");
    };
    assert_ne!(*content_id, chain.content_ref.content_id);
    // The shared file's revision is shorter than the chain's greatest
    // layout, so an append to it starts a new chain.
    file.store.reset();
    file.commit(&mut engine, "append", append(&chain.path, b"!"))
        .await;
    let layouts = file.newest_layouts().await;
    let [(content_id, Some(written))] = layouts.as_slice() else {
        panic!("expected one layout, got {layouts:?}");
    };
    assert_ne!(*content_id, chain.content_ref.content_id);
    let inline_alone = ContentLayout {
        creator_namespace_id: file.namespace_id.clone(),
        extents: Vec::new(),
        inline_extent_bytes: 0,
    };
    chain
        .assert_one_object(&inline_alone, written, &file.namespace_id, &bytes[..90])
        .await;

    let (_, runs) = chain.layout_group_runs().await;
    chain.compact_oldest_layout_runs(runs.len()).await;
    assert!(
        chain
            .chain_layouts_by_run()
            .await
            .iter()
            .all(|(_, rows)| rows.is_empty()),
        "the compaction drops every row of the chain"
    );
    for folded in [false, true] {
        if folded {
            // The compaction's install acquired the writer, so a new engine
            // folds the tail.
            file.commit_engine().await.fold().await.expect("fold");
        }
        for path in [chain.path.as_str(), "/copy"] {
            assert_eq!(
                file.revision(path, 1).await,
                &bytes[..90],
                "{path}, folded: {folded}"
            );
        }
        assert_eq!(
            file.revision(&chain.path, 2).await,
            [&bytes[..90], b"!"].concat(),
            "folded: {folded}"
        );
    }
}
/// Checks that a copy of a file whose layout is an object extent and an inline
/// extent, and whose reference needs pending pieces, writes the inline
/// extent's bytes followed by the pieces to one span object, whose extent
/// takes the inline extent's place, and that both files read their bytes
/// before and after a fold. The object is more than twice as long as the
/// inline extent and the pieces, so the write keeps it by the doubling rule.
#[tokio::test]
async fn a_copy_that_needs_pieces_writes_the_inline_extent_and_the_pieces_to_one_object() {
    let (file, layout) = split_file(b"an object, then rows, then pieces", 26).await;
    let mut engine = file.commit_engine().await;
    file.commit(&mut engine, "append", append(&file.path, b" more"))
        .await;
    file.store.reset();
    file.commit(&mut engine, "copy", copy(&file.path, "/copy"))
        .await;
    let appended = [file.bytes.as_slice(), b" more"].concat();
    let layouts = file.newest_layouts().await;
    let [(_, Some(written))] = layouts.as_slice() else {
        panic!("expected one layout, got {layouts:?}");
    };
    file.assert_one_object(&layout, written, &file.namespace_id, &appended[26..])
        .await;
    let revision_no = file.revision_no.0;
    for folded in [false, true] {
        if folded {
            engine.fold().await.expect("fold");
        }
        for (path, revision_no, expected) in [
            ("/copy", 1, &appended),
            (file.path.as_str(), revision_no + 1, &appended),
            (file.path.as_str(), revision_no, &file.bytes),
        ] {
            assert_eq!(
                file.revision(path, revision_no).await,
                *expected,
                "{path} revision {revision_no}, folded: {folded}"
            );
        }
    }
}

/// Checks that an append to a revision shorter than its chain's layout,
/// which starts a new chain, writes the base's cut inline extent to one span
/// object of the base's chain, that the new chain's layout lists that object
/// in place of the inline extent, and that the new and the base revisions read
/// their bytes. The test writes the chain's layout row by hand, because
/// a layout that is longer than the path's current revision, with no later
/// write of the path in between, is a state that no fold writes. The layout
/// is one inline extent, or an inline extent after the folded object's first 13
/// bytes.
#[tokio::test]
async fn an_append_that_starts_a_new_chain_writes_the_bases_inline_extent_to_an_object() {
    for (case, split) in [
        ("inline extent alone", 0),
        ("object then inline extent", 13),
    ] {
        let file = inline_file(b"a revision that ends in rows").await;
        let longer = [file.bytes.as_slice(), b" and that the layout covers"].concat();
        let extents = if split == 0 {
            Vec::new()
        } else {
            vec![file.object_prefix(split)]
        };
        let start = usize_from_u64(split);
        file.publish_runs(vec![vec![
            file.layout_with_inline_extent(extents.clone(), &longer[start..])
        ]])
        .await;
        let mut engine = file.commit_engine().await;
        file.store.reset();
        file.commit(&mut engine, "append", append(&file.path, b"?"))
            .await;
        let layouts = file.newest_layouts().await;
        let [(content_id, Some(written))] = layouts.as_slice() else {
            panic!("{case}: expected one layout, got {layouts:?}");
        };
        assert_ne!(*content_id, file.content_ref.content_id, "{case}");
        let base = ContentLayout {
            creator_namespace_id: file.namespace_id.clone(),
            extents,
            inline_extent_bytes: 0,
        };
        file.assert_one_object(&base, written, &file.namespace_id, &file.bytes[start..])
            .await;
        for folded in [false, true] {
            if folded {
                engine.fold().await.expect("fold");
            }
            for (revision_no, suffix) in [(2, &b"?"[..]), (1, b"")] {
                assert_eq!(
                    file.revision(&file.path, revision_no).await,
                    [file.bytes.as_slice(), suffix].concat(),
                    "{case}: revision {revision_no}, folded: {folded}"
                );
            }
        }
    }
}

/// Checks that a fork's append to a file that it inherited, whose layout
/// ends in an inline extent, writes the inline extent to one span object of the
/// base's chain, and that the fork's new revision and the source's file read
/// their bytes.
#[tokio::test]
async fn a_forks_append_to_an_inherited_file_writes_the_inline_extent_to_an_object_of_the_base() {
    let (file, layout) = split_file(b"a fork appends to rows that it inherited", 13).await;
    let revision_no = file.revision_no.0;
    let target = NamespaceId::parse("inline-fork").expect("fork id");
    file.fork(&target).await;
    let fork = file.in_fork(&target);
    let mut engine = fork.commit_engine().await;
    fork.store.reset();
    fork.commit(&mut engine, "append", append(&fork.path, b"?"))
        .await;
    let layouts = fork.newest_layouts().await;
    let [(_, Some(written))] = layouts.as_slice() else {
        panic!("expected one layout, got {layouts:?}");
    };
    fork.assert_one_object(&layout, written, &target, &fork.bytes[13..])
        .await;
    for folded in [false, true] {
        if folded {
            engine.fold().await.expect("fold");
        }
        assert_eq!(
            fork.revision(&fork.path, revision_no + 1).await,
            [fork.bytes.as_slice(), b"?"].concat(),
            "folded: {folded}"
        );
        assert_eq!(file.revision(&file.path, revision_no).await, file.bytes);
    }
}

/// Returns the number of WAL puts for `namespace_id` that `file`'s store
/// recorded since its last reset, counting each send of a put that is sent
/// again.
fn wal_puts(file: &InlineFile, namespace_id: &NamespaceId) -> usize {
    write_keys(
        &file.store.snapshot(),
        &KeyPredicate::prefix(loonfs_objectstore::keys::wal_prefix(namespace_id)),
    )
    .len()
}

/// Checks that a batch whose commit time, and the start of its plan, are
/// more than the publication budget before its final check ends with
/// `MetadataPublicationBudgetExceeded` and sends no WAL put, so no commit
/// refers to a span object that its plan wrote and a pool collection deleted
/// meanwhile, and that the same commits
/// sent again succeed. In a fork, an append to an inherited file whose layout
/// is an inline extent, and a copy of a file whose layout ends in one, each
/// make validation write a span object. A second commit's span write in the
/// same batch stops the plan after the first object is written, while the
/// batch's clock passes the budget and a collection deletes the first object.
#[tokio::test]
async fn a_batch_planned_longer_ago_than_the_budget_fails_and_succeeds_when_sent_again() {
    use loonfs_test_support::clock::ManualClock;
    use loonfs_test_support::stores::{BlockingStore, MetadataMapStore, OperationSelector};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let cases = [
        ("append", 0, append("/file-0", b"?"), "/file-0", 2),
        ("copy", 22, copy("/file-0", "/copy-0"), "/copy-0", 1),
    ];
    for (case, split, operation, path, revision_no) in cases {
        let (file, _) = split_file(b"a fork appends to rows that it inherited", split).await;
        // An inherited file of one inline extent, whose append's span write
        // is where the plan stops.
        let mut source = file.commit_engine().await;
        publish(
            &mut source,
            &crate::test_support::writer_at("writer", 1_000),
            candidate("pause", vec![inline(Bytes::from_static(b"pause"))]),
        )
        .await
        .expect("publish the file that the plan stops at");
        source.fold().await.expect("fold");
        let target = NamespaceId::parse("inline-fork").expect("fork id");
        file.fork(&target).await;
        let pool_id = crate::test_support::load_pool_id(file.store.inner(), &target).await;
        let content_prefix = loonfs_objectstore::keys::content_prefix(&pool_id);
        let content_puts = AtomicUsize::new(0);
        let blocked = Arc::new(BlockingStore::matching(
            Arc::clone(&file.store),
            move |op| {
                op.key().starts_with(&content_prefix)
                    && OperationSelector::Put.matches(op.kind())
                    && content_puts.fetch_add(1, Ordering::SeqCst) == 1
            },
        ));
        let mut engine = NamespaceCommitEngine::new(
            crate::test_support::namespace_store(Arc::clone(&blocked), &target),
            WriterId::parse("writer").expect("writer"),
        );
        engine.load_position_alone().await.expect("acquire writer");
        // A commit that the batch replays from its receipt, a result that
        // stands without the batch.
        let replayed = candidate("replayed", vec![inline(Bytes::from_static(b"r"))]);
        let original = publish(
            &mut engine,
            &crate::test_support::writer_at("writer", 1_000),
            replayed.clone(),
        )
        .await
        .expect("publish the commit that the batch replays");
        file.store.reset();
        blocked.block_next();
        let timer = Arc::new(ManualClock::new(0));
        let clock = crate::time::OperationClock::start(1_000, timer.clone());
        let candidates = [
            replayed,
            request(case, vec![operation]),
            request("stop", vec![append("/pause-0", b"!")]),
        ];
        let chain_spans = || {
            crate::test_support::span_object_keys(
                file.store.as_ref(),
                &pool_id,
                &file.content_ref.content_id,
            )
        };
        let folded = chain_spans().await;
        let published = engine.publish_batch_alone(&candidates, &clock);
        let collect_while_stopped = async {
            blocked.wait_until_blocked().await;
            let mut written = chain_spans().await;
            written.retain(|key| !folded.contains(key));
            let [collected] = <[String; 1]>::try_from(written)
                .expect("validation wrote one span object of the file's chain");
            timer.advance_ms(crate::limits::METADATA_PUBLICATION_BUDGET_MS + 1);
            let aged = MetadataMapStore::aged(
                Arc::clone(&file.store),
                KeyPredicate::prefix(loonfs_objectstore::keys::content_prefix(&pool_id)),
            );
            let report = crate::test_support::pool_store(aged, &pool_id)
                .gc(
                    None,
                    &crate::test_support::writer_at(
                        "collector",
                        crate::limits::GC_GRACE_WINDOW_MS + 2_000,
                    )
                    .clock(),
                )
                .await
                .expect("pool collection");
            assert_eq!(report.deleted.content_objects, 1, "{case}: {report:?}");
            blocked.release();
            collected
        };
        let (late, collected) = tokio::join!(published, collect_while_stopped);
        let [replay, late @ ..] = late.results.as_slice() else {
            panic!("{case}: expected a result per candidate");
        };
        assert_eq!(
            replay
                .as_ref()
                .expect("the replay keeps its result")
                .commit()
                .committed_seq,
            original.committed_seq,
            "{case}"
        );
        for result in late {
            assert_matches!(
                result,
                Err(CoreError::MetadataPublicationBudgetExceeded { .. }),
                "{case}"
            );
        }
        assert_eq!(
            wal_puts(&file, &target),
            0,
            "{case}: the late batch sent a WAL put"
        );
        let again = engine
            .publish_batch(
                &candidates,
                &crate::test_support::writer_at("writer", 2_000).clock(),
            )
            .await;
        for result in again.results {
            result.unwrap_or_else(|error| panic!("{case}: {error}"));
        }
        let fork = file.in_fork(&target);
        assert!(
            fork.newest_layouts()
                .await
                .iter()
                .filter_map(|(_, layout)| layout.as_ref())
                .flat_map(|layout| &layout.extents)
                .all(|extent| extent_object_key(&pool_id, extent) != collected),
            "{case}: the published layouts list the collected object"
        );
        assert_eq!(
            fork.revision(path, revision_no).await,
            [
                file.bytes.as_slice(),
                if case == "append" { b"?" } else { b"" }
            ]
            .concat(),
            "{case}"
        );
        assert_eq!(fork.revision("/pause-0", 2).await, b"pause!", "{case}");
    }
}

/// Checks that a batch whose staged content's evidence expires during its
/// plan plans once, sends no WAL put, and leaves out a fork's append beside
/// the expired commit, and that the next batch publishes the append with
/// that batch's commit time. Each plan of the append writes a span object
/// for an inherited file whose layout is an inline extent, and the store
/// moves the clock 10 minutes at each content write.
#[tokio::test]
async fn a_batch_whose_evidence_expires_leaves_the_append_for_the_next_batch() {
    use crate::path::write::CommitIntent;
    use loonfs_test_support::clock::ManualClock;
    use loonfs_test_support::stores::OperationSelector;

    const STOP_MS: u64 = 10 * 60 * 1000;
    let (file, _) = split_file(b"a fork appends to rows that it inherited", 0).await;
    let target = NamespaceId::parse("inline-fork").expect("fork id");
    file.fork(&target).await;
    let pool_id = crate::test_support::load_pool_id(file.store.inner(), &target).await;
    let timer = Arc::new(ManualClock::new(0));
    let content = KeyPredicate::prefix(loonfs_objectstore::keys::content_prefix(&pool_id));
    let slowed = Arc::new(FailStore::matching(
        Arc::clone(&file.store),
        {
            let timer = Arc::clone(&timer);
            move |operation| {
                let content_write = OperationSelector::Put.matches(operation.kind())
                    && content.matches(operation.key());
                if content_write {
                    timer.advance_ms(STOP_MS);
                }
                content_write
            }
        },
        InjectedError::PreconditionFailed,
    ));
    let mut engine = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(Arc::clone(&slowed), &target),
        WriterId::parse("writer").expect("writer"),
    );
    engine.load_position_alone().await.expect("acquire writer");
    let staged = PreparedContent::inline(
        Bytes::from_static(b"staged"),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    )
    .content_ref()
    .clone();
    // The commit time is 1_000, and the evidence expires before the first
    // plan's content write ends.
    let expiring = CommitCandidate::prepared(
        CommitIntent::single(
            CommitId::parse("expiring").expect("commit id"),
            loonfs_test_support::test_actor(),
            None,
            put("/staged", &staged),
        ),
        vec![PreparedContent::for_staged_content(
            target.clone(),
            staged,
            1_000 + STOP_MS / 2,
        )],
    );
    let appended = request("append", vec![append("/file-0", b"?")]);
    let clock = crate::time::OperationClock::start(1_000, timer.clone());
    file.store.reset();
    let outcome = engine
        .publish_batch_alone([expiring, appended.clone()], &clock)
        .await;
    let [expired, left_out] = outcome.results.as_slice() else {
        panic!("expected a result per candidate");
    };
    assert_eq!(
        expired.as_ref().expect_err("the proof expired").code(),
        loonfs_types::ErrorCode::ContentNotPrepared
    );
    assert_matches!(left_out, Err(CoreError::LeftForNextBatch));
    assert_eq!(slowed.attempts(), 1, "the batch plans once");
    assert_eq!(wal_puts(&file, &target), 0, "the batch sends no WAL put");

    let next_at_ms = 1_000 + STOP_MS;
    let clock = crate::time::OperationClock::start(next_at_ms, timer.clone());
    let outcome = engine.publish_batch_alone([appended], &clock).await;
    let commit = outcome.results[0].as_ref().expect("the append commits");
    assert_eq!(commit.commit().committed_at_ms, next_at_ms);
    assert_eq!(
        slowed.attempts(),
        2,
        "the next batch plans the append again"
    );
    assert_eq!(wal_puts(&file, &target), 1);
}

/// Checks that a merge writes, for a chain whose layout in the fork ends in
/// an inline extent, one span object with the inline extent's bytes, that the
/// merge commit decodes with no inline extent in its layouts, and that the
/// merged file reads its bytes. In the second case the fork appended to the
/// file, and the merge's fold of the fork adds the appended pieces to the
/// inline extent.
#[tokio::test]
async fn a_merge_writes_an_inline_extent_to_one_object() {
    for pieces in [&b""[..], b" and pieces"] {
        let main = inline_file(b"main").await;
        let target = NamespaceId::parse("inline-fork").expect("fork id");
        main.fork(&target).await;
        let forked = InlineFile::folded(
            Arc::clone(&main.directory),
            Arc::clone(&main.store),
            &mut commit_engine(&main.store, &target).await,
            &crate::test_support::writer_at("writer", 1_000),
            ("forked", b"a file that the fork created"),
            FoldTo::InlineExtent,
        )
        .await;
        let layout = forked.greatest_layout().await;
        let mut merged = forked.bytes.clone();
        if !pieces.is_empty() {
            forked
                .commit(
                    &mut forked.commit_engine().await,
                    "append",
                    append(&forked.path, pieces),
                )
                .await;
            merged.extend_from_slice(pieces);
        }
        main.store.reset();
        main.merge(&target).await;
        let records = newest_records(&main.store, &main.namespace_id).await;
        assert!(
            records.iter().all(|record| record.merge.is_some()),
            "{records:?}"
        );
        let layouts = main.newest_layouts().await;
        assert!(
            layouts.iter().all(|(_, layout)| layout
                .as_ref()
                .is_some_and(|layout| layout.inline_extent_bytes == 0)),
            "{layouts:?}"
        );
        let written = layouts
            .iter()
            .find_map(|(content_id, layout)| {
                (*content_id == forked.content_ref.content_id).then_some(layout.as_ref())
            })
            .flatten()
            .expect("the merged file's layout");
        // The merge also writes the fork's later file, whose bytes a fold
        // wrote to an inline extent, to an object of that file's chain.
        let keys = main.written_content_keys();
        let chains: BTreeSet<_> = keys.iter().filter_map(|key| content_id_of(key)).collect();
        assert_eq!((keys.len(), chains.len()), (2, 2), "{keys:?}");
        forked
            .assert_chain_object(&layout, written, &target, &merged)
            .await;
        assert_eq!(
            main.engine()
                .read_file(&forked.path, &main.context().await, None)
                .await
                .expect("read the merged file")
                .bytes,
            merged,
            "pieces: {pieces:?}"
        );
    }
}

/// Records each size that a merge's reservation grows to, and admits every
/// growth. Once the plan keeps rows, each report grows the reservation to
/// the estimate and then to the estimate plus the rows, so consecutive
/// estimates are one or two growths apart.
#[derive(Default)]
struct RecordedReservation(std::sync::Mutex<Vec<usize>>);

impl crate::MergeReservation for RecordedReservation {
    fn grow(&self, estimated_bytes: usize) -> bool {
        self.0.lock().expect("growths lock").push(estimated_bytes);
        true
    }
}

/// Checks that the running size bound counts a merge's layouts before the
/// merge writes content: a merge of two files that the fork created, whose
/// operations fit within the merge allowance but whose layouts, one extent
/// for each inline extent, take it past the allowance, is refused with
/// `merge_too_large` at the estimate that includes the layouts, and writes no
/// content object. A first plan, which nothing refuses, records the estimate
/// before the layouts and the estimate with them.
#[tokio::test]
async fn a_merge_whose_layouts_pass_the_allowance_is_refused_before_it_writes() {
    // A large multiple of the planned bytes makes the estimate the planned
    // bytes' and not the planner's working memory.
    const PEAK_PER_PLANNED_BYTE: usize = 1_000;
    let main = inline_file(b"main").await;
    let target = NamespaceId::parse("inline-fork").expect("fork id");
    main.fork(&target).await;
    InlineFile::folded(
        Arc::clone(&main.directory),
        Arc::clone(&main.store),
        &mut commit_engine(&main.store, &target).await,
        &crate::test_support::writer_at("writer", 1_000),
        ("forked", b"a file that the fork created"),
        FoldTo::InlineExtent,
    )
    .await;
    let recorded = Arc::new(RecordedReservation::default());
    main.plan_merge(
        &target,
        MergeAllowance {
            max_bytes: NonZeroUsize::MAX,
            peak_per_planned_byte: PEAK_PER_PLANNED_BYTE,
            reservation: Arc::clone(&recorded) as Arc<dyn crate::MergeReservation>,
        },
    )
    .await
    .expect("plan the merge");
    let layouts = PEAK_PER_PLANNED_BYTE * 2 * crate::commit::wal_size::layout_bytes(1);
    let growths = recorded.0.lock().expect("growths lock").clone();
    let (operations, with_layouts) = (1..growths.len())
        .flat_map(|at| (at.saturating_sub(2)..at).map(move |from| (from, at)))
        .map(|(from, at)| (growths[from], growths[at]))
        .find(|(from, at)| *at == from + layouts)
        .unwrap_or_else(|| panic!("no step adds the two layouts: {growths:?}"));

    main.store.reset();
    let error = main
        .plan_merge(
            &target,
            MergeAllowance::unshared(
                NonZeroUsize::new(operations).expect("nonzero"),
                PEAK_PER_PLANNED_BYTE,
            ),
        )
        .await
        .expect_err("the layouts pass the allowance");
    assert_matches!(
        error,
        CoreError::MergeTooLarge {
            bound: crate::error::MergeBound::MergeAllowance,
            estimated_bytes,
            max_bytes,
            ..
        } if estimated_bytes == with_layouts && max_bytes == operations
    );
    assert_eq!(main.written_content_keys(), Vec::<String>::new());
}

/// Checks that a merge treats a fork's restore of a small file to its
/// fork-point revision as a content change, because the restore is a put of
/// the revision's bytes as a new chain, and merge planning compares content
/// references whole. The fork appends to the file and restores revision 1,
/// and the merge gives the file in the main namespace a new revision with
/// the same bytes under the restore's chain.
#[tokio::test]
async fn a_forks_restore_of_a_small_file_to_its_fork_point_revision_merges_as_a_content_change() {
    let main = folded_inline_file(b"a small file at the fork point").await;
    let target = NamespaceId::parse("inline-fork").expect("fork id");
    main.fork(&target).await;
    let fork = main.in_fork(&target);
    let mut engine = fork.commit_engine().await;
    fork.commit(&mut engine, "append", append(&fork.path, b"!"))
        .await;
    fork.commit(&mut engine, "restore", restore(&fork.path, 1))
        .await;
    let restored = newest_records(&fork.store, &target)
        .await
        .into_iter()
        .flat_map(|record| record.deltas)
        .find_map(|delta| match delta.delta {
            WalDelta::AppendFileRevision { content_ref, .. } => Some(content_ref),
            _ => None,
        })
        .expect("the restore's revision");
    assert_ne!(restored.content_id, main.content_ref.content_id);
    main.merge(&target).await;
    let layouts = main.newest_layouts().await;
    assert!(
        layouts
            .iter()
            .any(|(content_id, _)| *content_id == restored.content_id),
        "{layouts:?}"
    );
    assert_eq!(main.revision(&main.path, 2).await, main.bytes);
}

/// Checks that a direct download of a file whose layout ends in an inline
/// extent writes the inline extent's bytes to one span object, signs ranges
/// that cover the whole file with that object's range last, and returns
/// `content_not_materialized` from a store that refuses content writes.
#[tokio::test]
async fn a_download_writes_the_inline_extent_to_one_object() {
    for (case, split) in SPLITS {
        let (file, layout) = split_file(b"a download of a file in rows", split).await;
        let size = file.bytes.len() as u64;
        let access = ReadAccess::live(Authorizer::Service);
        let content_writes = crate::test_support::content_writes();
        let namespace = crate::test_support::namespace_store(&file.store, &file.namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        file.store.reset();
        let target = view
            .direct_download_target(&file.path, None, 0, &access, &content_writes)
            .await
            .expect(case);
        let keys = file.written_content_keys();
        let [key] = keys.as_slice() else {
            panic!("{case}: expected one content write, got {keys:?}");
        };
        assert_eq!(
            file.store
                .get(key, None)
                .await
                .expect("get the object")
                .expect("the object")
                .as_ref(),
            &file.bytes[usize_from_u64(split)..],
            "{case}"
        );
        let pool_id = pool_id(&file.store).await;
        let mut expected: Vec<_> = layout
            .extents
            .iter()
            .map(|extent| ObjectRange {
                object_key: extent_object_key(&pool_id, extent),
                object_start: extent.offset,
                length: extent.length,
            })
            .collect();
        expected.push(ObjectRange {
            object_key: key.clone(),
            object_start: 0,
            length: size - split,
        });
        assert_eq!(target.ranges, expected, "{case}");

        let denied = FailStore::matching(
            Arc::clone(&file.store),
            |operation| {
                matches!(
                    operation.kind(),
                    OperationKind::Put { .. } | OperationKind::Assemble { .. }
                ) && content_id_of(operation.key()).is_some()
            },
            InjectedError::PermissionDenied("read-only store".to_owned()),
        );
        denied.fail_all();
        let namespace = crate::test_support::namespace_store(&denied, &file.namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        let access = ReadAccess::live(Authorizer::Service);
        assert_matches!(
            view.direct_download_target(&file.path, None, 0, &access, &content_writes)
                .await,
            Err(CoreError::ContentNotMaterialized { .. }),
            "{case}"
        );
        assert_eq!(denied.attempts(), 1, "{case}");
    }
}

/// Checks that a direct download in the chain's creator writes only the
/// bytes that no object stores, and combines none of the layout's extents,
/// even where the doubling rule would merge the chain's last own extent into
/// the new object: no layout lists the download's object, so a merge would
/// copy the same extents again at every download. The chain is a 10-byte
/// object that a fold wrote, followed by 10 more bytes, which are an inline
/// extent or pending pieces. Each of two downloads writes one 10-byte object
/// of those bytes, and the download's ranges list the first object as the
/// layout lists it. When a copy's validation has already combined the object
/// and the pending pieces into a 20-byte object that the copy's layout lists,
/// the download takes the pieces' bytes from that object and writes nothing,
/// where a write that combines own extents would copy the 20 bytes again.
#[tokio::test]
async fn a_download_writes_only_the_bytes_that_no_object_stores() {
    let bytes = b"0123456789abcdefghij";
    for case in [
        "inline extent",
        "pending pieces",
        "pending pieces after a copy",
    ] {
        let base = inline_file(&bytes[..10]).await;
        let earlier = base.greatest_layout().await.extents;
        let file = if case == "inline extent" {
            base.append_and_fold("append", &bytes[10..], FoldTo::InlineExtent)
                .await
        } else {
            let mut engine = base.commit_engine().await;
            base.commit(&mut engine, "append", append(&base.path, &bytes[10..]))
                .await;
            if case == "pending pieces after a copy" {
                base.commit(&mut engine, "copy", copy(&base.path, "/copy"))
                    .await;
            }
            base.at_revision(base.revision_no.0 + 1, bytes)
        };
        assert_eq!(earlier.len(), 1, "{case}: {earlier:?}");
        let pool_id = pool_id(&file.store).await;
        for download in ["first", "second"] {
            let access = ReadAccess::live(Authorizer::Service);
            let content_writes = crate::test_support::content_writes();
            let namespace = crate::test_support::namespace_store(&file.store, &file.namespace_id);
            let view = namespace.load_current_metadata_view().await.expect("view");
            file.store.reset();
            let target = view
                .direct_download_target(&file.path, None, 0, &access, &content_writes)
                .await
                .expect(case);
            let keys = file.written_content_keys();
            if case == "pending pieces after a copy" {
                assert_eq!(keys, Vec::<String>::new(), "{case}, {download}");
                let copied = file.greatest_layout().await.extents;
                assert_eq!(copied.len(), 1, "{case}: {copied:?}");
                assert_eq!(copied[0].length, 20, "{case}: {copied:?}");
                let expected: Vec<_> = copied
                    .iter()
                    .map(|extent| ObjectRange {
                        object_key: extent_object_key(&pool_id, extent),
                        object_start: extent.offset,
                        length: extent.length,
                    })
                    .collect();
                assert_eq!(target.ranges, expected, "{case}, {download}");
                continue;
            }
            let [key] = keys.as_slice() else {
                panic!("{case}, {download}: expected one content write, got {keys:?}");
            };
            assert_eq!(
                file.store
                    .get(key, None)
                    .await
                    .expect("get the object")
                    .expect("the object")
                    .as_ref(),
                &bytes[10..],
                "{case}, {download}"
            );
            let mut expected: Vec<_> = earlier
                .iter()
                .map(|extent| ObjectRange {
                    object_key: extent_object_key(&pool_id, extent),
                    object_start: extent.offset,
                    length: extent.length,
                })
                .collect();
            expected.push(ObjectRange {
                object_key: key.clone(),
                object_start: 0,
                length: 10,
            });
            assert_eq!(target.ranges, expected, "{case}, {download}");
        }
    }
}
