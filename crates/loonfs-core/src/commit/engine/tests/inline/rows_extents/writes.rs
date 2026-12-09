//! Copies, restores, appends, merges, and direct downloads of chains whose
//! layouts end in a rows extent: which operations keep the rows extent in a
//! layout, and which write its bytes to one span object.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::storage::content_location::extent_object_key;
use crate::{MergeAllowance, MergeRequest, NamespaceWriterEngine, ObjectRange};
use loonfs_objectstore::keys::content_blob;
use loonfs_objectstore::layout::content_id_of;
use loonfs_test_support::stores::{write_keys, FailStore, InjectedError, OperationKind};
use std::num::NonZeroUsize;

/// The layouts that the tests give a file's chain: how many of the folded
/// object's bytes the layout's one object extent takes before the rows
/// extent, where 0 means that the layout is one rows extent.
const SPLITS: [(&str, u64); 2] = [("rows alone", 0), ("object then rows", 13)];

impl RowsFile {
    /// Publishes a layout of the file's chain that takes the folded object's
    /// first `split` bytes, or no object when `split` is 0, followed by a
    /// rows extent of the rest in one bytes row, and returns the layout.
    async fn publish_rows_layout(&self, split: u64) -> ContentLayout {
        let size = self.bytes.len() as u64;
        let extents = if split == 0 {
            Vec::new()
        } else {
            vec![self.object_prefix(split)]
        };
        self.publish_runs(vec![[
            vec![self.layout(extents.clone(), size - split)],
            self.rows(split, &[]),
        ]
        .concat()])
            .await;
        ContentLayout {
            creator_namespace_id: self.namespace_id.clone(),
            extents,
            rows_bytes: size - split,
        }
    }

    /// Returns the same file in `namespace_id`, a fork of the file's
    /// namespace.
    fn in_fork(&self, namespace_id: &NamespaceId) -> RowsFile {
        RowsFile {
            directory: Arc::clone(&self.directory),
            store: Arc::clone(&self.store),
            namespace_id: namespace_id.clone(),
            path: self.path.clone(),
            inode_id: self.inode_id,
            content_ref: self.content_ref.clone(),
            bytes: self.bytes.clone(),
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
        let [key] = keys.as_slice() else {
            panic!("expected one content write, got {keys:?}");
        };
        let pool_id =
            crate::test_support::load_pool_id(self.store.inner(), &self.namespace_id).await;
        let chain_key = content_blob(&pool_id, &self.content_ref.content_id);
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
        assert_eq!(written.rows_bytes, 0);
        assert_eq!(written.creator_namespace_id, *creator_namespace_id);
    }

    /// Merges every commit of the fork `fork` into the file's namespace, as
    /// a runtime plans and commits a merge.
    async fn merge(&self, fork: &NamespaceId) {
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
        let plan = writer(&self.namespace_id)
            .plan_merge(
                &self.context().await,
                &writer(fork),
                &crate::test_support::read_context(&self.store, fork).await,
                &request,
                1_000,
                MergeAllowance::unshared(NonZeroUsize::MAX, 3),
            )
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
}

/// Checks that a copy and a restore whose references need no pending pieces
/// keep the rows extent in their layouts and write no content object, that
/// the creator's append to the chain's newest revision writes none either and
/// includes no layout, and that every revision reads its bytes before and
/// after a fold.
#[tokio::test]
async fn a_copy_and_a_restore_keep_the_rows_extent_and_write_no_object() {
    for (case, split) in SPLITS {
        let file = rows_file(b"a file whose last bytes are rows").await;
        let layout = file.publish_rows_layout(split).await;
        let mut engine = file.commit_engine().await;
        for (commit_id, operation, expected) in [
            ("copy", copy(&file.path, "/copy"), Some(&layout)),
            ("append", append(&file.path, b"!"), None),
            ("restore", restore(&file.path, 1), Some(&layout)),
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
                (file.path.as_str(), 2, &appended),
                (file.path.as_str(), 3, &file.bytes),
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

/// Checks that a restore of a revision shorter than its chain's layout cuts
/// the layout inside the rows extent, writes no content object, and reads
/// the revision's bytes.
#[tokio::test]
async fn a_restore_of_a_shorter_revision_cuts_the_rows_extent() {
    let file = rows_file(b"the revision ends inside the rows").await;
    let size = file.bytes.len() as u64;
    let longer = [file.bytes.as_slice(), b" that the layout covers"].concat();
    let rows = [(4, 20), (20, longer.len())]
        .map(|(start, end)| file.row(start as u64, &longer[start..end]));
    file.publish_runs(vec![[
        vec![file.layout(vec![file.object_prefix(4)], longer.len() as u64 - 4)],
        rows.to_vec(),
    ]
    .concat()])
        .await;
    let mut engine = file.commit_engine().await;
    // The file's revision is shorter than its chain's layout, so the append
    // starts a new chain.
    file.commit(&mut engine, "append", append(&file.path, b"?"))
        .await;
    file.store.reset();
    file.commit(&mut engine, "restore", restore(&file.path, 1))
        .await;
    assert_eq!(file.written_content_keys(), Vec::<String>::new());
    let cut = ContentLayout {
        creator_namespace_id: file.namespace_id.clone(),
        extents: vec![file.object_prefix(4)],
        rows_bytes: size - 4,
    };
    assert_eq!(
        file.newest_layouts().await,
        [(file.content_ref.content_id.clone(), Some(cut))]
    );
    assert_eq!(file.revision(&file.path, 3).await, file.bytes);
    assert_eq!(
        file.revision(&file.path, 2).await,
        [file.bytes.as_slice(), b"?"].concat()
    );
}

/// Checks that a copy whose reference needs pending pieces writes the rows
/// extent's bytes followed by the pieces to one span object, whose extent
/// takes the rows extent's place, and that both files read their bytes
/// before and after a fold.
#[tokio::test]
async fn a_copy_that_needs_pieces_writes_the_rows_and_the_pieces_to_one_object() {
    let file = rows_file(b"rows, then pieces").await;
    let layout = file.publish_rows_layout(0).await;
    let mut engine = file.commit_engine().await;
    file.commit(&mut engine, "append", append(&file.path, b" and more"))
        .await;
    file.store.reset();
    file.commit(&mut engine, "copy", copy(&file.path, "/copy"))
        .await;
    let appended = [file.bytes.as_slice(), b" and more"].concat();
    let layouts = file.newest_layouts().await;
    let [(_, Some(written))] = layouts.as_slice() else {
        panic!("expected one layout, got {layouts:?}");
    };
    file.assert_one_object(&layout, written, &file.namespace_id, &appended)
        .await;
    for folded in [false, true] {
        if folded {
            engine.fold().await.expect("fold");
        }
        for (path, revision_no, expected) in [
            ("/copy", 1, &appended),
            (file.path.as_str(), 2, &appended),
            (file.path.as_str(), 1, &file.bytes),
        ] {
            assert_eq!(
                file.revision(path, revision_no).await,
                *expected,
                "{path} revision {revision_no}, folded: {folded}"
            );
        }
    }
}

/// Checks that an append to an earlier revision, which starts a new chain,
/// writes the base's rows extent to one span object of the base's chain,
/// that the new chain's layout lists that object in place of the rows
/// extent, and that the new and the base revisions read their bytes.
#[tokio::test]
async fn an_append_to_an_earlier_revision_writes_the_base_rows_to_an_object() {
    for (case, split) in SPLITS {
        let file = rows_file(b"an earlier revision ends in rows").await;
        let layout = file.publish_rows_layout(split).await;
        let mut engine = file.commit_engine().await;
        file.commit(&mut engine, "append", append(&file.path, b"!"))
            .await;
        file.commit(&mut engine, "restore", restore(&file.path, 1))
            .await;
        file.store.reset();
        file.commit(&mut engine, "branch", append(&file.path, b"?"))
            .await;
        let layouts = file.newest_layouts().await;
        let [(content_id, Some(written))] = layouts.as_slice() else {
            panic!("{case}: expected one layout, got {layouts:?}");
        };
        assert_ne!(*content_id, file.content_ref.content_id, "{case}");
        file.assert_one_object(
            &layout,
            written,
            &file.namespace_id,
            &file.bytes[usize_from_u64(split)..],
        )
        .await;
        for folded in [false, true] {
            if folded {
                engine.fold().await.expect("fold");
            }
            for (revision_no, suffix) in [(4, &b"?"[..]), (2, b"!"), (1, b"")] {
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
/// ends in a rows extent, writes the rows extent to one span object of the
/// base's chain, and that the fork's new revision and the source's file read
/// their bytes.
#[tokio::test]
async fn a_forks_append_to_an_inherited_file_writes_the_rows_to_an_object_of_the_base() {
    let file = rows_file(b"a fork appends to rows that it inherited").await;
    let layout = file.publish_rows_layout(13).await;
    let target = NamespaceId::parse("rows-fork").expect("fork id");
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
            fork.revision(&fork.path, 2).await,
            [fork.bytes.as_slice(), b"?"].concat(),
            "folded: {folded}"
        );
        assert_eq!(file.revision(&file.path, 1).await, file.bytes);
    }
}

/// Checks that a merge writes, for a chain whose layout in the fork ends in
/// a rows extent, one span object with the rows extent's bytes followed by
/// the fork's pending pieces that the merged reference needs, that the merge
/// commit decodes with no rows extent in its layouts, and that the merged
/// file reads its bytes.
#[tokio::test]
async fn a_merge_writes_a_rows_extent_and_its_pieces_to_one_object() {
    for pieces in [&b""[..], b" and pieces"] {
        let main = rows_file(b"main").await;
        let target = NamespaceId::parse("rows-fork").expect("fork id");
        main.fork(&target).await;
        let forked = RowsFile::folded(
            Arc::clone(&main.directory),
            Arc::clone(&main.store),
            &mut commit_engine(&main.store, &target).await,
            &crate::test_support::writer_at("writer", 1_000),
            "forked",
            b"a file that the fork created",
        )
        .await;
        let layout = forked.publish_rows_layout(0).await;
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
            layouts
                .iter()
                .all(|(_, layout)| layout.as_ref().is_some_and(|layout| layout.rows_bytes == 0)),
            "{layouts:?}"
        );
        let written = layouts
            .iter()
            .find_map(|(content_id, layout)| {
                (*content_id == forked.content_ref.content_id).then_some(layout.as_ref())
            })
            .flatten()
            .expect("the merged file's layout");
        forked
            .assert_one_object(&layout, written, &target, &merged)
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

/// Checks that a direct download of a file whose layout ends in a rows
/// extent writes the rows extent's bytes to one span object, signs ranges
/// that cover the whole file with that object's range last, and returns
/// `content_not_materialized` from a store that refuses content writes.
#[tokio::test]
async fn a_download_writes_the_rows_extent_to_one_object() {
    for (case, split) in SPLITS {
        let file = rows_file(b"a download of a file in rows").await;
        let size = file.bytes.len() as u64;
        let layout = file.publish_rows_layout(split).await;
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
