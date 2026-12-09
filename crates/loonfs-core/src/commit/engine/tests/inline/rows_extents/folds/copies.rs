//! Copies and restores of small files. A copy or a restore of a source that
//! has no object extent and is at most the inline threshold is a put of the
//! source's bytes: the commit includes them as a piece of a new chain, and a
//! fold stores them by its ordinary rule. Every test runs real commits and
//! real folds.

use super::*;
use loonfs_types::u64_from_usize;

impl Namespace {
    /// Commits `operations` as the commit `commit_id`, and returns the keys
    /// of the content objects that the commit wrote.
    async fn commit_writes(
        &mut self,
        commit_id: &str,
        operations: Vec<FilesystemOperation>,
    ) -> Vec<String> {
        self.commit_writes_values(commit_id, operations, Vec::new())
            .await
    }

    /// Commits `operations` with the inline `values` as the commit
    /// `commit_id`, and returns the keys of the content objects that the
    /// commit wrote.
    async fn commit_writes_values(
        &mut self,
        commit_id: &str,
        operations: Vec<FilesystemOperation>,
        values: Vec<InlineContent>,
    ) -> Vec<String> {
        self.store.reset();
        self.commit(commit_id, operations, values).await;
        write_keys(&self.store.snapshot(), &KeyPredicate::content_blob())
    }

    /// Returns the reference and the layout of each file revision in the
    /// newest commit, and the commit's pieces.
    async fn newest_commit(
        &self,
    ) -> (
        Vec<(ContentRef, Option<ContentLayout>)>,
        Vec<WalInlineContent>,
    ) {
        let record = newest_records(&self.store, &self.namespace_id())
            .await
            .pop()
            .expect("a commit");
        let revisions = record
            .deltas
            .into_iter()
            .filter_map(|delta| match delta.delta {
                WalDelta::AppendFileRevision {
                    content_ref,
                    layout,
                    ..
                } => Some((content_ref, layout)),
                _ => None,
            })
            .collect();
        (revisions, record.inline_content)
    }

    /// Checks that the newest commit is a put of the bytes of `source` as
    /// `copied`: the commit's one revision refers to a new chain with the
    /// size and the checksum of `source` and has no layout, and the commit
    /// includes the bytes as one piece at offset 0.
    async fn assert_copied_by_value(&self, source: &ContentRef, copied: &RowsFile) {
        assert_ne!(copied.content_ref.content_id, source.content_id);
        assert_eq!(
            (copied.content_ref.size_bytes, &copied.content_ref.checksum),
            (source.size_bytes, &source.checksum)
        );
        let (revisions, pieces) = self.newest_commit().await;
        assert_eq!(revisions, [(copied.content_ref.clone(), None)]);
        assert_eq!(
            pieces,
            [WalInlineContent {
                content_id: copied.content_ref.content_id.clone(),
                offset: 0,
                bytes: copied.bytes.clone(),
            }]
        );
    }

    /// Runs and installs a base compaction of every run of the layouts
    /// group, which stores the chain of `file`, and claims the namespace
    /// again.
    async fn compact_every_layout_run(&mut self, file: &RowsFile) {
        let (_, runs) = file.layout_group_runs().await;
        file.compact_oldest_layout_runs(runs.len()).await;
        self.claim_again().await;
    }
}

/// Returns `length` bytes that count up from 0 and wrap, so that each range
/// of a file reads different bytes.
fn counting(length: usize) -> Vec<u8> {
    (0..=u8::MAX).cycle().take(length).collect()
}

/// Checks that a copy of a file in a bytes row is a put of the file's
/// bytes: the copy sends no content request, its revision has a new content
/// ID and no layout, and its commit includes the bytes. A fold writes the
/// bytes to a row of the copy's chain with no content request, and both
/// files read whole and by range before and after the fold, and after a base
/// compaction of every run of the layouts group.
#[tokio::test]
async fn a_copy_of_a_file_in_rows_is_a_put_of_its_bytes() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/f", &bytes)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let source = namespace.file("/f", &bytes).await;
    assert_eq!(
        chain_rows(&source).await,
        (vec![(900, 900)], vec![(0, 900)])
    );
    assert_eq!(
        namespace
            .commit_writes("copy", vec![copy("/f", "/copy")])
            .await,
        Vec::<String>::new()
    );
    let copied = namespace.file("/copy", &bytes).await;
    namespace
        .assert_copied_by_value(&source.content_ref, &copied)
        .await;
    let ranges = [(0, 900), (0, 1), (300, 600), (899, 900)];
    for step in ["before the fold", "after the fold", "after a compaction"] {
        match step {
            "after the fold" => assert_eq!(namespace.fold().await, Vec::<String>::new()),
            "after a compaction" => namespace.compact_every_layout_run(&copied).await,
            _ => {}
        }
        for file in [&source, &copied] {
            file.assert_read_bytes(&ranges).await;
        }
    }
    assert_eq!(
        chain_rows(&copied).await,
        (vec![(900, 900)], vec![(0, 900)])
    );
}

/// Checks that a restore of an earlier revision that is a shorter prefix of
/// a bytes row is a put of the revision's bytes. A put of 100 bytes and an
/// append of 50 before one fold make one 150-byte row, and the restore of
/// revision 1 reads the row's first 100 bytes. Every revision reads before
/// and after a fold and after a base compaction of every run of the layouts
/// group, and the fold writes the restored bytes to a row of the new chain.
#[tokio::test]
async fn a_restore_of_a_revision_that_a_row_covers_is_a_put_of_its_bytes() {
    let mut namespace = Namespace::new().await;
    let second = counting(150);
    let first = second[..100].to_vec();
    namespace.put("put", &[("/f", &first)]).await;
    namespace.append("append", "/f", &second[100..]).await;
    namespace.fold().await;
    let chain = namespace.file("/f", &second).await;
    assert_eq!(chain_rows(&chain).await, (vec![(150, 150)], vec![(0, 150)]));
    assert_eq!(
        namespace
            .commit_writes("restore", vec![restore("/f", 1)])
            .await,
        Vec::<String>::new()
    );
    let restored = namespace.file("/f", &first).await;
    assert_eq!(restored.revision_no, RevisionNo(3));
    let revisions = [chain.at_revision(1, &first), chain.at_revision(2, &second)];
    namespace
        .assert_copied_by_value(&revisions[0].content_ref, &restored)
        .await;
    for step in ["before the fold", "after the fold", "after a compaction"] {
        match step {
            "after the fold" => assert_eq!(namespace.fold().await, Vec::<String>::new()),
            "after a compaction" => namespace.compact_every_layout_run(&restored).await,
            _ => {}
        }
        restored
            .assert_read_bytes(&[(0, 100), (40, 60), (99, 100)])
            .await;
        for revision in &revisions {
            assert_revision_reads(revision).await;
        }
    }
    assert_eq!(
        chain_rows(&restored).await,
        (vec![(100, 100)], vec![(0, 100)])
    );
}

/// Checks that a copy of a file whose bytes are still pieces in the WAL tail
/// is a put of those bytes with no content request, and that the fold after
/// it writes a bytes row for each of the two chains and no object.
#[tokio::test]
async fn a_copy_of_a_file_in_the_tail_is_a_put_of_its_pieces() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(720);
    namespace.put("put", &[("/f", &bytes[..700])]).await;
    namespace.append("append", "/f", &bytes[700..]).await;
    assert_eq!(
        namespace
            .commit_writes("copy", vec![copy("/f", "/copy")])
            .await,
        Vec::<String>::new()
    );
    let source = namespace.file("/f", &bytes).await;
    let copied = namespace.file("/copy", &bytes).await;
    namespace
        .assert_copied_by_value(&source.content_ref, &copied)
        .await;
    for file in [&source, &copied] {
        file.assert_read_bytes(&[(0, 720), (690, 710)]).await;
    }
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    for file in [&source, &copied] {
        assert_eq!(chain_rows(file).await, (vec![(720, 720)], vec![(0, 720)]));
        file.assert_read_bytes(&[(0, 720), (690, 710)]).await;
    }
}

/// Checks the inline threshold of a copy. A copy of a file of exactly the
/// threshold in a bytes row is a put of its bytes. After an append of 1 byte
/// that stays in the tail, a copy of the file, one byte over the threshold,
/// keeps the file's chain and writes the row's bytes and the piece to one
/// span object of the chain, which the copy's layout lists.
#[tokio::test]
async fn a_copy_at_the_threshold_is_a_put_and_one_byte_over_writes_an_object() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(THRESHOLD);
    namespace.put("put", &[("/f", &bytes)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let size = u64_from_usize(THRESHOLD);
    let source = namespace.file("/f", &bytes).await;
    assert_eq!(chain_rows(&source).await.0, [(size, size)]);
    assert_eq!(
        namespace.commit_writes("at", vec![copy("/f", "/at")]).await,
        Vec::<String>::new()
    );
    let at = namespace.file("/at", &bytes).await;
    namespace
        .assert_copied_by_value(&source.content_ref, &at)
        .await;

    namespace.append("append", "/f", b"!").await;
    let longer = [bytes.as_slice(), b"!"].concat();
    let written = namespace
        .commit_writes("over", vec![copy("/f", "/over")])
        .await;
    let [key] = written.as_slice() else {
        panic!("expected one content write, got {written:?}");
    };
    let source = namespace.file("/f", &longer).await;
    let over = namespace.file("/over", &longer).await;
    assert_eq!(over.content_ref, source.content_ref);
    let (revisions, pieces) = namespace.newest_commit().await;
    assert_eq!(pieces, []);
    let [(content_ref, Some(layout))] = revisions.as_slice() else {
        panic!("expected one revision with a layout, got {revisions:?}");
    };
    assert_eq!(*content_ref, over.content_ref);
    let pool_id = pool_id(&namespace.store).await;
    let [extent] = layout.extents.as_slice() else {
        panic!("expected one extent, got {layout:?}");
    };
    assert_eq!(
        (
            crate::storage::content_location::extent_object_key(&pool_id, extent),
            extent.length,
            layout.rows_bytes
        ),
        (key.clone(), size + 1, 0)
    );
    for folded in [false, true] {
        if folded {
            namespace.fold().await;
        }
        at.assert_read_bytes(&[(0, size), (size - 1, size)]).await;
        for file in [&source, &over] {
            file.assert_read_bytes(&[(0, size + 1), (size - 1, size + 1)])
                .await;
        }
    }
}

/// Checks that an append to a copy of a small file and an append to the
/// copy's source, in one commit, each extend their own chain in place: each
/// revision keeps its chain's content ID and has no layout, and the commit
/// writes no object. A fold writes each chain's new bytes to a bytes row.
#[tokio::test]
async fn appends_to_a_copy_and_its_source_extend_their_own_chains() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/f", &bytes)]).await;
    namespace.fold().await;
    namespace
        .commit("copy", vec![copy("/f", "/copy")], Vec::new())
        .await;
    let source = namespace.file("/f", &bytes).await;
    let copied = namespace.file("/copy", &bytes).await;
    assert_eq!(
        namespace
            .commit_writes("appends", vec![append("/copy", b"!"), append("/f", b"?")])
            .await,
        Vec::<String>::new()
    );
    let grown_copy = namespace
        .file("/copy", &[bytes.as_slice(), b"!"].concat())
        .await;
    let grown_source = namespace
        .file("/f", &[bytes.as_slice(), b"?"].concat())
        .await;
    let (revisions, _) = namespace.newest_commit().await;
    assert_eq!(
        revisions,
        [
            (grown_copy.content_ref.clone(), None),
            (grown_source.content_ref.clone(), None)
        ]
    );
    assert_eq!(
        (
            &grown_copy.content_ref.content_id,
            &grown_source.content_ref.content_id
        ),
        (
            &copied.content_ref.content_id,
            &source.content_ref.content_id
        )
    );
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    assert_eq!(
        chain_rows(&grown_source).await,
        (vec![(900, 900), (901, 901)], vec![(0, 900), (900, 1)])
    );
    assert_eq!(
        chain_rows(&grown_copy).await,
        (vec![(901, 901)], vec![(0, 901)])
    );
    for file in [&grown_source, &grown_copy] {
        file.assert_read_bytes(&[(0, 901), (899, 901)]).await;
    }
}

/// Checks that a copy of a small file reads after its source is deleted,
/// the retention floor moves past the delete, and base compactions of every
/// run of the revisions group and of the layouts group follow, because the
/// copy's bytes are in its own chain's bytes row.
#[tokio::test]
async fn a_copy_reads_after_its_source_is_deleted_and_compacted() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/f", &bytes)]).await;
    namespace.fold().await;
    let source = namespace.file("/f", &bytes).await;
    namespace
        .commit("copy", vec![copy("/f", "/copy")], Vec::new())
        .await;
    namespace
        .commit(
            "delete",
            vec![FilesystemOperation::DeletePath {
                path: AbsolutePath::parse("/f").expect("path"),
                behavior: loonfs_types::DeleteDirectoryBehavior::NonRecursive,
                expected_inode_id: None,
            }],
            Vec::new(),
        )
        .await;
    namespace.fold().await;
    namespace.compact_revisions_at_the_head(&source).await;
    let copied = namespace.file("/copy", &bytes).await;
    namespace.compact_every_layout_run(&copied).await;
    assert_eq!(
        chain_rows(&copied).await,
        (vec![(900, 900)], vec![(0, 900)])
    );
    copied
        .assert_read_bytes(&[(0, 900), (0, 1), (899, 900)])
        .await;
}

/// Checks that a retry of a copy under the same commit ID returns the first
/// commit from its receipt and copies nothing again. The plan of a copy of a
/// small file draws a new content ID, and the commit's fingerprint covers
/// the copy's source and destination, not that content ID.
#[tokio::test]
async fn a_retried_copy_returns_the_first_commit() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/f", &bytes)]).await;
    namespace.fold().await;
    let first = publish(
        &mut namespace.engine,
        &namespace.context,
        request("copy", vec![copy("/f", "/copy")]),
    )
    .await
    .expect("copy");
    let copied = namespace.file("/copy", &bytes).await;
    let again = publish(
        &mut namespace.engine,
        &namespace.context,
        request("copy", vec![copy("/f", "/copy")]),
    )
    .await
    .expect("retry");
    assert_eq!(again, first);
    let after = namespace.file("/copy", &bytes).await;
    assert_eq!(
        (after.content_ref, after.revision_no, after.head_seq),
        (copied.content_ref, RevisionNo(1), first.committed_seq)
    );
}

/// Checks that one commit that puts one inline value to two paths and copies
/// one of those files gives the two puts one new chain and the copy a chain
/// of its own: the commit includes one piece at offset 0 for each chain, and
/// no revision has a layout. A fold writes one bytes row for each chain.
#[tokio::test]
async fn a_put_and_a_copy_of_it_in_one_commit_start_two_chains() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(500);
    let value = inline(Bytes::copy_from_slice(&bytes));
    assert_eq!(
        namespace
            .commit_writes_values(
                "put-and-copy",
                vec![
                    put("/a", value.content_ref()),
                    put("/c", value.content_ref()),
                    copy("/a", "/b"),
                ],
                vec![value.clone()],
            )
            .await,
        Vec::<String>::new()
    );
    let [a, c, b] = [
        namespace.file("/a", &bytes).await,
        namespace.file("/c", &bytes).await,
        namespace.file("/b", &bytes).await,
    ];
    assert_eq!(a.content_ref, c.content_ref);
    assert_ne!(a.content_ref.content_id, value.content_ref().content_id);
    assert_ne!(b.content_ref.content_id, a.content_ref.content_id);
    let (revisions, pieces) = namespace.newest_commit().await;
    assert_eq!(
        revisions,
        [
            (a.content_ref.clone(), None),
            (a.content_ref.clone(), None),
            (b.content_ref.clone(), None)
        ]
    );
    let mut piece_ids: Vec<_> = pieces
        .iter()
        .map(|piece| (piece.content_id.clone(), piece.offset, piece.bytes.clone()))
        .collect();
    piece_ids.sort();
    let mut expected = vec![
        (a.content_ref.content_id.clone(), 0, bytes.clone()),
        (b.content_ref.content_id.clone(), 0, bytes.clone()),
    ];
    expected.sort();
    assert_eq!(piece_ids, expected);
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    for file in [&a, &b] {
        assert_eq!(chain_rows(file).await, (vec![(500, 500)], vec![(0, 500)]));
        file.assert_read_bytes(&[(0, 500), (250, 251)]).await;
    }
}
