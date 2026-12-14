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
    async fn assert_copied_by_value(&self, source: &ContentRef, copied: &InlineFile) {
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
    async fn compact_every_layout_run(&mut self, file: &InlineFile) {
        let (_, runs) = file.layout_group_runs().await;
        file.compact_oldest_layout_runs(runs.len()).await;
        self.claim_again().await;
    }
}

/// Returns the number of object extents in the greatest layout of `file`'s
/// chain.
async fn layout_extents(file: &InlineFile) -> usize {
    file.greatest_layout().await.extents.len()
}

/// Returns `length` bytes that count up from 0 and wrap, so that each range
/// of a file reads different bytes.
fn counting(length: usize) -> Vec<u8> {
    (0..=u8::MAX).cycle().take(length).collect()
}

/// Checks that a copy of a file in an inline extent is a put of the file's
/// bytes: the copy sends no content request, its revision has a new content
/// ID and no layout, and its commit includes the bytes. A fold writes the
/// bytes to the copy's layout row with no content request, and both
/// files read whole and by range before and after the fold, and after a base
/// compaction of every run of the layouts group.
#[tokio::test]
async fn a_copy_of_a_file_in_an_inline_extent_is_a_put_of_its_bytes() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/f", &bytes)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let source = namespace.file("/f", &bytes).await;
    assert_eq!(
        chain_layouts(&source).await,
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
        chain_layouts(&copied).await,
        (vec![(900, 900)], vec![(0, 900)])
    );
}

/// Checks that a restore of an earlier revision that is a shorter prefix of
/// an inline extent is a put of the revision's bytes. A put of 100 bytes and an
/// append of 50 before one fold make one 150-byte inline extent, and the restore of
/// revision 1 reads the inline extent's first 100 bytes. Every revision reads before
/// and after a fold and after a base compaction of every run of the layouts
/// group, and the fold writes the restored bytes to the new chain's layout row.
#[tokio::test]
async fn a_restore_of_a_revision_that_an_inline_extent_covers_is_a_put_of_its_bytes() {
    let mut namespace = Namespace::new().await;
    let second = counting(150);
    let first = second[..100].to_vec();
    namespace.put("put", &[("/f", &first)]).await;
    namespace.append("append", "/f", &second[100..]).await;
    namespace.fold().await;
    let chain = namespace.file("/f", &second).await;
    assert_eq!(
        chain_layouts(&chain).await,
        (vec![(150, 150)], vec![(0, 150)])
    );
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
        chain_layouts(&restored).await,
        (vec![(100, 100)], vec![(0, 100)])
    );
}

/// Checks that a copy of a file whose bytes are still pieces in the WAL tail
/// is a put of those bytes with no content request, and that the fold after
/// it writes an inline extent for each of the two chains and no object.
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
        assert_eq!(
            chain_layouts(file).await,
            (vec![(720, 720)], vec![(0, 720)])
        );
        file.assert_read_bytes(&[(0, 720), (690, 710)]).await;
    }
}

/// Checks the inline threshold of a copy. A copy of a file of exactly the
/// threshold in an inline extent is a put of its bytes. After an append of 1 byte
/// that stays in the tail, a copy of the file, one byte over the threshold,
/// keeps the file's chain and writes the inline extent's bytes and the piece to one
/// span object of the chain, which the copy's layout lists.
#[tokio::test]
async fn a_copy_at_the_threshold_is_a_put_and_one_byte_over_writes_an_object() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(THRESHOLD);
    namespace.put("put", &[("/f", &bytes)]).await;
    assert_eq!(namespace.fold().await, Vec::<String>::new());
    let size = u64_from_usize(THRESHOLD);
    let source = namespace.file("/f", &bytes).await;
    assert_eq!(chain_layouts(&source).await.0, [(size, size)]);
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
            layout.inline_extent_bytes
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
/// writes no object. A fold writes each chain's new bytes to an inline extent.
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
        chain_layouts(&grown_source).await,
        (vec![(900, 900), (901, 901)], vec![(0, 900), (0, 901)])
    );
    assert_eq!(
        chain_layouts(&grown_copy).await,
        (vec![(901, 901)], vec![(0, 901)])
    );
    for file in [&grown_source, &grown_copy] {
        file.assert_read_bytes(&[(0, 901), (899, 901)]).await;
    }
}

/// Checks that a copy of a small file reads after its source is deleted,
/// the retention floor moves past the delete, and base compactions of every
/// run of the revisions group and of the layouts group follow, because the
/// copy's bytes are in its own chain's inline extent. The compaction drops
/// every layout row of the source's chain.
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
    assert_eq!(chain_layouts(&source).await, (Vec::new(), Vec::new()));
    assert_eq!(
        chain_layouts(&copied).await,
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
/// no revision has a layout. A fold writes one inline extent for each chain.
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
        assert_eq!(
            chain_layouts(file).await,
            (vec![(500, 500)], vec![(0, 500)])
        );
        file.assert_read_bytes(&[(0, 500), (250, 251)]).await;
    }
}

/// Checks that a commit of restores whose bytes would take its WAL record
/// past `MAX_WAL_OBJECT_INLINE_CONTENT_BYTES` fails with `CommitTooLarge`,
/// the error that the check after planning returns, and not with an
/// operation's error, and that a commit of one restore fewer, which reaches
/// the limit exactly, commits. Each restore reads the file's one revision,
/// of the threshold's size, from an inline extent.
#[tokio::test]
async fn restores_past_the_inline_limit_make_the_commit_too_large() {
    use loonfs_types::format::wal::MAX_WAL_OBJECT_INLINE_CONTENT_BYTES as MAX;
    let mut namespace = Namespace::new().await;
    let bytes = counting(THRESHOLD);
    namespace.put("put", &[("/f", &bytes)]).await;
    namespace.fold().await;
    let source = namespace.file("/f", &bytes).await;
    assert_eq!(
        layout_extents(&source).await,
        0,
        "the file is in an inline extent"
    );
    let restores = |count: usize| (0..count).map(|_| restore("/f", 1)).collect::<Vec<_>>();
    let fitting = MAX / THRESHOLD;
    let error = publish(
        &mut namespace.engine,
        &namespace.context,
        request("too-many", restores(fitting + 1)),
    )
    .await
    .expect_err("the restores pass the limit");
    std::assert_matches!(
        error,
        CoreError::CommitTooLarge { estimated_bytes, max_bytes }
            if max_bytes == MAX && estimated_bytes == MAX + THRESHOLD
    );
    publish(
        &mut namespace.engine,
        &namespace.context,
        request("at-the-limit", restores(fitting)),
    )
    .await
    .expect("the restores reach the limit exactly");
    let restored = namespace.file("/f", &bytes).await;
    assert_eq!(
        restored.revision_no,
        RevisionNo(1 + u64_from_usize(fitting))
    );
    assert_ne!(
        restored.content_ref.content_id,
        source.content_ref.content_id
    );
}

/// Checks that a copy reads bytes that earlier operations of its own commit
/// wrote. One commit copies `/a` to `/b`, appends to `/b`, and copies `/b`
/// to `/c`: `/b` gets a new chain whose append extends it in place at the
/// copied bytes' end, and `/c` gets another new chain whose one piece is the
/// bytes of `/b` after the append. No revision has a layout, and the commit
/// writes no object.
#[tokio::test]
async fn a_copy_of_a_copy_appended_in_one_commit_reads_the_first_copys_bytes() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(900);
    namespace.put("put", &[("/a", &bytes)]).await;
    namespace.fold().await;
    let source = namespace.file("/a", &bytes).await;
    assert_eq!(
        namespace
            .commit_writes(
                "copy-append-copy",
                vec![copy("/a", "/b"), append("/b", b"!"), copy("/b", "/c")],
            )
            .await,
        Vec::<String>::new()
    );
    let grown = [bytes.as_slice(), b"!"].concat();
    let b = namespace.file("/b", &grown).await;
    let c = namespace.file("/c", &grown).await;
    let ids = [
        &source.content_ref.content_id,
        &b.content_ref.content_id,
        &c.content_ref.content_id,
    ];
    assert_eq!(BTreeSet::from(ids).len(), 3, "{ids:?}");
    let (revisions, pieces) = namespace.newest_commit().await;
    assert_eq!(
        revisions,
        [
            (
                ContentRef::blob_v1(
                    b.content_ref.content_id.clone(),
                    &bytes,
                    source.content_ref.checksum.algorithm()
                ),
                None
            ),
            (b.content_ref.clone(), None),
            (c.content_ref.clone(), None),
        ]
    );
    assert_eq!(
        pieces
            .iter()
            .map(|piece| (&piece.content_id, piece.offset, piece.bytes.as_slice()))
            .collect::<Vec<_>>(),
        [
            (&b.content_ref.content_id, 0, bytes.as_slice()),
            (&b.content_ref.content_id, 900, b"!".as_slice()),
            (&c.content_ref.content_id, 0, grown.as_slice()),
        ]
    );
    for file in [&b, &c] {
        file.assert_read_bytes(&[(0, 901), (899, 901)]).await;
    }
}

/// Checks that a copy of a file over the inline threshold that the copy's
/// own commit put inline keeps the file's chain. The commit puts a value of
/// the threshold's size, appends 1 byte, and copies the file: the copy
/// refers to the put's chain, and no revision of that chain has a layout,
/// because the commit includes the chain's piece at offset 0. The commit
/// writes no object, and a fold writes the chain to one object.
#[tokio::test]
async fn a_copy_over_the_threshold_of_a_file_put_in_its_commit_keeps_the_chain() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(THRESHOLD);
    let value = inline(Bytes::copy_from_slice(&bytes));
    assert_eq!(
        namespace
            .commit_writes_values(
                "put-append-copy",
                vec![
                    put("/a", value.content_ref()),
                    append("/a", b"!"),
                    copy("/a", "/b"),
                ],
                vec![value],
            )
            .await,
        Vec::<String>::new()
    );
    let grown = [bytes.as_slice(), b"!"].concat();
    let a = namespace.file("/a", &grown).await;
    let b = namespace.file("/b", &grown).await;
    assert_eq!(b.content_ref, a.content_ref);
    let (revisions, pieces) = namespace.newest_commit().await;
    assert!(
        revisions.iter().all(|(_, layout)| layout.is_none()),
        "{revisions:?}"
    );
    assert_eq!(
        pieces
            .iter()
            .map(|piece| (&piece.content_id, piece.offset))
            .collect::<Vec<_>>(),
        [
            (&a.content_ref.content_id, 0),
            (&a.content_ref.content_id, u64_from_usize(THRESHOLD))
        ]
    );
    assert_eq!(namespace.fold().await.len(), 1);
    let size = u64_from_usize(THRESHOLD) + 1;
    for file in [&a, &b] {
        file.assert_read_bytes(&[(0, size), (size - 2, size)]).await;
    }
}

/// Checks what the object fallback writes for a restore of a revision whose
/// chain has an object extent and later pieces in the tail. The file is an
/// upload of 100 bytes, then appends of 10 and 5 bytes before a fold, and
/// the restore of the 110-byte revision keeps the chain. Validation writes
/// every piece of the chain in the tail, all 15 bytes, to one span object,
/// and the restore's layout lists the upload's whole object and an extent
/// that takes the span object's first 10 bytes.
#[tokio::test]
async fn a_restore_with_pieces_in_the_tail_writes_every_piece_and_takes_what_it_needs() {
    let mut namespace = Namespace::new().await;
    let bytes = counting(115);
    namespace.upload("upload", "/f", &bytes[..100]).await;
    namespace.append("ten", "/f", &bytes[100..110]).await;
    namespace.append("five", "/f", &bytes[110..]).await;
    let written = namespace
        .commit_writes("restore", vec![restore("/f", 2)])
        .await;
    let [span_key] = written.as_slice() else {
        panic!("expected one content write, got {written:?}");
    };
    let restored = namespace.file("/f", &bytes[..110]).await;
    let (revisions, pieces) = namespace.newest_commit().await;
    assert_eq!(pieces, []);
    let [(content_ref, Some(layout))] = revisions.as_slice() else {
        panic!("expected one revision with a layout, got {revisions:?}");
    };
    assert_eq!(*content_ref, restored.content_ref);
    let pool_id = pool_id(&namespace.store).await;
    assert_eq!(
        layout
            .extents
            .iter()
            .map(|extent| (
                crate::storage::content_location::extent_object_key(&pool_id, extent),
                extent.object_bytes,
                extent.offset,
                extent.length
            ))
            .collect::<Vec<_>>()[1..],
        [(span_key.clone(), 15, 0, 10)]
    );
    assert_eq!(
        (layout.extents[0].object_bytes, layout.extents[0].length),
        (100, 100)
    );
    restored.assert_read_bytes(&[(0, 110), (95, 105)]).await;
    namespace.fold().await;
    restored.assert_read_bytes(&[(0, 110), (95, 105)]).await;
    assert_revision_reads(&restored.at_revision(3, &bytes)).await;
}

/// Checks the copies of an empty file. Before a fold, the file's location is
/// its empty piece in the tail, which has no object extent, so a copy is a
/// put of 0 bytes under a new content ID. After a fold, the location of a
/// zero-byte reference with no piece in the tail is one empty whole extent,
/// so a copy keeps the file's reference. Neither copy writes an object.
#[tokio::test]
async fn a_copy_of_an_empty_file_is_a_put_until_a_fold() {
    let mut namespace = Namespace::new().await;
    namespace.put("put", &[("/empty", b"")]).await;
    let source = namespace.file("/empty", b"").await;
    assert_eq!(
        namespace
            .commit_writes("before", vec![copy("/empty", "/before")])
            .await,
        Vec::<String>::new()
    );
    let before = namespace.file("/before", b"").await;
    namespace
        .assert_copied_by_value(&source.content_ref, &before)
        .await;
    namespace.fold().await;
    assert_eq!(
        namespace
            .commit_writes("after", vec![copy("/empty", "/after")])
            .await,
        Vec::<String>::new()
    );
    let after = namespace.file("/after", b"").await;
    assert_eq!(after.content_ref, source.content_ref);
    let (revisions, pieces) = namespace.newest_commit().await;
    assert_eq!(pieces, []);
    let [(content_ref, Some(layout))] = revisions.as_slice() else {
        panic!("expected one revision with a layout, got {revisions:?}");
    };
    assert_eq!(*content_ref, source.content_ref);
    assert_eq!(
        layout
            .extents
            .iter()
            .map(|extent| extent.length)
            .collect::<Vec<_>>(),
        [0]
    );
    for file in [&before, &after] {
        file.assert_read_bytes(&[]).await;
    }
}

/// Checks that an upload waiting for its caller's body takes no permit of
/// the engine's content writes. With one permit in each pool and an upload
/// waiting for the second part of its body, a copy whose commit writes a
/// span object still commits.
#[tokio::test]
async fn a_commit_writes_content_while_an_upload_waits_for_its_caller() {
    use futures::StreamExt;

    let mut namespace = Namespace::new().await;
    let one = || crate::Permits::new(std::num::NonZeroUsize::MIN, None);
    let components = crate::namespace::store::NamespaceStore {
        write_permits: Arc::new(crate::WritePermits::new(one(), one())),
        ..crate::test_support::namespace_store(
            Arc::clone(&namespace.store),
            &namespace.namespace_id(),
        )
    };
    namespace.engine = NamespaceCommitEngine::new(
        components.clone(),
        WriterId::parse("writer").expect("writer"),
    );
    namespace
        .engine
        .load_position_alone()
        .await
        .expect("acquire writer");
    let bytes = counting(THRESHOLD);
    namespace.put("put", &[("/f", &bytes)]).await;
    namespace.fold().await;
    namespace.append("append", "/f", b"!").await;

    let uploads = NamespaceEngine::writer(
        components.clone(),
        WriterId::parse("uploader").expect("writer"),
    );
    let context =
        crate::test_support::manifest_context(&namespace.store, &namespace.namespace_id()).await;
    let (second_part_awaited, second_part_polled) = tokio::sync::oneshot::channel();
    let body = futures::stream::once(async { Ok(Bytes::from_static(b"the first part")) })
        .chain(futures::stream::once(async move {
            second_part_awaited
                .send(())
                .expect("the test waits for the second part");
            std::future::pending().await
        }))
        .boxed();
    let mut upload = std::pin::pin!(uploads.stage_owned_stream(&context, body));
    tokio::select! {
        polled = second_part_polled => polled.expect("the upload waits for its second part"),
        _ = &mut upload => panic!("the upload finished without the rest of its body"),
    }
    let permits = &components.write_permits;
    assert_eq!(
        (
            permits.upload_writes().counts().running,
            permits.content_writes().counts().running
        ),
        (1, 0),
        "the waiting upload has an upload write permit and no content write permit"
    );

    let written = loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(30),
        namespace.commit_writes("over", vec![copy("/f", "/over")]),
    )
    .await
    .expect("the commit doesn't wait for the upload's caller");
    assert_eq!(
        written.len(),
        1,
        "the copy writes one span object: {written:?}"
    );
    let longer = [bytes.as_slice(), b"!"].concat();
    namespace
        .file("/over", &longer)
        .await
        .assert_read_bytes(&[(0, u64_from_usize(longer.len()))])
        .await;
    assert!(futures::poll!(upload).is_pending());
}
