//! The merge index: one row for each merge, written from the WAL tail and by
//! a fold, read newest first for each fork, and compacted with the commits
//! group.

use super::expired_deletion_rows::{compact_group, family_rows};
use super::*;
use loonfs_types::format::manifest::MergeIndexRecord;
use loonfs_types::format::wal::{ForkRange, MergeRecord};
use loonfs_types::Commit;

fn fork(name: &str) -> NamespaceId {
    NamespaceId::parse(name).expect("namespace")
}

async fn publish<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    candidate: CommitCandidate,
) -> Commit {
    crate::test_support::NamespaceFixture::new(store, namespace_id, &test_context())
        .publish_candidates(vec![candidate])
        .await
        .pop()
        .expect("one result")
        .expect("publish the commit")
}

/// Publishes a merge of `fork_name`'s commits above `after_seq`, through
/// `through_seq`, from a fork made at `fork_point_seq`, whose record also
/// covers `covered`, each a fork's name and its range.
async fn publish_merge<S: ObjectStore>(
    store: &S,
    namespace_id: &NamespaceId,
    fork_name: &str,
    fork_point_seq: u64,
    (after_seq, through_seq): (u64, u64),
    covered: &[(&str, u64, u64)],
) -> Commit {
    let merge = MergeRecord {
        source_namespace_id: fork(fork_name),
        source_after_seq: CommitSeq(after_seq),
        source_through_seq: CommitSeq(through_seq),
        covered_ranges: covered
            .iter()
            .map(|&(name, after_seq, through_seq)| ForkRange {
                source_namespace_id: fork(name),
                source_after_seq: CommitSeq(after_seq),
                source_through_seq: CommitSeq(through_seq),
            })
            .collect(),
        conflict_report: Vec::new(),
    };
    let name = format!("merge-{fork_name}-{through_seq}");
    let intent = crate::test_support::create_directory_request(&name, &name);
    let fork_inode_id = InodeId::generate(CommitSeq(through_seq), NonZeroU32::MIN);
    let candidate = CommitCandidate::new(intent).with_merge(
        merge,
        CommitSeq(fork_point_seq),
        BTreeMap::from([(0, fork_inode_id)]),
    );
    publish(store, namespace_id, candidate).await
}

/// The merge index row of a published merge.
fn indexed(commit: &Commit) -> MergeIndexRecord {
    let merge = commit.merge.as_ref().expect("a merge");
    MergeIndexRecord {
        source_namespace_id: merge.source_namespace_id.clone(),
        committed_seq: commit.committed_seq,
        source_after_seq: merge.source_after_seq,
        source_through_seq: merge.source_through_seq,
        covered_by_namespace_id: merge.source_namespace_id.clone(),
    }
}

async fn newest_merge<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    fork_name: &str,
) -> Option<MergeIndexRecord> {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_metadata_view()
        .await
        .expect("read view")
        .metadata_view()
        .newest_merge(&fork(fork_name))
        .await
        .expect("merge lookup")
}

/// Checks that the projected tail and a fold both produce a merge index row
/// for each range that a merge covers, under the range's fork, and that a
/// scan of one fork's prefix returns that fork's rows newest first, and no
/// other fork's.
#[tokio::test]
async fn merges_are_indexed_in_the_tail_and_the_fold_newest_first_for_each_fork() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    bootstrap_namespace(&store, &namespace_id, &test_context())
        .await
        .expect("bootstrap");
    let first = publish_merge(&store, &namespace_id, "fork-a", 3, (3, 7), &[]).await;
    let other = publish_merge(
        &store,
        &namespace_id,
        "fork-b",
        0,
        (0, 4),
        &[("fork-c", 2, 6)],
    )
    .await;
    let repeat = publish_merge(&store, &namespace_id, "fork-a", 3, (7, 9), &[]).await;
    let covered = MergeIndexRecord {
        source_namespace_id: fork("fork-c"),
        committed_seq: other.committed_seq,
        source_after_seq: CommitSeq(2),
        source_through_seq: CommitSeq(6),
        covered_by_namespace_id: fork("fork-b"),
    };
    let expected = [
        indexed(&repeat),
        indexed(&first),
        indexed(&other),
        covered.clone(),
    ]
    .map(MetadataRow::Merge);

    let tail_rows = crate::test_support::namespace_store(&store, &namespace_id)
        .load_manifest_projection(crate::test_support::observed_now())
        .await
        .expect("projection")
        .tail_state
        .combined_rows();
    assert_eq!(
        manifest_rows_for_family(&tail_rows, ApiMetadataRowFamily::Merges),
        expected
    );
    assert_eq!(
        newest_merge(&store, &namespace_id, "fork-a").await,
        Some(indexed(&repeat))
    );

    crate::test_support::namespace_store(&store, &namespace_id)
        .fold_as_test_writer()
        .await
        .expect("fold the merges");
    assert_eq!(
        family_rows(&store, &namespace_id, ApiMetadataRowFamily::Merges).await,
        expected
    );
    let current = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest");
    let fork_a = super::super::metadata_basis_from_manifest(&store, None, &current)
        .segments
        .scan_range(
            ApiMetadataRowFamily::Merges,
            &lookup_keys::merge_prefix(&fork("fork-a")),
            string_prefix_upper_bound(&lookup_keys::merge_prefix(&fork("fork-a"))).as_deref(),
            usize::MAX,
            None,
            scan::BlocksPerRefill::One,
        )
        .await
        .expect("scan the fork's merges")
        .into_iter()
        .map(|(_, row)| row)
        .collect::<Vec<_>>();
    assert_eq!(fork_a, expected[..2]);
    for (fork_name, newest) in [
        ("fork-a", Some(indexed(&repeat))),
        ("fork-b", Some(indexed(&other))),
        ("fork-c", Some(covered.clone())),
        ("fork", None),
    ] {
        assert_eq!(
            newest_merge(&store, &namespace_id, fork_name).await,
            newest,
            "{fork_name}"
        );
    }
}

/// Checks that a base compaction of the commits group removes the merge
/// index row of a merge below the retention floor, together with its commit
/// row and receipt, and keeps the rows at and above the floor.
#[tokio::test]
async fn merge_rows_compact_with_the_commits_group_and_leave_no_row_below_the_floor() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("main").expect("namespace");
    let context = test_context();
    bootstrap_namespace(&store, &namespace_id, &context)
        .await
        .expect("bootstrap");
    let first = publish_merge(&store, &namespace_id, "fork-a", 3, (3, 7), &[]).await;
    let floor = publish(
        &store,
        &namespace_id,
        CommitCandidate::new(crate::test_support::create_directory_request(
            "between", "between",
        )),
    )
    .await
    .committed_seq;
    let repeat = publish_merge(&store, &namespace_id, "fork-a", 3, (7, 9), &[]).await;
    assert!(first.committed_seq < floor && floor < repeat.committed_seq);
    advance_floor_through(&store, &namespace_id, floor, &context).await;
    compact_group(&store, &namespace_id, MetadataFamilyGroup::Commits).await;

    assert_eq!(
        family_rows(&store, &namespace_id, ApiMetadataRowFamily::Merges).await,
        [MetadataRow::Merge(indexed(&repeat))]
    );
    for family in [
        ApiMetadataRowFamily::Commits,
        ApiMetadataRowFamily::CommitReceipts,
    ] {
        let kept: BTreeSet<_> = family_rows(&store, &namespace_id, family)
            .await
            .iter()
            .map(row::manifest_row_commit_seq)
            .collect();
        assert_eq!(
            kept,
            BTreeSet::from([floor, repeat.committed_seq]),
            "{family:?}"
        );
    }
    assert_eq!(
        newest_merge(&store, &namespace_id, "fork-a").await,
        Some(indexed(&repeat))
    );
}
