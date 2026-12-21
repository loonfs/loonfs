//! Store reads of a merge of many commits.

use loonfs::publish::{CommitCandidate, CommitIntent, FilesystemOperation, InlineContent};
use loonfs::test_support::writer;
use loonfs::{
    CommitId, MaintenanceCancellation, MergeForkOptions, MetadataMaintenanceOutcome,
    SharedObjectStore,
};
use loonfs_core::test_support::STORE_READS_IN_FLIGHT;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::bytes::incompressible_bytes;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{ConcurrencyWatchStore, KeyPredicate, RecordingStore};
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::{AbsolutePath, ChecksumAlgorithm, ContentId, FileContent};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tempfile::tempdir;

/// Checks that a cold merge reads a fork's `inodes` and
/// `direntry_bindings_by_child` segments in a few GETs of many blocks.
///
/// The fork creates 20,000 directories in path order, 500 directories in
/// each commit. After compaction, most of the directories' inode rows fill one
/// segment of about 48 blocks (460 KB stored), and most of their child
/// binding rows fill one segment of about 128 blocks (740 KB stored), in the
/// order of the directories' inode IDs. A merge of the fork reads the inode
/// row, the parent binding, and the subtree tombstone of each directory, in
/// inode ID order. Before it looks up those rows, it loads their blocks for
/// up to 16,384 directories at a time, and a load joins neighboring blocks
/// into GETs of up to 1 MiB. So the merge sends 2 GETs of each segment's
/// data blocks, one for each of its two loads, and the test allows 6 for
/// each segment. Without loads, each lookup fetches the block with its
/// directory's rows, and the merge sends one GET for each block, 48 and 128.
///
/// After compaction, the fork commits one more directory and folds it, and
/// the merge stops at the last of the 20,000 directories' commits. A merge
/// through a split hint reads the fork at a sequence below its newest run,
/// so the merge's lookups merge every run, and the test checks that the
/// loads cover the blocks of those lookups too.
#[tokio::test]
async fn a_cold_merge_reads_a_forks_inode_and_binding_segments_in_a_few_data_gets() {
    const DIRECTORIES: usize = 20_000;
    let temporary = tempdir().expect("temporary directory");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temporary.path()).expect("local store"));
    let [source, fork] = ["cold-merge-source", "cold-merge-fork"].map(namespace_id);
    let actor = loonfs_test_support::test_actor();
    let writer = writer(store.clone(), "cold-merge-writer").await;
    let maintenance = writer.clone();
    writer.create_namespace(&source).await.expect("source");
    writer
        .open_namespace(&source)
        .await
        .expect("open the source")
        .create_directory("/dirs")
        .await
        .expect("directory");
    writer.fork_namespace(&source, &fork).await.expect("fork");
    let fork_writer = writer.open_namespace(&fork).await.expect("open the fork");
    let paths: Vec<_> = (0..DIRECTORIES)
        .map(|index| AbsolutePath::parse(format!("/dirs/d-{index:05}")).expect("directory path"))
        .collect();
    let mut through_seq = None;
    for (batch, paths) in paths.chunks(500).enumerate() {
        let commit = fork_writer
            .commit(CommitIntent {
                commit_id: CommitId::parse(format!("batch-{batch}")).expect("commit id"),
                actor_id: actor.clone(),
                subject: None,
                message: None,
                operations: paths
                    .iter()
                    .map(|path| FilesystemOperation::CreateDirectory {
                        path: path.clone(),
                        parents: false,
                    })
                    .collect(),
                preconditions: Vec::new(),
            })
            .await
            .expect("commit batch");
        through_seq = Some(commit.committed_seq);
        maintenance
            .open_namespace(&fork)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold batch");
    }
    for pass in 0.. {
        assert!(pass < 16, "compaction catches up");
        let report = maintenance
            .open_namespace(&fork)
            .await
            .expect("open namespace")
            .maintain_metadata(&MaintenanceCancellation::new())
            .await
            .expect("compact");
        if report.outcome == MetadataMaintenanceOutcome::CaughtUp {
            break;
        }
    }
    fork_writer
        .create_directory("/later")
        .await
        .expect("a later directory");
    maintenance
        .open_namespace(&fork)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the later directory");
    // Each segment's data blocks end where its filter and index blocks
    // start. A segment of at most 256 KiB is fetched whole on its first
    // read, so the test checks the larger ones.
    let large_segments: Vec<_> = loonfs_core::test_support::namespace_store(&store, &fork)
        .load_current_manifest()
        .await
        .expect("load manifest")
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| {
            matches!(
                segment.family,
                MetadataRowFamily::Inodes | MetadataRowFamily::DirentryBindingsByChild
            )
        })
        .map(|segment| {
            (
                segment.family,
                metadata_segment_object_key(segment),
                segment.index_block.offset.min(segment.filter_block.offset),
            )
        })
        .filter(|(_, _, data_end)| *data_end > 256 * 1024)
        .collect();
    assert_eq!(
        large_segments
            .iter()
            .map(|(family, _, _)| *family)
            .collect::<BTreeSet<_>>(),
        BTreeSet::from([
            MetadataRowFamily::Inodes,
            MetadataRowFamily::DirentryBindingsByChild
        ]),
        "each family has a segment too large to fetch whole: {large_segments:?}"
    );
    let data_ends: BTreeMap<String, u64> = large_segments
        .into_iter()
        .map(|(_, key, data_end)| (key, data_end))
        .collect();

    let recording = Arc::new(RecordingStore::metadata_segments(store));
    let merger = loonfs::test_support::writer(recording.clone(), "cold-merge-merger").await;
    merger
        .open_namespace(&source)
        .await
        .expect("open the source")
        .merge_fork_with_options(
            &fork,
            &MergeForkOptions {
                through_seq,
                ..Default::default()
            },
        )
        .await
        .expect("merge");
    let gets = recording.take_gets();
    for (key, data_end) in &data_ends {
        let data_gets: Vec<_> = gets
            .iter()
            .filter(|(get_key, range)| {
                get_key == key && range.is_none_or(|(start, _)| start < *data_end)
            })
            .collect();
        assert!(
            data_gets.len() <= 6,
            "{} GETs of data blocks of {key}: {data_gets:?}",
            data_gets.len()
        );
    }
}

/// Checks that a cold merge looks up the layouts of the files that it merges
/// several at a time.
///
/// The fork creates 600 files of 2 KiB of bytes that don't compress, and a
/// fold stores each file's bytes in its layout row's inline extent. The
/// layout rows fill one segment of about 1.2 MB, ordered by content ID, which
/// is random, so the files' layouts are in different blocks in no order. A
/// merge that looked the layouts up one at a time would keep one GET of the
/// segment in flight at once. The test watches this segment's GETs alone, so
/// it checks `STORE_READS_IN_FLIGHT` against the lookups' reads of one
/// segment, not against all of the merge's reads.
#[tokio::test]
async fn a_cold_merge_looks_up_a_forks_layouts_several_at_a_time() {
    const FILES: usize = 600;
    let temporary = tempdir().expect("temporary directory");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temporary.path()).expect("local store"));
    let [source, fork] = ["layout-merge-source", "layout-merge-fork"].map(namespace_id);
    let writer = writer(store.clone(), "layout-merge-writer").await;
    writer.create_namespace(&source).await.expect("source");
    writer.fork_namespace(&source, &fork).await.expect("fork");
    let fork_writer = writer.open_namespace(&fork).await.expect("open the fork");
    for batch in 0..FILES / 200 {
        let values: Vec<_> = (0..200)
            .map(|index| {
                InlineContent::new(
                    ContentId::generate(),
                    incompressible_bytes((batch * 200 + index) as u64, 2048).into(),
                    ChecksumAlgorithm::Crc64nvme,
                )
            })
            .collect();
        let operations = values
            .iter()
            .enumerate()
            .map(|(index, value)| FilesystemOperation::PutFile {
                path: AbsolutePath::parse(format!("/f-{batch}-{index:03}")).expect("path"),
                content: FileContent::Ref(value.content_ref().clone()),
                behavior: loonfs::DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            })
            .collect();
        fork_writer
            .commit_candidate(CommitCandidate::with_inline_content(
                CommitIntent {
                    commit_id: CommitId::parse(format!("files-{batch}")).expect("commit id"),
                    actor_id: loonfs_test_support::test_actor(),
                    subject: None,
                    message: None,
                    operations,
                    preconditions: Vec::new(),
                },
                Vec::new(),
                values,
            ))
            .await
            .expect("commit the files");
    }
    fork_writer.fold_wal().await.expect("fold the files");
    let layout_segments: Vec<_> = loonfs_core::test_support::namespace_store(&store, &fork)
        .load_current_manifest()
        .await
        .expect("load manifest")
        .payload()
        .runs
        .iter()
        .flat_map(|run| &run.segments)
        .filter(|segment| segment.family == MetadataRowFamily::ContentLayouts)
        .map(metadata_segment_object_key)
        .collect();
    assert_eq!(layout_segments.len(), 1, "{layout_segments:?}");
    let layouts = layout_segments[0].clone();

    let watched = Arc::new(ConcurrencyWatchStore::new(
        store,
        KeyPredicate::exact(layouts),
    ));
    let merger = loonfs::test_support::writer(watched.clone(), "layout-merge-merger").await;
    merger
        .open_namespace(&source)
        .await
        .expect("open the source")
        .merge_fork_with_options(&fork, &MergeForkOptions::default())
        .await
        .expect("merge");
    let reads = watched.reads();
    assert!(
        (2..=STORE_READS_IN_FLIGHT).contains(&reads.peak_in_flight),
        "{reads:?}"
    );
}
