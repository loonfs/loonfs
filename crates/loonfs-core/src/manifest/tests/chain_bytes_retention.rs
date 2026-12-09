//! Retention of bytes rows in a real compaction of the layouts group, over
//! runs that the tests write by hand, because no commit writes a bytes row.

use super::*;
use crate::compaction::plan::group_run_descriptors;
use crate::metadata::RevisionRecord;
use crate::segment::build::{MetadataSegmentPuts, MetadataSegmentWriter};
use crate::segment::index_block_load::SegmentWriter;
use loonfs_types::format::manifest::{ChainBytesRecord, ContentLayoutRecord};
use loonfs_types::{
    ContentExtent, ContentId, ContentLayout, ContentRef, ExtentObject, SpanObjectId,
};
use std::ops::Range;

const GROUP: MetadataFamilyGroup = MetadataFamilyGroup::ContentLayouts;

fn namespace_id() -> NamespaceId {
    NamespaceId::parse("chain-bytes").expect("namespace")
}

/// A content ID that sorts in the order of `number`, so the tests don't
/// depend on whether the revision filter matches a generated ID.
fn content_id(number: u8) -> ContentId {
    ContentId::parse(format!("con_{number:026}")).expect("content id")
}

/// A layout row of `size_bytes` whose one span extent stores the first
/// `extents_bytes` bytes, and whose rows extent is the rest.
fn layout(content_id: &ContentId, size_bytes: u64, extents_bytes: u64, seq: u64) -> MetadataRow {
    let extents = (extents_bytes > 0)
        .then(|| ContentExtent {
            content_id: content_id.clone(),
            object: ExtentObject::Span {
                object_id: SpanObjectId::generate(),
            },
            object_bytes: extents_bytes,
            object_checksum: loonfs_types::Checksum::crc64nvme(b""),
            offset: 0,
            length: extents_bytes,
        })
        .into_iter()
        .collect();
    MetadataRow::ContentLayout(ContentLayoutRecord {
        content_id: content_id.clone(),
        committed_seq: CommitSeq(seq),
        size_bytes,
        layout: ContentLayout {
            creator_namespace_id: namespace_id(),
            extents,
            rows_bytes: size_bytes - extents_bytes,
        },
    })
}

fn bytes_row(content_id: &ContentId, chain_bytes: Range<u64>, seq: u64) -> MetadataRow {
    let length = usize::try_from(chain_bytes.end - chain_bytes.start).expect("a short row");
    MetadataRow::ChainBytes(ChainBytesRecord {
        content_id: content_id.clone(),
        offset: chain_bytes.start,
        committed_seq: CommitSeq(seq),
        bytes: vec![7; length],
    })
}

fn family_of(row: &MetadataRow) -> ApiMetadataRowFamily {
    match row {
        MetadataRow::ContentLayout(_) => ApiMetadataRowFamily::ContentLayouts,
        MetadataRow::ChainBytes(_) => ApiMetadataRowFamily::ChainBytes,
        _ => ApiMetadataRowFamily::FileRevisions,
    }
}

/// Writes one run for each entry of `runs`, oldest first, at sequences 1,
/// 2, and on, and then a newest run that stores only one revision of each
/// of `revised`. The revision filter of a base compaction reads those
/// revisions, so it has to read a run that is newer than every run of the
/// layouts group. Returns the runs newest first, which is the order a
/// compaction's basis lists them in.
async fn write_runs(
    store: &LocalFsStore,
    revised: &[ContentId],
    mut runs: Vec<Vec<MetadataRow>>,
) -> Vec<MetadataRunManifest> {
    let namespace_id = namespace_id();
    let cache = MetadataSegmentCache::unshared(0);
    let mut puts = MetadataSegmentPuts::new(store, &cache, SegmentWriter::Compaction);
    let revision_seq = u64::try_from(runs.len() + 1).expect("a few runs");
    runs.push(
        revised
            .iter()
            .zip(2..)
            .map(|(content_id, inode)| {
                MetadataRow::FileRevision(RevisionRecord {
                    inode_id: InodeId(inode),
                    revision_no: RevisionNo(1),
                    committed_seq: CommitSeq(revision_seq),
                    commit_id: CommitId::parse("revision").expect("commit"),
                    committed_at_ms: 0,
                    committed_by: loonfs_types::ActorId::loonfs(),
                    delta_index: 0,
                    content_ref: ContentRef::blob_v1(
                        content_id.clone(),
                        b"bytes",
                        loonfs_types::ChecksumAlgorithm::Crc64nvme,
                    ),
                })
            })
            .collect(),
    );
    let mut written = Vec::new();
    for (position, mut rows) in runs.into_iter().enumerate() {
        let run_no = u64::try_from(position).expect("a few runs");
        rows.sort_by_key(|row| (family_of(row), row.row_key()));
        let mut segments = Vec::new();
        for family in ApiMetadataRowFamily::ALL {
            let family_rows: Vec<_> = rows.iter().filter(|row| family_of(row) == family).collect();
            if family_rows.is_empty() {
                continue;
            }
            let mut writer = MetadataSegmentWriter::new(family, &namespace_id);
            for row in family_rows {
                writer.push(row.clone(), &mut |_| {});
            }
            segments.push(MetadataFamilySegments {
                family,
                segments: writer.finish(&mut puts).await.expect("write a segment"),
            });
        }
        written.push(MetadataRunManifest {
            run_no: RunNo(run_no),
            run_seq: CommitSeq(run_no + 1),
            tier: if run_no == 0 {
                RunTier::Base
            } else {
                RunTier::Delta
            },
            segments,
        });
    }
    puts.finish().await.expect("finish the puts");
    written.reverse();
    written
}

/// Compacts the layouts group over the runs in `window` (positions oldest
/// first), as a base compaction when the window starts at the oldest run,
/// and returns the rows of the output run in row-key order.
async fn compact(
    store: &LocalFsStore,
    runs: &[MetadataRunManifest],
    window: Range<u64>,
) -> crate::error::Result<Vec<MetadataRow>> {
    let head_seq = runs.iter().map(|run| run.run_seq).max().expect("runs");
    let layout_runs = runs
        .iter()
        .filter(|run| group_run_descriptors(run, GROUP).next().is_some())
        .count();
    let placement = if window.start == 0 {
        plan::CompactionPlacement::Base {
            output_seq: head_seq,
            window: if window.end == u64::try_from(layout_runs).expect("a few runs") {
                plan::BaseWindow::EveryRun
            } else {
                plan::BaseWindow::OldestRuns
            },
        }
    } else {
        plan::CompactionPlacement::Delta {
            output_seq: CommitSeq(window.end),
        }
    };
    let inputs = window.map(RunNo).collect();
    let spec = MetadataCompactionSpec::new(GROUP, inputs, 0, placement, head_seq);
    let cache = MetadataSegmentCache::unshared(0);
    let basis = scan::VerifiedMetadataSegments::from_runs(store, &cache, runs.to_vec());
    let report = run_metadata_compaction(
        &basis,
        &cache,
        &namespace_id(),
        &spec,
        MetadataRunPolicy::default(),
        &MaintenanceCancellation::default(),
    )
    .await?
    .expect("not cancelled");
    let mut rows = Vec::new();
    for descriptor in &report.output_segments {
        let (index, _) = index_block_load::load_segment_index_for_compaction(store, descriptor)
            .await
            .expect("index");
        let blocks =
            data_block_load::load_segment_data_block_span(store, None, None, descriptor, &index)
                .await
                .expect("blocks");
        rows.extend(blocks.iter().flat_map(|block| block.rows.iter().cloned()));
    }
    Ok(in_key_order(rows))
}

fn in_key_order(mut rows: Vec<MetadataRow>) -> Vec<MetadataRow> {
    rows.sort_by_key(MetadataRow::row_key);
    rows
}

/// Checks that a base compaction drops a chain's bytes rows only by the
/// chain's longest layout in its window, so a later layout outside the window
/// doesn't count, even when the later layout's object stores the rows. Also
/// checks that a compaction whose window leaves out the oldest run keeps
/// every bytes row, and that a chain whose window has no layout row keeps
/// its rows.
#[tokio::test]
async fn a_base_compaction_drops_bytes_rows_by_the_longest_layout_in_its_window() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let appended = content_id(1);
    let unlaid = content_id(2);
    // `appended` gets a 3-byte row, then a 2-byte row, then a fold that writes
    // all 5 bytes to one span object. `unlaid` has a row in the oldest run
    // and its layout in the newest.
    let first_row = bytes_row(&appended, 0..3, 1);
    let second_row = bytes_row(&appended, 3..5, 2);
    let second_layout = layout(&appended, 5, 0, 2);
    let object_layout = layout(&appended, 5, 5, 3);
    let unlaid_row = bytes_row(&unlaid, 0..4, 1);
    let unlaid_layout = layout(&unlaid, 4, 4, 3);
    let runs = write_runs(
        &store,
        &[appended.clone(), unlaid.clone()],
        vec![
            vec![
                layout(&appended, 3, 0, 1),
                first_row.clone(),
                unlaid_row.clone(),
            ],
            vec![second_layout.clone(), second_row.clone()],
            vec![object_layout.clone(), unlaid_layout.clone()],
        ],
    )
    .await;

    assert_eq!(
        compact(&store, &runs, 0..2).await.expect("compact"),
        in_key_order(vec![
            second_layout,
            first_row,
            second_row.clone(),
            unlaid_row
        ]),
        "the window's longest layout of `appended` stores every byte in rows"
    );
    assert_eq!(
        compact(&store, &runs, 0..3).await.expect("compact"),
        in_key_order(vec![object_layout.clone(), unlaid_layout.clone()]),
        "the newest layouts store every byte in objects"
    );
    assert_eq!(
        compact(&store, &runs, 1..3).await.expect("compact"),
        in_key_order(vec![object_layout, second_row, unlaid_layout]),
        "a window above the oldest run keeps every bytes row"
    );
}

/// Checks that a base compaction drops a bytes row that ends where the
/// longest layout's extents end, and keeps a row that starts there or
/// crosses that point. Also checks that a base compaction of every run of
/// the group drops the layout rows and bytes rows of a chain that no
/// revision refers to. The only revision that refers to the other chain is
/// in a run newer than every layout run, so the test fails if the revision
/// filter reads less than the whole basis.
#[tokio::test]
async fn a_base_compaction_keeps_the_bytes_rows_past_the_extents_of_referenced_chains() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let referenced = content_id(1);
    let unreferenced = content_id(2);
    // 10 bytes in an object, then 4 in rows.
    let longest = layout(&referenced, 14, 10, 1);
    let crosses = bytes_row(&referenced, 8..12, 1);
    let starts_at_the_end = bytes_row(&referenced, 10..14, 1);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&referenced),
        vec![vec![
            longest.clone(),
            bytes_row(&referenced, 6..10, 1),
            crosses.clone(),
            starts_at_the_end.clone(),
            layout(&unreferenced, 2, 0, 1),
            bytes_row(&unreferenced, 0..2, 1),
        ]],
    )
    .await;

    assert_eq!(
        compact(&store, &runs, 0..1).await.expect("compact"),
        in_key_order(vec![longest, crosses, starts_at_the_end]),
    );
}

/// Checks that a compaction refuses one bytes row key in two input runs.
#[tokio::test]
async fn one_bytes_row_key_in_two_runs_is_refused() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let chain = content_id(1);
    let row = bytes_row(&chain, 0..3, 1);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&chain),
        vec![vec![row.clone()], vec![row.clone()]],
    )
    .await;

    let error = compact(&store, &runs, 0..2)
        .await
        .expect_err("a repeated bytes row key is refused");
    let CoreError::NamespaceCorrupt(message) = &error else {
        panic!("a repeated row key is namespace corruption, got {error:?}");
    };
    assert!(
        message.contains("ChainBytes") && message.contains(&row.row_key()),
        "the error must name the family and the key, got: {message}"
    );
}

/// Checks that a base compaction whose window leaves out newer runs keeps
/// the rows of a chain that no revision refers to together with the
/// chain's longest layout in the window, which reads them. The chain has a
/// row and a layout of rows alone in the oldest run, and the next row with
/// a longer layout of rows alone in the second run. The newest run has a
/// restore's shorter layout of one object, which a commit in the tail could
/// also have. If the compaction dropped the layouts of rows and kept the
/// rows, the restore's layout would be the chain's longest, and an append
/// in place at its end would write a second row at the second row's
/// offset. A base compaction of every run drops every row of the chain.
#[tokio::test]
async fn an_unreferenced_chains_rows_stay_with_the_layout_that_reads_them() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let unreferenced = content_id(1);
    let referenced = content_id(2);
    let first_layout = layout(&unreferenced, 3, 0, 1);
    let first_row = bytes_row(&unreferenced, 0..3, 1);
    let second_layout = layout(&unreferenced, 5, 0, 2);
    let second_row = bytes_row(&unreferenced, 3..5, 2);
    let referenced_layout = layout(&referenced, 2, 2, 1);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&referenced),
        vec![
            vec![
                first_layout.clone(),
                first_row.clone(),
                referenced_layout.clone(),
            ],
            vec![second_layout.clone(), second_row.clone()],
            vec![layout(&unreferenced, 3, 3, 3)],
        ],
    )
    .await;

    assert_eq!(
        compact(&store, &runs, 0..1).await.expect("compact"),
        in_key_order(vec![
            first_layout,
            first_row.clone(),
            referenced_layout.clone()
        ]),
        "the window's longest layout of the chain reads its row"
    );
    assert_eq!(
        compact(&store, &runs, 0..2).await.expect("compact"),
        in_key_order(vec![
            second_layout,
            first_row,
            second_row,
            referenced_layout.clone()
        ]),
        "the window's longest layout of the chain reads both rows"
    );
    assert_eq!(
        compact(&store, &runs, 0..3).await.expect("compact"),
        vec![referenced_layout],
        "the window includes every run of the group"
    );
}

/// Checks that a base compaction whose window leaves out newer runs drops
/// every layout row of a chain that no revision refers to when the chain's
/// longest layout in the window has no rows extent, and drops the stale
/// rows that this layout's object stores, so no row stays without a layout
/// that reads it.
#[tokio::test]
async fn an_unreferenced_chain_of_objects_loses_its_layouts_and_stale_rows() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let unreferenced = content_id(1);
    let referenced = content_id(2);
    let referenced_layout = layout(&referenced, 2, 2, 1);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&referenced),
        vec![
            vec![
                layout(&unreferenced, 3, 0, 1),
                bytes_row(&unreferenced, 0..3, 1),
                referenced_layout.clone(),
            ],
            vec![layout(&unreferenced, 5, 5, 2)],
            vec![layout(&referenced, 2, 2, 3)],
        ],
    )
    .await;

    assert_eq!(
        compact(&store, &runs, 0..2).await.expect("compact"),
        vec![referenced_layout],
    );
}

/// Checks that a compaction refuses a layout row or a bytes row stored under
/// the key of another chain, which would otherwise set that chain's cutoff
/// or pass its revision filter test.
#[tokio::test]
async fn a_row_stored_under_another_chains_key_is_refused() {
    let stored_chain = content_id(1);
    let own_chain = content_id(2);
    for (family, key, row) in [
        (
            ApiMetadataRowFamily::ContentLayouts,
            layout(&stored_chain, 5, 5, 1).row_key(),
            layout(&own_chain, 5, 5, 1),
        ),
        (
            ApiMetadataRowFamily::ChainBytes,
            bytes_row(&stored_chain, 0..3, 1).row_key(),
            bytes_row(&own_chain, 0..3, 1),
        ),
    ] {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let mut runs = write_runs(
            &store,
            &[stored_chain.clone(), own_chain.clone()],
            vec![vec![layout(&stored_chain, 1, 1, 1)]],
        )
        .await;
        // A compaction reads rows by key and never by filter, so the row's
        // key serves as its filter key.
        let mut builder = loonfs_types::format::segment_blocks::SegmentBlocksBuilder::new(
            std::num::NonZeroUsize::new(4096).expect("block size"),
        );
        builder.push(&key, &key, &row).expect("encode the row");
        let segment = crate::test_support::namespace_store(&store, &namespace_id())
            .write_manifest_segment(family, builder.build().expect("finish the segment"))
            .await
            .expect("write the segment");
        let oldest = runs.last_mut().expect("the layouts run");
        oldest.segments.retain(|segments| segments.family != family);
        oldest.segments.push(MetadataFamilySegments {
            family,
            segments: vec![segment],
        });

        let error = compact(&store, &runs, 0..1)
            .await
            .expect_err("a row of another chain is refused");
        let CoreError::NamespaceCorrupt(message) = &error else {
            panic!("{family:?}: a row of another chain is corruption, got {error:?}");
        };
        assert!(
            message.contains(&own_chain.to_string()) && message.contains(stored_chain.body()),
            "{family:?}: the error must name both chains, got: {message}"
        );
    }
}
