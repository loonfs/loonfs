//! Retention of bytes rows in a real compaction of the layouts group, over
//! runs that the tests write by hand, because no commit writes a bytes row.

use super::*;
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
/// 2, and on. The oldest run also stores one revision of each of `revised`,
/// which the revision filter of a base compaction reads. Returns the runs
/// newest first, which is the order a compaction's basis lists them in.
async fn write_runs(
    store: &LocalFsStore,
    revised: &[ContentId],
    runs: Vec<Vec<MetadataRow>>,
) -> Vec<MetadataRunManifest> {
    let namespace_id = namespace_id();
    let cache = MetadataSegmentCache::unshared(0);
    let mut puts = MetadataSegmentPuts::new(store, &cache, SegmentWriter::Compaction);
    let mut written = Vec::new();
    for (position, mut rows) in runs.into_iter().enumerate() {
        let run_no = u64::try_from(position).expect("a few runs");
        if run_no == 0 {
            rows.extend(revised.iter().zip(2..).map(|(content_id, inode)| {
                MetadataRow::FileRevision(RevisionRecord {
                    inode_id: InodeId(inode),
                    revision_no: RevisionNo(1),
                    committed_seq: CommitSeq(1),
                    commit_id: CommitId::parse("first").expect("commit"),
                    committed_at_ms: 0,
                    committed_by: loonfs_types::ActorId::loonfs(),
                    delta_index: 0,
                    content_ref: ContentRef::blob_v1(
                        content_id.clone(),
                        b"bytes",
                        loonfs_types::ChecksumAlgorithm::Crc64nvme,
                    ),
                })
            }));
        }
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
    let head_seq = CommitSeq(u64::try_from(runs.len()).expect("a few runs"));
    let placement = if window.start == 0 {
        plan::CompactionPlacement::Base {
            output_seq: head_seq,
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
/// crosses that point. Also checks that the compaction drops the layout rows
/// and bytes rows of a chain that no revision refers to.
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
