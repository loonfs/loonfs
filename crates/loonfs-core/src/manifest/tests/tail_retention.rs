//! Retention of layout rows whose inline extents store a chain's bytes, in a
//! real compaction of the layouts group, over runs that the tests write by
//! hand so that each window is exact.

use super::*;
use crate::compaction::plan::group_run_descriptors;
use crate::metadata::RevisionRecord;
use crate::segment::build::{MetadataSegmentPuts, MetadataSegmentWriter};
use crate::segment::index_block_load::SegmentWriter;
use loonfs_types::format::manifest::ContentLayoutRecord;
use loonfs_types::{
    ContentExtent, ContentId, ContentLayout, ContentRef, ExtentObject, SpanObjectId,
};
use std::ops::Range;

const GROUP: MetadataFamilyGroup = MetadataFamilyGroup::ContentLayouts;

fn namespace_id() -> NamespaceId {
    NamespaceId::parse("tail-retention").expect("namespace")
}

/// A content ID that sorts in the order of `number`, so the tests don't
/// depend on whether the revision filter matches a generated ID.
fn content_id(number: u8) -> ContentId {
    ContentId::parse(format!("con_{number:026}")).expect("content id")
}

/// A layout row of `size_bytes` whose one span extent stores the first
/// `extents_bytes` bytes, and whose inline extent stores the rest, where the
/// chain's byte at offset `i` is `i`.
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
            inline_extent_bytes: size_bytes - extents_bytes,
        },
        inline_extent: (extents_bytes..size_bytes)
            .map(|offset| u8::try_from(offset).expect("a short chain"))
            .collect(),
    })
}

fn family_of(row: &MetadataRow) -> ApiMetadataRowFamily {
    match row {
        MetadataRow::ContentLayout(_) => ApiMetadataRowFamily::ContentLayouts,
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
    assert!(window.end <= u64::try_from(layout_runs).expect("a few runs"));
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
    for row in &rows {
        if let MetadataRow::ContentLayout(row) = row {
            row.validate().expect("every kept layout row reads alone");
        }
    }
    Ok(in_key_order(rows))
}

fn in_key_order(mut rows: Vec<MetadataRow>) -> Vec<MetadataRow> {
    rows.sort_by_key(MetadataRow::row_key);
    rows
}

/// Checks the windows of a base compaction of a referenced chain whose
/// tail moved to an object. The chain gets a 3-byte layout of an inline extent alone,
/// then a 5-byte layout of an inline extent alone, then a 5-byte layout of one object,
/// which the fold that moved the inline extent to an object writes, each in
/// its own run. A window that leaves out the newest run keeps the 5-byte
/// layout of an inline extent alone, whole, and drops the 3-byte one with its bytes. A
/// window of every run keeps only the object layout, because it is the
/// newest of the longest. A delta compaction that leaves out the oldest
/// run keeps the first layout row of its window. Every kept row holds its
/// own inline extent.
#[tokio::test]
async fn a_base_compaction_keeps_a_referenced_chains_first_layout_row_with_its_inline_extent() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let chain = content_id(1);
    let inline_layout = layout(&chain, 5, 0, 2);
    let object_layout = layout(&chain, 5, 5, 3);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&chain),
        vec![
            vec![layout(&chain, 3, 0, 1)],
            vec![inline_layout.clone()],
            vec![object_layout.clone()],
        ],
    )
    .await;

    assert_eq!(
        compact(&store, &runs, 0..2).await.expect("compact"),
        vec![inline_layout.clone()],
        "the object layout is outside the window"
    );
    assert_eq!(
        compact(&store, &runs, 0..3).await.expect("compact"),
        vec![object_layout.clone()],
    );
    assert_eq!(
        compact(&store, &runs, 1..3).await.expect("compact"),
        vec![object_layout],
    );
}

/// Checks main's rule for a chain that no revision in the basis refers to:
/// a base compaction drops every layout row of the chain in its window,
/// whatever the window leaves out, and each row's inline extent goes with
/// it. The chain has a 3-byte and a 5-byte layout of an inline extent alone in the two
/// oldest runs, and a restore's 3-byte layout of one object in the newest
/// run, as a commit in the tail could also carry. A window of the two
/// oldest runs drops both layouts of inline extents, so the restore's layout, which
/// stays in its run, becomes the chain's greatest. Nothing reads the
/// dropped bytes, because no revision refers to the chain and a commit's
/// layout never has an inline extent. A delta compaction keeps them.
#[tokio::test]
async fn a_base_compaction_drops_an_unreferenced_chains_layout_rows_and_their_inline_extents() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let unreferenced = content_id(1);
    let referenced = content_id(2);
    let second_layout = layout(&unreferenced, 5, 0, 2);
    let referenced_layout = layout(&referenced, 4, 2, 1);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&referenced),
        vec![
            vec![layout(&unreferenced, 3, 0, 1), referenced_layout.clone()],
            vec![second_layout.clone()],
            vec![layout(&unreferenced, 3, 3, 3)],
        ],
    )
    .await;

    for window in [0..1, 0..2, 0..3] {
        assert_eq!(
            compact(&store, &runs, window.clone())
                .await
                .expect("compact"),
            vec![referenced_layout.clone()],
            "{window:?}"
        );
    }
    assert_eq!(
        compact(&store, &runs, 1..2).await.expect("compact"),
        vec![second_layout],
        "a delta compaction keeps the rows of every chain"
    );
}
