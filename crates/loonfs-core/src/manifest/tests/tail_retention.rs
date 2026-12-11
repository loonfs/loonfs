//! Retention of layout rows whose inline extents store a chain's bytes, in a
//! real compaction of the layouts group, over runs that the tests write by
//! hand so that each window is exact.

use super::*;
use crate::compaction::plan::group_run_descriptors;
use crate::metadata::RevisionRecord;
use crate::segment::build::{MetadataSegmentPuts, MetadataSegmentWriter, SegmentRowWrite};
use crate::segment::index_block_load::SegmentWriter;
use crate::segment::runs::MetadataFamilySegments;
use bytes::Bytes;
use loonfs_objectstore::keys::metadata_segment_object_key;
use loonfs_test_support::stores::{KeyPredicate, RecordedOperation, RecordingStore};
use loonfs_types::format::manifest::{ContentLayoutRecord, InlineExtentBlock};
use loonfs_types::format::segment_blocks::{SegmentBlocksBuilder, StoredInlineExtentBlock};
use loonfs_types::{
    ContentExtent, ContentId, ContentLayout, ContentRef, ExtentObject, SpanObjectId,
};
use std::collections::BTreeMap;
use std::ops::Range;

const GROUP: MetadataFamilyGroup = MetadataFamilyGroup::ContentLayouts;

fn namespace_id() -> NamespaceId {
    NamespaceId::parse("tail-retention").expect("namespace")
}

/// A content ID that sorts in the order of `number`, so the tests don't
/// depend on whether the revision filter matches a generated ID.
fn content_id(number: u32) -> ContentId {
    ContentId::parse(format!("con_{number:026}")).expect("content id")
}

/// A layout row of `size_bytes` whose one span extent stores the first
/// `extents_bytes` bytes, and whose inline extent stores the rest, where the
/// chain's byte at offset `i` is [`chain_byte`] of `i`.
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
    let row = MetadataRow::ContentLayout(ContentLayoutRecord {
        content_id: content_id.clone(),
        committed_seq: CommitSeq(seq),
        size_bytes,
        layout: ContentLayout {
            creator_namespace_id: namespace_id(),
            extents,
            inline_extent_bytes: size_bytes - extents_bytes,
        },
        inline_extent_block: None,
    });
    write_of(&row).row().clone()
}

/// Returns the write of `row`, whose inline extent's byte at chain offset
/// `i` is [`chain_byte`] of `i`, as [`layout`] builds it.
fn write_of(row: &MetadataRow) -> SegmentRowWrite {
    match row {
        MetadataRow::ContentLayout(record) => {
            let extents_bytes = record.layout.extents_bytes();
            let inline_extent: Vec<u8> =
                (extents_bytes..record.size_bytes).map(chain_byte).collect();
            SegmentRowWrite::layout(record.clone(), &inline_extent)
        }
        _ => SegmentRowWrite::new(row.clone()),
    }
}

/// The byte at `offset` of every chain of these tests, which looks random
/// so that an inline extent block doesn't compress.
fn chain_byte(offset: u64) -> u8 {
    let mut mixed = offset.wrapping_add(0x9e37_79b9_7f4a_7c15);
    mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    (mixed ^ (mixed >> 31)).to_le_bytes()[0]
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
async fn write_runs<S: ObjectStore + ?Sized>(
    store: &S,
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
                writer.push(write_of(row), &mut |_| {});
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
async fn compact<S: ObjectStore + ?Sized>(
    store: &S,
    runs: &[MetadataRunManifest],
    window: Range<u64>,
) -> crate::error::Result<Vec<MetadataRow>> {
    Ok(compact_to_segments(store, runs, window).await?.0)
}

/// [`compact`], which also returns the output run's segments.
async fn compact_to_segments<S: ObjectStore + ?Sized>(
    store: &S,
    runs: &[MetadataRunManifest],
    window: Range<u64>,
) -> crate::error::Result<(Vec<MetadataRow>, Vec<MetadataSegmentRef>)> {
    compact_with(
        store,
        runs,
        window,
        MetadataRunPolicy::default(),
        &MetadataSegmentCache::unshared(0),
    )
    .await
}

/// [`compact_to_segments`] under `policy`, which inserts the output
/// segments' blocks into `cache` as a compaction does.
async fn compact_with<S: ObjectStore + ?Sized>(
    store: &S,
    runs: &[MetadataRunManifest],
    window: Range<u64>,
    policy: MetadataRunPolicy,
    cache: &MetadataSegmentCache,
) -> crate::error::Result<(Vec<MetadataRow>, Vec<MetadataSegmentRef>)> {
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
    let basis = scan::VerifiedMetadataSegments::from_runs(store, cache, runs.to_vec());
    let report = run_metadata_compaction(
        &basis,
        cache,
        &namespace_id(),
        &spec,
        policy,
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
    Ok((in_key_order(rows), report.output_segments))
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

/// Returns the stored bytes of each layout row's inline extent block in the
/// segments of `segments`, by the row's key.
async fn stored_inline_extent_blocks<S: ObjectStore + ?Sized>(
    store: &S,
    segments: &[MetadataSegmentRef],
) -> BTreeMap<String, Bytes> {
    let mut blocks = BTreeMap::new();
    for descriptor in segments {
        let object = store
            .get(&metadata_segment_object_key(descriptor), None)
            .await
            .expect("get the segment")
            .expect("a segment object");
        for read in crate::test_support::segment_rows_with_inline_extents(store, descriptor).await {
            if let Some(handle) = read.handle {
                let start = loonfs_types::usize_from_u64(handle.offset);
                blocks.insert(
                    read.row.row_key(),
                    object.slice(start..start + handle.stored_bytes as usize),
                );
            }
        }
    }
    blocks
}

/// Returns the layout segments of the run of `runs` at position `position`
/// in compaction order, oldest first.
fn layout_segments_of(runs: &[MetadataRunManifest], position: usize) -> Vec<MetadataSegmentRef> {
    let mut oldest_first: Vec<_> = runs
        .iter()
        .filter(|run| group_run_descriptors(run, GROUP).next().is_some())
        .collect();
    oldest_first.reverse();
    group_run_descriptors(oldest_first[position], GROUP)
        .cloned()
        .collect()
}

/// Returns the ranges of the GETs that `store` recorded of `segments`'
/// objects in the parts of the objects that their inline extent blocks take.
async fn inline_extent_block_gets(
    store: &RecordingStore<LocalFsStore>,
    segments: &[MetadataSegmentRef],
) -> Vec<loonfs_objectstore::ByteRange> {
    let mut regions = BTreeMap::new();
    for descriptor in segments {
        let (index, _) =
            index_block_load::load_segment_index_for_compaction(store.inner(), descriptor)
                .await
                .expect("index");
        let start = index[0]
            .inline_extents_offset
            .expect("an inline extents offset");
        let end = descriptor
            .extent_filter_block
            .expect("an extent filter")
            .offset;
        regions.insert(metadata_segment_object_key(descriptor), start..end);
    }
    store
        .snapshot()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::Get {
                key,
                range: Some(range),
                ..
            } => regions
                .get(&key)
                .filter(|region| {
                    region.start <= range.start_inclusive && range.end_exclusive <= region.end
                })
                .map(|_| range),
            _ => None,
        })
        .collect()
}

/// Checks that a compaction copies the stored bytes of each kept row's
/// inline extent block unchanged, and starts no fetch for a row that it
/// drops. The chains' inline extents are 60 KiB of bytes that don't
/// compress, so each input segment is larger than a segment that LoonFS
/// fetches whole. A base compaction of the oldest run drops five
/// unreferenced chains, whose keys sort before the referenced chain's, and
/// fetches the referenced chain's block alone. A delta compaction of the
/// newest run keeps every row and fetches its six blocks with one GET.
#[tokio::test]
async fn a_compaction_copies_the_blocks_of_the_rows_it_keeps_and_fetches_none_for_the_rows_it_drops(
) {
    const INLINE: u64 = 60 * 1024;
    let directory = tempdir().expect("directory");
    let store = RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
    );
    let referenced = content_id(9);
    let big_rows = |chains: &[ContentId], seq: u64| -> Vec<MetadataRow> {
        chains
            .iter()
            .map(|chain| layout(chain, INLINE, 0, seq))
            .collect()
    };
    let oldest = big_rows(&[1, 2, 3, 4, 5, 9].map(content_id), 1);
    let newest = big_rows(&[11, 12, 13, 14, 15, 16].map(content_id), 2);
    let runs = write_runs(
        &store,
        std::slice::from_ref(&referenced),
        vec![oldest.clone(), newest.clone()],
    )
    .await;

    for (window, position, kept) in [(0..1, 0, vec![oldest[5].clone()]), (1..2, 1, newest)] {
        let input = layout_segments_of(&runs, position);
        assert!(input
            .iter()
            .all(|segment| index_block_load::segment_object_bytes(segment) > 256 * 1024));
        let input_blocks = stored_inline_extent_blocks(store.inner(), &input).await;
        store.reset();
        let (rows, output) = compact_to_segments(&store, &runs, window.clone())
            .await
            .expect("compact");
        assert_eq!(rows, kept, "{window:?}");
        let fetched = inline_extent_block_gets(&store, &input).await;
        let output_blocks = stored_inline_extent_blocks(store.inner(), &output).await;
        assert_eq!(output_blocks.len(), kept.len(), "{window:?}");
        for (key, stored) in &output_blocks {
            assert_eq!(Some(stored), input_blocks.get(key), "{window:?}: {key}");
        }
        assert_eq!(fetched.len(), 1, "{window:?}: {fetched:?}");
        let fetched_bytes = fetched[0].end_exclusive - fetched[0].start_inclusive;
        let kept_bytes: u64 = output_blocks
            .values()
            .map(|stored| stored.len() as u64)
            .sum();
        assert_eq!(
            fetched_bytes, kept_bytes,
            "{window:?}: the dropped rows start no fetch"
        );
    }
}

/// Checks that a compaction refuses an input layout row whose inline extent
/// block fails its checksum or its decoded length, or whose stored length
/// doesn't fill its data block's interval.
#[tokio::test]
async fn a_compaction_refuses_an_inline_extent_block_that_fails_its_checks() {
    let inline_extent: Vec<u8> = (0..300).map(chain_byte).collect();
    type Damage = fn(&mut InlineExtentBlock);
    let damages: [(&str, &[u8], Damage, &str); 3] = [
        (
            "checksum",
            &inline_extent,
            |block| block.crc32c ^= 1,
            "checksum mismatch",
        ),
        (
            "stored length",
            &inline_extent,
            |block| block.stored_bytes -= 1,
            "index assigns",
        ),
        (
            "decoded length",
            &inline_extent[1..],
            |_| {},
            "decoded length",
        ),
    ];
    for (case, stored, damage, expected) in damages {
        let directory = tempdir().expect("directory");
        let store = LocalFsStore::new(directory.path()).expect("store");
        let chain = content_id(1);
        let MetadataRow::ContentLayout(record) = layout(&chain, 300, 0, 1) else {
            panic!("a layout row");
        };
        let block = StoredInlineExtentBlock::compress(stored).expect("compress");
        let mut recorded = block.block();
        damage(&mut recorded);
        let row = MetadataRow::ContentLayout(ContentLayoutRecord {
            inline_extent_block: Some(recorded),
            ..record
        });
        let family = ApiMetadataRowFamily::ContentLayouts;
        let mut builder = SegmentBlocksBuilder::default()
            .with_inline_extent_blocks()
            .with_extent_filter();
        let key = row.row_key_for_family(family);
        builder
            .push_with_inline_extent_block(&key, &row.filter_key_for_family(family), &row, &block)
            .expect("push the row");
        let segment = crate::test_support::namespace_store(&store, &namespace_id())
            .write_manifest_segment(family, builder.build().expect("build the segment"))
            .await
            .expect("write the segment");
        let mut runs = write_runs(&store, std::slice::from_ref(&chain), vec![vec![]]).await;
        let oldest = runs.last_mut().expect("the revisions run");
        oldest.segments.push(MetadataFamilySegments {
            family,
            segments: vec![segment],
        });
        let compacted = compact(&store, &runs, 0..1).await;
        let Err(error) = compacted else {
            panic!("{case}: the compaction should fail, got {compacted:?}");
        };
        assert_eq!(
            error.code(),
            crate::error::ErrorCode::NamespaceCorrupt,
            "{case}"
        );
        assert!(error.to_string().contains(expected), "{case}: {error}");
    }
}

mod blocks;
