//! Store requests and row preservation during grep reorganization.

use crate::common::GrepHost;
use bytes::Bytes;
use loonfs::SharedObjectStore;
use loonfs_grep::codec::{ContentValue, Gram, IndexRow};
use loonfs_grep::entry::{grep_extension_name, GrepEntry, GrepIndexStatus};
use loonfs_grep::{GramIndexBuildPolicy, GrepReorganizeOutcome};
use loonfs_objectstore::keys::{extension_segment, extension_segment_prefix};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::{ObjectStore, PutMode};
use loonfs_test_support::ids::nonzero_usize;
use loonfs_test_support::stores::{ConcurrencyWatchStore, KeyPredicate, RecordingStore};
use loonfs_types::format::manifest::{ExtensionRunRef, ExtensionSegmentRef};
use loonfs_types::format::segment_blocks::{
    decode_data_block_rows, decode_index_block, index_blocks_for_key_range,
    string_prefix_upper_bound, BuiltSegmentBlocks, SegmentBlocksBuilder,
};
use loonfs_types::{CommitSeq, ContentId, ExtensionSegmentId, NamespaceId, RunNo};
use std::assert_matches;
use std::sync::Arc;
use tempfile::tempdir;

/// Values in the fixture run's value table, which every posting's ordinal
/// falls within.
const FIXTURE_VALUES: u64 = 4096;

/// One run's segment: 2048 grams, each with four batches of 256 ordinals,
/// which a reorganization batches the same way, and the run's value table.
fn many_block_segment() -> (Vec<IndexRow>, BuiltSegmentBlocks) {
    let mut state = 1u64;
    let mut rows = Vec::new();
    let mut builder = SegmentBlocksBuilder::default();
    for gram in 0..2048u32 {
        let mut ordinal = 0;
        let postings = (0..1024)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                ordinal += 1 + (state & 3);
                ordinal - 1
            })
            .collect::<Vec<_>>();
        let bytes = gram.to_be_bytes();
        for batch in postings.chunks(256) {
            rows.push(
                IndexRow::gram(Gram([bytes[1], bytes[2], bytes[3]]), batch)
                    .expect("valid gram row"),
            );
        }
    }
    rows.extend((0..FIXTURE_VALUES).map(|ordinal| {
        IndexRow::value(
            ordinal,
            &ContentValue::new(
                &ContentId::from_be_bytes(u128::from(ordinal + 1).to_be_bytes()),
                ordinal + 1,
            ),
        )
    }));
    for row in &rows {
        builder
            .push(&row.row_key(), &row.filter_key(), row)
            .expect("append row");
    }
    (rows, builder.build().expect("build segment"))
}

#[tokio::test]
async fn reorganization_reads_one_span_per_refill_and_preserves_rows() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("grep-span-refills").expect("namespace id");
    let keys = KeyPredicate::prefix(extension_segment_prefix(
        &namespace_id,
        &grep_extension_name(),
    ));
    let watched = Arc::new(ConcurrencyWatchStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        keys.clone(),
    ));
    let recording = Arc::new(RecordingStore::new(Arc::clone(&watched), keys));
    let store: SharedObjectStore = recording.clone();
    let (expected_rows, built) = many_block_segment();
    let index = decode_index_block(
        &built.bytes[loonfs_types::usize_from_u64(built.index.offset)..],
        &built.index,
    )
    .expect("decode input index");
    assert!(index.len() >= 24, "each refill should cover many blocks");
    assert!((128 * 1024..2 * 1024 * 1024).contains(&built.filter.offset));
    assert!(
        index
            .iter()
            .map(|entry| u64::from(entry.block.decoded_bytes))
            .sum::<u64>()
            < 8 * 1024 * 1024
    );

    // Eight delta runs of one segment each, and a base run of five copies of
    // the segment, which is more than four times the size of a delta run,
    // so the reorganization's window leaves out the base, the largest run,
    // and doesn't prune.
    let mut segments = Vec::new();
    for number in 0..13 {
        let segment_id =
            ExtensionSegmentId::parse(format!("xseg_{number:026}")).expect("segment id");
        store
            .put(
                &extension_segment(&namespace_id, &grep_extension_name(), &segment_id),
                Bytes::from(built.bytes.clone()),
                PutMode::CreateIfAbsent,
            )
            .await
            .expect("write input");
        segments.push(ExtensionSegmentRef {
            owner_namespace_id: namespace_id.clone(),
            segment_id,
            checksum: loonfs_types::Checksum::compute(store.checksum_algorithm(), &built.bytes),
            format_version: loonfs_types::format::manifest::EXTENSION_SEGMENT_FORMAT_VERSION,
            row_count: built.row_count,
            min_row_key: built.min_row_key.clone(),
            max_row_key: built.max_row_key.clone(),
            index_block: built.index,
            filter_block: built.filter,
            filter_inline: built.inline_filter_hex(),
        });
    }
    let host = GrepHost::new(&store).await;
    host.writer
        .create_namespace(&namespace_id)
        .await
        .expect("create the namespace");
    let base = segments.split_off(8);
    let base = ExtensionRunRef {
        run_no: RunNo(8),
        level: 1,
        segments: base,
    };
    let mut runs = segments
        .iter()
        .zip(0..)
        .map(|(segment, run_no)| ExtensionRunRef {
            run_no: RunNo(run_no),
            level: 0,
            segments: vec![segment.clone()],
        })
        .collect::<Vec<_>>();
    runs.push(base.clone());
    // The base is published first, so that the install that adds the delta
    // runs doesn't send more HEADs at once than the reorganization reads.
    for runs in [vec![base.clone()], runs] {
        let entry = GrepEntry::new(
            GrepIndexStatus::Active {
                captured_seq: CommitSeq(0),
                built_through_seq: CommitSeq(0),
                next_event_index: 0,
            },
            None,
            runs,
        )
        .expect("valid entry");
        crate::common::publish_grep_entry(
            &host.maintenance,
            &namespace_id,
            loonfs_grep::entry::GREP_ENTRY_FORMAT_VERSION,
            entry.runs().to_vec(),
            entry.encode_state(),
        )
        .await;
    }
    let cache_before = host.block_cache.stats();
    assert_eq!(cache_before.inserts, 0);
    assert_eq!(cache_before.evictions, 0);
    recording.reset();
    let outcome = host
        .steps_of(&namespace_id, 0)
        .await
        .reorganize_step(GramIndexBuildPolicy {
            max_runs: nonzero_usize(8),
            max_decoded_input_rows_per_step: nonzero_usize(65_536),
            ..Default::default()
        })
        .await
        .expect("reorganize");
    // The combination reads every input row but the value tables, which the
    // step reads whole and replaces with the output's table.
    assert_matches!(
        outcome,
        GrepReorganizeOutcome::UnitWritten {
            combined_rows,
            completed: true,
            ..
        } if combined_rows == (built.row_count - FIXTURE_VALUES) * 8
    );
    assert_eq!(host.block_cache.stats(), cache_before);
    let reads = watched.reads();
    assert!(reads.peak_in_flight <= 8, "{reads:?}");
    let gets = recording.take_gets();
    let table_blocks: Vec<_> = index_blocks_for_key_range(
        &index,
        "value-",
        string_prefix_upper_bound("value-").as_deref(),
    )
    .map(|position| index[position].block)
    .collect();
    assert_eq!(
        gets.len(),
        8 * (2 + table_blocks.len()),
        "each input's index, value table blocks, and data span"
    );
    for segment in segments {
        let key = extension_segment(&namespace_id, &grep_extension_name(), &segment.segment_id);
        let mut ranges: Vec<_> = gets
            .iter()
            .filter(|(object_key, _)| object_key == &key)
            .map(|(_, range)| *range)
            .collect();
        ranges.sort();
        let mut expected = vec![
            Some((0, built.filter.offset)),
            Some((built.index.offset, built.bytes.len() as u64)),
        ];
        expected.extend(
            table_blocks
                .iter()
                .map(|block| Some((block.offset, block.offset + u64::from(block.stored_bytes)))),
        );
        expected.sort();
        assert_eq!(ranges, expected);
    }

    let current = crate::common::control::grep_entry(&store, &namespace_id)
        .await
        .expect("output manifest");
    let mut actual_rows = Vec::new();
    let [kept, output] = current.runs() else {
        panic!("the base and the output run: {:?}", current.runs());
    };
    assert_eq!(kept, &base);
    assert_eq!(output.level, 0);
    for segment in &output.segments {
        let bytes = store
            .get(
                &extension_segment(&namespace_id, &grep_extension_name(), &segment.segment_id),
                None,
            )
            .await
            .expect("read output")
            .expect("output exists");
        let index = decode_index_block(
            &bytes[loonfs_types::usize_from_u64(segment.index_block.offset)..],
            &segment.index_block,
        )
        .expect("decode output index");
        for entry in index {
            let start = loonfs_types::usize_from_u64(entry.block.offset);
            let block = decode_data_block_rows::<IndexRow>(
                &bytes[start..start + entry.block.stored_bytes as usize],
                &entry.block,
            )
            .expect("decode output block");
            actual_rows.extend(block.rows);
        }
    }
    // The first step writes the output's value table in segments of its own,
    // so the rows are in key order once the segments are.
    actual_rows.sort_by_cached_key(IndexRow::row_key);
    assert_eq!(actual_rows, expected_rows);
}
