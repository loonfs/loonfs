//! Storage requests for whole-file reads of appended files.

use loonfs::{LoonFs, SharedObjectStore};
use loonfs_objectstore::keys::{content_span, metadata_segment_object_key, wal_prefix};
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{
    ConcurrencyWatchStore, KeyPredicate, MemoryStore, RecordedOperation, RecordingStore,
};
use loonfs_types::format::manifest::MetadataRowFamily;
use loonfs_types::{usize_from_u64, ChecksumAlgorithm};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const PATH: &str = "/sessions/transcript.jsonl";
const LINES: u8 = 12;
const LINE_BYTES: u64 = 256;

/// Checks that a file whose twelve lines were folded one at a time has three
/// extents, and that a warm read of the file sends one GET for the next WAL
/// object and one GET per extent, with every extent GET in flight at once.
#[tokio::test]
async fn warm_read_of_an_appended_file_gets_every_extent_at_once() {
    let memory: SharedObjectStore = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    // A threshold of 0 makes each fold write the file's new bytes to an
    // object, so the file has the object extents that the read fetches.
    let writer = LoonFs::builder_with_store(memory.clone(), loonfs::Context::Service)
        .writer_id(writer_id("append-read"))
        .config(loonfs::RuntimeConfig {
            inline_content: loonfs::InlineContentPolicy {
                inline_content_threshold_bytes: 0,
                ..Default::default()
            },
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = namespace_id("append-read");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let maintenance = writer.clone();
    let mut expected = Vec::new();
    for line_no in 0..LINES {
        let line = vec![b'a' + line_no; usize_from_u64(LINE_BYTES)];
        if line_no == 0 {
            namespace.put_file(PATH, &line).await.expect("put");
        } else {
            namespace.append_file(PATH, &line).await.expect("append");
        }
        expected.extend_from_slice(&line);
        maintenance
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold");
    }

    let watched = Arc::new(ConcurrencyWatchStore::new(
        memory,
        KeyPredicate::content_blob(),
    ));
    let recording = Arc::new(RecordingStore::new(
        Arc::clone(&watched),
        KeyPredicate::any(),
    ));
    // A maximum staleness of 0 confirms the head on every read, so the warm
    // read sends its WAL probe.
    let reader = LoonFs::builder_with_store(recording.clone(), loonfs::Context::Service)
        .read_only()
        .config(loonfs::RuntimeConfig {
            max_staleness_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("reader")
        .namespace(&namespace_id);
    reader.read_file(PATH).await.expect("first read");
    recording.reset();
    let read = reader.read_file(PATH).await.expect("warm read");
    assert_eq!(read.bytes, expected);

    // A fold merges the new tail with the older extents, newest first, while
    // the next extent is at most twice as long as the bytes merged so far.
    // Twelve one-line tails leave extents of 8, 3, and 1 lines.
    let content_id = &read.entry.content_ref().expect("file content").content_id;
    let pool_id = loonfs_core::test_support::load_pool_id(recording.inner(), &namespace_id).await;
    let layout =
        loonfs_core::test_support::content_layout(recording.inner(), &namespace_id, content_id)
            .await
            .expect("the folded layout");
    let expected_keys: Vec<String> = [(0, 8), (8, 11), (11, 12)]
        .into_iter()
        .zip(&layout.extents)
        .map(|((start_line, end_line), extent)| {
            let loonfs_types::ExtentObject::Span { object_id } = &extent.object else {
                panic!("every extent is a span object: {extent:?}");
            };
            assert_eq!(extent.object_bytes, (end_line - start_line) * LINE_BYTES);
            content_span(&pool_id, content_id, object_id)
        })
        .collect();
    assert_eq!(layout.extents.len(), 3, "{layout:?}");
    assert_eq!(expected_keys.len(), 3);
    // The extent GETs run concurrently, so the order of the GETs in the log
    // varies from run to run.
    let operations = recording.take();
    let (wal_requests, extent_requests): (Vec<_>, Vec<_>) = operations
        .iter()
        .partition(|operation| operation.key().starts_with(&wal_prefix(&namespace_id)));
    assert_eq!(wal_requests.len(), 1, "{operations:?}");
    assert_eq!(extent_requests.len(), expected_keys.len(), "{operations:?}");
    assert!(
        operations
            .iter()
            .all(|operation| matches!(operation, RecordedOperation::Get { .. })),
        "{operations:?}"
    );
    let extent_keys: BTreeSet<&str> = extent_requests
        .iter()
        .map(|operation| operation.key())
        .collect();
    assert_eq!(
        extent_keys,
        expected_keys.iter().map(String::as_str).collect(),
        "{operations:?}"
    );
    assert_eq!(watched.reads().peak_in_flight, expected_keys.len());
}

/// The layout runs of `namespace_id` in its current manifest, and the family
/// of each metadata segment that the manifest lists, by object key.
async fn layout_runs_and_families(
    store: &SharedObjectStore,
    namespace_id: &loonfs::NamespaceId,
) -> (usize, BTreeMap<String, MetadataRowFamily>) {
    let manifest = loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("the current manifest");
    let runs = &manifest.payload().runs;
    let layout_runs = runs
        .iter()
        .filter(|run| {
            run.segments
                .iter()
                .any(|segment| segment.family == MetadataRowFamily::ContentLayouts)
        })
        .count();
    let families = runs
        .iter()
        .flat_map(|run| &run.segments)
        .map(|segment| (metadata_segment_object_key(segment), segment.family))
        .collect();
    (layout_runs, families)
}

/// Reads `path` of `namespace_id` with a new reader over `store`, checks
/// its bytes, and returns how many segments of the layouts family the read
/// fetched and their bytes. Checks that every other segment it fetches
/// resolves the path, and that it sends no content request.
async fn cold_read_layout_fetches(
    store: &SharedObjectStore,
    namespace_id: &loonfs::NamespaceId,
    expected: &[u8],
) -> (usize, u64) {
    let (_, families) = layout_runs_and_families(store, namespace_id).await;
    let recording = Arc::new(RecordingStore::new(store.clone(), KeyPredicate::any()));
    let reader = LoonFs::builder_with_store(recording.clone(), loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("reader")
        .namespace(namespace_id);
    recording.reset();
    let read = reader.read_file(PATH).await.expect("cold read");
    assert_eq!(read.bytes, expected);
    let operations = recording.take();
    let mut layout_fetches = (0, 0);
    for operation in &operations {
        let Some(family) = families.get(operation.key()) else {
            continue;
        };
        let RecordedOperation::Get { result_bytes, .. } = operation else {
            panic!("a segment read is a GET: {operation:?}");
        };
        match family {
            MetadataRowFamily::ContentLayouts => {
                layout_fetches.0 += 1;
                layout_fetches.1 += *result_bytes as u64;
            }
            MetadataRowFamily::DirentryBindings | MetadataRowFamily::FileRevisions => {}
            other => panic!("the read fetches a segment of {other:?}: {operations:?}"),
        }
    }
    assert!(
        !operations
            .iter()
            .any(|operation| loonfs_objectstore::layout::content_id_of(operation.key()).is_some()),
        "{operations:?}"
    );
    layout_fetches
}

/// Checks that a cold read of a file appended to across many folds fetches
/// fewer layout segments, and fewer bytes, once metadata maintenance has
/// compacted the layout runs. Each fold writes the chain's next layout row
/// with an inline extent of all the file's bytes, so each uncompacted layout
/// run stores a copy of the file's bytes up to that fold. Twenty lines of
/// 100 bytes that don't compress are folded one at a time. Before the
/// compaction the read fetches the layout segments of more than one of those
/// runs, with at most two GETs for each run (the segment's index, then the
/// data block with the file's row). The read sends no content request and
/// fetches no segment of another family than the layouts family and the two
/// that resolve the path.
#[tokio::test]
async fn a_cold_read_of_a_file_folded_many_times_fetches_fewer_layout_segments_after_compaction() {
    const FOLDS: u64 = 20;
    let memory: SharedObjectStore = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    let writer = LoonFs::builder_with_store(memory.clone(), loonfs::Context::Service)
        .writer_id(writer_id("tail-read"))
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = namespace_id("tail-read");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let mut expected = Vec::new();
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    for line_no in 0..FOLDS {
        let line: Vec<u8> = (0..100)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect();
        if line_no == 0 {
            namespace.put_file(PATH, &line).await.expect("put");
        } else {
            namespace.append_file(PATH, &line).await.expect("append");
        }
        expected.extend_from_slice(&line);
        writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold");
    }

    let (layout_runs, _) = layout_runs_and_families(&memory, &namespace_id).await;
    let (fetches, fetched_bytes) =
        cold_read_layout_fetches(&memory, &namespace_id, &expected).await;
    assert!(
        fetches > 2 && fetches <= 2 * layout_runs,
        "{fetches} of {layout_runs}"
    );

    let cancellation = loonfs::MaintenanceCancellation::new();
    loop {
        let report = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .maintain_metadata(&cancellation)
            .await
            .expect("maintain the metadata");
        if report.compaction_units == 0 {
            break;
        }
    }
    let (compacted_runs, _) = layout_runs_and_families(&memory, &namespace_id).await;
    let (compacted_fetches, compacted_bytes) =
        cold_read_layout_fetches(&memory, &namespace_id, &expected).await;
    assert!(compacted_fetches <= 2 * compacted_runs);
    assert!(
        compacted_fetches < fetches,
        "{compacted_fetches} < {fetches}"
    );
    assert!(compacted_bytes < fetched_bytes);
}
