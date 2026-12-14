//! A content value whose `content_revisions` rows span more data blocks than
//! the first read of a value's rows covers.
//!
//! A page reads the rows of the values ahead of the one it examines. A
//! value's rows end in the data block where the next value's rows start, so
//! the next value's read and the rest of the first value's rows need the
//! same block. The test holds the store's reads so that the next value's
//! read asks for that block before the first value's rows are read past
//! their first read, and checks that the page finishes and returns the same
//! page as when nothing is held.

use crate::common::{
    default_block_cache, drive_worker_to_current, grep_with, page_request, publish_prepared_files,
    request, writable_namespace, GrepHost,
};
use loonfs::{NamespaceId, SharedObjectStore};
use loonfs_grep::{GramIndexBuildPolicy, GrepService};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{BlockingStore, OperationKind};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tempfile::tempdir;

/// Files of the value that the page rejects. A data block stores about 300
/// rows, so its rows span about 10 blocks: more than the 4 blocks of the
/// first read of a value's rows.
const REJECTED_FILES: usize = 3000;
/// Files of the matching value.
const MATCHING_FILES: usize = 20;
/// Bytes of words after each value's first line.
const WORDS_BYTES: usize = 96 * 1024;
/// Data blocks of the first read of a value's rows.
const FIRST_READ_BLOCKS: usize = 4;

/// Returns `first_line` followed by [`WORDS_BYTES`] of words of letters other
/// than `n`, which contain most three-letter grams of those letters and never
/// the pattern.
fn content(first_line: &[u8], seed: u64) -> Vec<u8> {
    let mut state = seed;
    let mut bytes = first_line.to_vec();
    while bytes.len() < first_line.len() + WORDS_BYTES {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let letter = u8::try_from((state >> 33) % 26).expect("a letter");
        bytes.push(match letter {
            13 => b' ',
            letter => b'a' + letter,
        });
    }
    bytes
}

/// The byte ranges of the ranged reads of each segment object, as
/// `start -> end`.
type ReadRanges = BTreeMap<String, BTreeMap<u64, u64>>;

/// The rejected value's data blocks in its segment object: the reads whose
/// offsets are in `[first, later)` are its first read, and those in
/// `[later, end)` are the rest, the last of which the matching value's rows
/// start in.
#[derive(Debug)]
struct Held {
    key: String,
    first: u64,
    later: u64,
    end: u64,
}

impl Held {
    fn first_read(&self, key: &str, start: u64) -> bool {
        key == self.key && (self.first..self.later).contains(&start)
    }

    fn later_reads(&self, key: &str, start: u64) -> bool {
        key == self.key && (self.later..self.end).contains(&start)
    }
}

/// Returns the reads to hold from the ranges of a page's reads, in the
/// segment the page reads the most blocks of.
///
/// Past the index and filter blocks' reads, each read reads one data block.
/// The rejected value's data blocks are the longest run of adjacent reads,
/// which the matching value's rows end.
fn held_reads(ranges: &ReadRanges) -> Held {
    let (key, reads) = ranges
        .iter()
        .max_by_key(|(_, reads)| reads.len())
        .expect("the page reads a segment");
    // The filter block's read ends at the object's end, and the index
    // block's read ends where the filter block starts.
    let object_end = *reads.values().max().expect("a read");
    let filter_start = reads
        .iter()
        .find_map(|(start, end)| (*end == object_end).then_some(*start))
        .expect("a filter read");
    let reads: Vec<(u64, u64)> = reads
        .iter()
        .filter(|(_, end)| **end != object_end && **end != filter_start)
        .map(|(start, end)| (*start, *end))
        .collect();
    let mut runs: Vec<&[(u64, u64)]> = reads
        .chunk_by(|first, second| first.1 == second.0)
        .collect();
    runs.sort_by_key(|run| run.len());
    let run = runs.last().expect("a run of reads");
    assert!(
        run.len() > FIRST_READ_BLOCKS,
        "the rows span more blocks than the first read: {reads:?}"
    );
    Held {
        key: key.clone(),
        first: run[0].0,
        later: run[FIRST_READ_BLOCKS].0,
        end: run[run.len() - 1].1,
    }
}

#[tokio::test]
async fn a_page_reads_a_value_whose_rows_span_more_blocks_than_its_first_read() {
    let directory = tempdir().expect("directory");
    // Until `held` is set the outer gate records the range of every ranged
    // read. After, the outer gate holds the rejected value's first read, and
    // the inner gate holds the reads of its later blocks.
    let ranges = Arc::new(Mutex::new(ReadRanges::new()));
    let held = Arc::new(OnceLock::<Held>::new());
    let later = BlockingStore::matching(LocalFsStore::new(directory.path()).expect("store"), {
        let held = Arc::clone(&held);
        move |context| match (held.get(), context.kind()) {
            (Some(held), OperationKind::Get { range: Some(range) }) => {
                held.later_reads(context.key(), range.start_inclusive)
            }
            _ => false,
        }
    });
    let first = Arc::new(BlockingStore::matching(later, {
        let ranges = Arc::clone(&ranges);
        let held = Arc::clone(&held);
        move |context| {
            let OperationKind::Get { range: Some(range) } = context.kind() else {
                return false;
            };
            let start = range.start_inclusive;
            if let Some(held) = held.get() {
                return held.first_read(context.key(), start);
            }
            ranges
                .lock()
                .expect("the ranges lock is not poisoned")
                .entry(context.key().to_owned())
                .or_default()
                .insert(start, range.end_exclusive);
            false
        }
    }));
    let later = first.inner();
    let store: SharedObjectStore = first.clone();
    let namespace_id = NamespaceId::parse("large-values").expect("namespace id");
    let (_writer, namespace) = writable_namespace(&store, &namespace_id).await;
    // The grams of the rejected value's bytes admit the pattern, so the page
    // reads its rows and its bytes and rejects it. Both values are larger
    // than the inline limit, so a prepared value's content ID is the one the
    // index keys its rows by. Content IDs are random, so the matching value
    // is prepared until its ID sorts after the rejected value's: its rows
    // then start in the rejected value's last block. The words of both
    // values give the segment enough gram rows to be larger than the 128 KiB
    // that a reader fetches whole, so the page reads each data block on its
    // own.
    let rejected = namespace
        .prepare_content(&content(b"needl edle\n", 1))
        .await
        .expect("prepare rejected content");
    let rejected_id = rejected.content_ref().content_id.clone();
    let matching = loop {
        let prepared = namespace
            .prepare_content(&content(b"needle\n", 2))
            .await
            .expect("prepare matching content");
        if prepared.content_ref().content_id > rejected_id {
            break prepared;
        }
    };
    publish_prepared_files(&namespace, "rejected", REJECTED_FILES, rejected).await;
    publish_prepared_files(&namespace, "matching", MATCHING_FILES, matching).await;
    let matching_paths: BTreeSet<String> = (0..MATCHING_FILES)
        .map(|index| format!("/matching-{index:04}.txt"))
        .collect();
    let host = GrepHost::new(&store).await;
    host.enable_of(&namespace_id).await.expect("enable grep");
    // Steps of 1,000 files, reorganized into one run, so every value's rows
    // are in one segment.
    let policy = GramIndexBuildPolicy {
        max_files_per_step: NonZeroUsize::new(1000).expect("files per step"),
        min_reorganize_runs: NonZeroUsize::new(2).expect("runs"),
        max_runs: NonZeroUsize::new(1).expect("runs"),
        ..GramIndexBuildPolicy::default()
    };
    drive_worker_to_current(&host, &namespace_id, policy).await;
    let needle = request("needle");
    let page = || page_request(None, 1000);

    // A page with a cold block cache and nothing held, which records the
    // ranges of the segment reads.
    ranges
        .lock()
        .expect("the ranges lock is not poisoned")
        .clear();
    let unheld = bounded(
        Duration::from_secs(20),
        grep_with(
            &GrepService::new(default_block_cache()),
            &host.reader,
            &store,
            &namespace_id,
            &needle,
            page(),
        ),
    )
    .await
    .expect("the page finishes while nothing is held")
    .expect("unheld page");
    let returned: BTreeSet<String> = unheld
        .matches
        .iter()
        .map(|found| found.path.as_str().to_owned())
        .collect();
    assert_eq!(
        returned, matching_paths,
        "the page returns every matching file"
    );
    assert!(unheld.next_cursor.is_none(), "one page holds every match");
    let to_hold = held_reads(&ranges.lock().expect("the ranges lock is not poisoned"));
    held.set(to_hold).expect("the held reads are set once");

    // The same page with a cold block cache. While the rejected value's
    // first read waits, the matching value's read asks for the block that
    // its rows start in. Once the first read is released, the rejected
    // value's load reads its later blocks, which wait until the test
    // releases them.
    let service = GrepService::new(default_block_cache());
    first.arm();
    later.arm();
    let mut query = Box::pin(grep_with(
        &service,
        &host.reader,
        &store,
        &namespace_id,
        &needle,
        page(),
    ));
    bounded(Duration::from_secs(20), async {
        tokio::select! {
            response = &mut query => panic!("the page finished while its reads were held: {response:?}"),
            () = later.wait_until_blocked() => {}
        }
    })
    .await
    .expect("the matching value's read asks for its first block");
    first.release();
    bounded(Duration::from_secs(1), &mut query)
        .await
        .expect_err("the page waits while the later blocks are held");
    later.release();
    let held_page = bounded(Duration::from_secs(20), &mut query)
        .await
        .expect("the page finishes once the store releases its reads")
        .expect("held page");
    assert_eq!(held_page, unheld, "holding reads leaves the page unchanged");
}
