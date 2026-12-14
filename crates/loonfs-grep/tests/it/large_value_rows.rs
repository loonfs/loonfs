//! A content value whose `content_revisions` rows span more data blocks than
//! the first read of a value's rows covers.
//!
//! A page reads the first rows of the values ahead of the one it examines,
//! and the rest of a value's rows while it examines the value. A value's rows
//! end in the data block where the next value's rows start, so the next
//! value's first read and the rest of the first value's rows need the same
//! block. The test holds the store's reads so that the next value's read
//! asks for that block before the first value's rows are read past their
//! first read, and checks that the page finishes and returns the same page
//! as when nothing is held. A walk that kept the next value's read without
//! polling it while it read the first value's later rows would wait for that
//! block for ever.

use crate::common::{
    default_block_cache, drive_worker_to_current, grep_with, page_request, publish_prepared_files,
    request, writable_namespace, GrepHost,
};
use loonfs::publish::{CommitIntent, FilesystemOperation, PreparedContent};
use loonfs::{Namespace, NamespaceId, SharedObjectStore, Writable};
use loonfs_grep::{GramIndexBuildPolicy, GrepService};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{BlockingStore, OperationKind};
use loonfs_types::{AbsolutePath, CommitId, DestinationBehavior, DestinationPrecondition};
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tempfile::tempdir;

/// Files of the value that the page rejects, in two runs of the test. A data
/// block stores a few hundred rows, so its rows span about 8 blocks: more
/// than the 4 blocks of the first read of a value's rows. A block holds more
/// than 100 rows, so in at least one of the two runs the rejected value's
/// rows end partway through a block, which the matching value's rows start
/// in.
const REJECTED_FILES: [usize; 2] = [2950, 3050];
/// Files of the matching value.
const MATCHING_FILES: usize = 20;
/// Bytes of words after each value's first line.
const WORDS_BYTES: usize = 96 * 1024;
/// Data blocks of the first read of a value's rows.
const FIRST_READ_BLOCKS: usize = 4;
/// Files that one page examines at most.
const EXAMINED_PER_PAGE: usize = 4096;

/// Returns `lines` followed by [`WORDS_BYTES`] of words of letters other than
/// `n`, which contain most three-letter grams of those letters and neither
/// pattern.
fn content(lines: &[u8], seed: u64) -> Vec<u8> {
    let mut state = seed;
    let mut bytes = lines.to_vec();
    while bytes.len() < lines.len() + WORDS_BYTES {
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

/// Two prepared values in content order.
struct TwoValues {
    /// The value whose content ID sorts first, which the pattern rejects.
    rejected: PreparedContent,
    /// The other value, the only one that contains the pattern.
    matching: PreparedContent,
    /// A pattern that admits both values and that only the matching value
    /// contains.
    pattern: &'static str,
}

/// Prepares two values, so a page over them rejects the first in content
/// order and then matches the second, whose rows start in the first value's
/// last block.
///
/// Each value has a line that the other lacks, and the grams of that line,
/// so the pattern of either line admits both values. Both values are larger
/// than the inline limit, so a prepared value's content ID is the one the
/// index keys its rows by.
async fn two_values(namespace: &Namespace<Writable>) -> TwoValues {
    let one = namespace
        .prepare_content(&content(b"needleone\nneedletw\ntwo\n", 1))
        .await
        .expect("prepare the first value");
    let two = namespace
        .prepare_content(&content(b"needletwo\nneedleon\none\n", 2))
        .await
        .expect("prepare the second value");
    if one.content_ref().content_id < two.content_ref().content_id {
        TwoValues {
            rejected: one,
            matching: two,
            pattern: "needletwo",
        }
    } else {
        TwoValues {
            rejected: two,
            matching: one,
            pattern: "needleone",
        }
    }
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
/// The test infers the blocks from the reads. The filter block and the index
/// block end the segment object, and the page reads them together in one
/// read that ends at the object's end; every other read is one data block.
/// The two values' `content_revisions` rows are the segment's only rows of
/// that family, whose keys sort before every other family's, so the rejected
/// value's blocks are the run of adjacent reads from the object's first
/// byte. The matching value's rows start in the rejected value's last block,
/// unless the rejected value's rows fill that block exactly, in which case
/// no block is shared and that run can't tell the walks apart; the other
/// size in [`REJECTED_FILES`] then shares one.
fn held_reads(ranges: &ReadRanges) -> Held {
    let (key, reads) = ranges
        .iter()
        .max_by_key(|(_, reads)| reads.len())
        .expect("the page reads a segment");
    let object_end = *reads.values().max().expect("a read");
    let blocks: Vec<(u64, u64)> = reads
        .iter()
        .filter(|(_, end)| **end != object_end)
        .map(|(start, end)| (*start, *end))
        .collect();
    assert_eq!(
        blocks.first().map(|block| block.0),
        Some(0),
        "the page reads the segment's first block: {blocks:?}"
    );
    let run = blocks
        .windows(2)
        .take_while(|pair| pair[0].1 == pair[1].0)
        .count()
        + 1;
    assert!(
        run > FIRST_READ_BLOCKS,
        "the rows span more blocks than the first read: {blocks:?}"
    );
    Held {
        key: key.clone(),
        first: blocks[0].0,
        later: blocks[FIRST_READ_BLOCKS].0,
        end: blocks[run - 1].1,
    }
}

#[tokio::test]
async fn a_page_reads_a_value_whose_rows_span_more_blocks_than_its_first_read() {
    for rejected_files in REJECTED_FILES {
        page_with_held_reads(rejected_files).await;
    }
}

/// Runs the page over a rejected value of `rejected_files` files and a
/// matching value, once with nothing held and once with the reads held.
async fn page_with_held_reads(rejected_files: usize) {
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
    // The words of both values give the segment enough gram rows to be
    // larger than the 128 KiB that a reader fetches whole, so the page reads
    // each data block on its own.
    let TwoValues {
        rejected,
        matching,
        pattern,
    } = two_values(&namespace).await;
    publish_prepared_files(&namespace, "rejected", rejected_files, rejected).await;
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
    let needle = request(pattern);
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
    // first read waits, the matching value's first read asks for the block
    // that its rows start in. Once the store releases the first read, the
    // page waits for the held later blocks, and then has to finish.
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

/// A page examines at most 4,096 files, and one file more tells it that
/// candidates remain. A rejected value of exactly that many files, and one
/// of one file more, each followed by a matching value, take two pages: the
/// first ends with a cursor at the budget, and the second returns every
/// matching file once.
#[tokio::test]
async fn a_value_at_the_examined_budget_and_one_file_past_it_takes_two_pages() {
    for rejected_files in [EXAMINED_PER_PAGE, EXAMINED_PER_PAGE + 1] {
        let directory = tempdir().expect("directory");
        let store: SharedObjectStore =
            Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let namespace_id = NamespaceId::parse("budget-values").expect("namespace id");
        let (_writer, namespace) = writable_namespace(&store, &namespace_id).await;
        let TwoValues {
            rejected,
            matching,
            pattern,
        } = two_values(&namespace).await;
        // A commit has at most 4,096 operations, so the file past them is a
        // copy, which refers to the same value.
        publish_prepared_files(&namespace, "rejected", EXAMINED_PER_PAGE, rejected).await;
        for index in EXAMINED_PER_PAGE..rejected_files {
            namespace
                .commit(CommitIntent {
                    commit_id: CommitId::generate(),
                    actor_id: loonfs_test_support::test_actor(),
                    subject: None,
                    message: None,
                    operations: vec![FilesystemOperation::CopyPath {
                        source_path: AbsolutePath::parse("/rejected-0000.txt").expect("path"),
                        destination_path: AbsolutePath::parse(format!("/rejected-{index:04}.txt"))
                            .expect("path"),
                        precondition: DestinationPrecondition {
                            behavior: DestinationBehavior::NoReplace,
                            expected_inode_id: None,
                            expected_revision_no: None,
                        },
                    }],
                    preconditions: Vec::new(),
                })
                .await
                .expect("copy a rejected file");
        }
        publish_prepared_files(&namespace, "matching", MATCHING_FILES, matching).await;
        let host = GrepHost::new(&store).await;
        host.enable_of(&namespace_id).await.expect("enable grep");
        let policy = GramIndexBuildPolicy {
            max_files_per_step: NonZeroUsize::new(1000).expect("files per step"),
            min_reorganize_runs: NonZeroUsize::new(2).expect("runs"),
            ..GramIndexBuildPolicy::default()
        };
        drive_worker_to_current(&host, &namespace_id, policy).await;

        let needle = request(pattern);
        let service = GrepService::new(default_block_cache());
        let mut pages = Vec::new();
        let mut cursor = None;
        loop {
            let page = bounded(
                Duration::from_secs(20),
                grep_with(
                    &service,
                    &host.reader,
                    &store,
                    &namespace_id,
                    &needle,
                    page_request(cursor.take(), 1000),
                ),
            )
            .await
            .expect("the page finishes")
            .expect("grep page");
            cursor.clone_from(&page.next_cursor);
            pages.push(page);
            if cursor.is_none() {
                break;
            }
        }
        assert_eq!(
            pages.len(),
            2,
            "{rejected_files} rejected files take two pages"
        );
        assert!(
            pages[0].matches.is_empty(),
            "the first page examines only rejected files"
        );
        let paths: Vec<String> = pages
            .iter()
            .flat_map(|page| page.matches.iter())
            .map(|found| found.path.as_str().to_owned())
            .collect();
        let unique: BTreeSet<String> = paths.iter().cloned().collect();
        assert_eq!(unique.len(), paths.len(), "the pages return each file once");
        let matching_paths: BTreeSet<String> = (0..MATCHING_FILES)
            .map(|index| format!("/matching-{index:04}.txt"))
            .collect();
        assert_eq!(
            unique, matching_paths,
            "the pages return every matching file"
        );
    }
}
