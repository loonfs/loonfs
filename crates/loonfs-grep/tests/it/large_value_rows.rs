//! A content value whose `content_revisions` rows span more data blocks than
//! the first read of a value's rows covers.
//!
//! A page reads the first rows of the values ahead of the one it examines,
//! and the rest of a value's rows while it examines the value. The last read
//! of a value's rows ends with the data block where the next value's rows
//! start, so the next value's first read and the rest of the first value's
//! rows need the same block. The test parks the store's reads so that the
//! next value's read asks for that block before the first value's rows are
//! read past their first read, and checks that the page finishes and
//! returns the same page as when nothing is parked. A walk that kept the
//! next value's read without polling it while it read the first value's
//! later rows would never get that block.

use crate::common::{
    default_block_cache, drive_worker_to_current, grep_with, page_request, publish_prepared_files,
    request, writable_namespace, CountFinished, GrepHost,
};
use loonfs::publish::{CommitIntent, FilesystemOperation, PreparedContent};
use loonfs::{Namespace, NamespaceId, SharedObjectStore, Writable};
use loonfs_grep::codec::IndexRow;
use loonfs_grep::entry::grep_extension_name;
use loonfs_grep::{GramIndexBuildPolicy, GrepService};
use loonfs_objectstore::keys::extension_segment_object_key;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::ObjectStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{BlockingStore, InterceptStore, OperationContext, OperationKind};
use loonfs_types::format::segment_blocks::{
    decode_data_block_rows, decode_index_block, index_blocks_for_key_range,
    string_prefix_upper_bound,
};
use loonfs_types::{
    decode_cursor, AbsolutePath, CommitId, ContentId, DestinationBehavior, DestinationPrecondition,
    GrepCursorPosition, GrepPageCursor,
};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tempfile::tempdir;

/// Files of the value that the page rejects. A data block stores a few
/// hundred rows, so the value's rows span about 8 blocks, which is more than
/// the 4 blocks of the first read of a value's rows.
const REJECTED_FILES: usize = 3000;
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
/// order and then matches the second.
///
/// Each value has a line that the other value lacks, and it also contains
/// every gram of the other value's line, so the pattern of either line
/// admits both values. Both values are larger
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

/// The rejected value's data blocks in its segment object: the reads whose
/// offsets are in `[first, later)` are its first read, and those in
/// `[later, end)` are the rest, the last of which is the block that the
/// matching value's rows start in.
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

/// Returns the reads to park, from the blocks of the segment that stores the
/// rejected value's `content_revisions` rows.
///
/// A read of the rejected value's rows reads the blocks that
/// `index_blocks_for_key_range` returns for its prefix, which end with the
/// first block whose last key is at or past the prefix's upper bound. The
/// matching value's rows start in that block, whether or not the rejected
/// value's rows end in it, so the rest of the rejected value's rows and the
/// matching value's first read need the same block.
async fn held_blocks(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
    rejected: &ContentId,
    matching: &ContentId,
) -> Held {
    let entry = crate::common::control::grep_entry(store, namespace_id)
        .await
        .expect("grep's entry exists");
    for segment in entry.runs().iter().flat_map(|run| &run.segments) {
        let key = extension_segment_object_key(&grep_extension_name(), segment);
        let bytes = store
            .get(&key, None)
            .await
            .expect("read segment")
            .expect("segment exists");
        let start = loonfs_types::usize_from_u64(segment.index_block.offset);
        let index =
            decode_index_block(&bytes[start..], &segment.index_block).expect("decode index");
        // The blocks that store the rejected value's revision rows, the first
        // block that stores the matching value's, and the rejected value's
        // row key prefix.
        let mut rejected_blocks = Vec::new();
        let mut matching_first = None;
        let mut rejected_prefix = None;
        for (position, entry) in index.iter().enumerate() {
            let start = loonfs_types::usize_from_u64(entry.block.offset);
            let block = decode_data_block_rows::<IndexRow>(
                &bytes[start..start + entry.block.stored_bytes as usize],
                &entry.block,
            )
            .expect("decode data block");
            for (row_key, row) in block.row_keys.iter().zip(&block.rows) {
                let IndexRow::ContentRevision(row) = row else {
                    continue;
                };
                if row.content_id == *rejected {
                    if rejected_blocks.last() != Some(&position) {
                        rejected_blocks.push(position);
                    }
                    // The key ends with the inode and the revision.
                    let mut parts = row_key.rsplitn(3, '-');
                    let prefix = parts.nth(2).expect("a revision row key");
                    rejected_prefix.get_or_insert_with(|| format!("{prefix}-"));
                } else if row.content_id == *matching {
                    matching_first.get_or_insert(position);
                }
            }
        }
        let Some(rejected_prefix) = rejected_prefix else {
            continue;
        };
        let matching_first = matching_first.expect("one segment holds both values' rows");
        assert!(
            rejected_blocks.len() > FIRST_READ_BLOCKS + 1,
            "the rejected value's rows span more blocks than its first read and the \
             shared block: {rejected_blocks:?}"
        );
        let read = index_blocks_for_key_range(
            &index,
            &rejected_prefix,
            string_prefix_upper_bound(&rejected_prefix).as_deref(),
        );
        assert_eq!(
            read,
            rejected_blocks[0]..matching_first + 1,
            "the read of the rejected value's rows ends with the matching value's first block"
        );
        let shared = &index[matching_first].block;
        return Held {
            key,
            first: index[rejected_blocks[0]].block.offset,
            later: index[rejected_blocks[FIRST_READ_BLOCKS]].block.offset,
            end: shared.offset + u64::from(shared.stored_bytes),
        };
    }
    panic!("no segment holds the rejected value's rows");
}

#[tokio::test]
async fn a_page_reads_a_value_whose_rows_span_more_blocks_than_its_first_read() {
    let directory = tempdir().expect("directory");
    // Once `held` is set, the outer gate parks the rejected value's first
    // read, the inner gate parks the reads of its later blocks, and the
    // count records the first read's blocks as they finish.
    let held = Arc::new(OnceLock::<Held>::new());
    let counted = CountFinished::new({
        let held = Arc::clone(&held);
        move |context: &OperationContext<'_>| match (held.get(), context.kind()) {
            (Some(held), OperationKind::Get { range: Some(range) }) => {
                held.first_read(context.key(), range.start_inclusive)
            }
            _ => false,
        }
    });
    let later = BlockingStore::matching(
        InterceptStore::with_interceptor(
            LocalFsStore::new(directory.path()).expect("store"),
            counted,
        ),
        {
            let held = Arc::clone(&held);
            move |context| match (held.get(), context.kind()) {
                (Some(held), OperationKind::Get { range: Some(range) }) => {
                    held.later_reads(context.key(), range.start_inclusive)
                }
                _ => false,
            }
        },
    );
    let first = Arc::new(BlockingStore::matching(later, {
        let held = Arc::clone(&held);
        move |context| match (held.get(), context.kind()) {
            (Some(held), OperationKind::Get { range: Some(range) }) => {
                held.first_read(context.key(), range.start_inclusive)
            }
            _ => false,
        }
    }));
    let later = first.inner();
    let first_reads = later.inner().interceptor();
    let store: SharedObjectStore = first.clone();
    let namespace_id = NamespaceId::parse("large-values").expect("namespace id");
    let (_writer, namespace) = writable_namespace(&store, &namespace_id).await;
    // The words in both values add enough gram rows that the segment is
    // larger than the 128 KiB that a reader loads whole, so the page reads
    // each data block on its own.
    let TwoValues {
        rejected,
        matching,
        pattern,
    } = two_values(&namespace).await;
    let rejected_id = rejected.content_ref().content_id.clone();
    let matching_id = matching.content_ref().content_id.clone();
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
    let needle = request(pattern);
    let page = || page_request(None, 1000);
    let to_hold = held_blocks(&store, &namespace_id, &rejected_id, &matching_id).await;
    held.set(to_hold).expect("the held reads are set once");

    // A page with a cold block cache. While the rejected value's first read
    // waits, the matching value's first read asks for the block that its
    // rows start in. Once the test releases the first read and its blocks
    // have been read, the test releases the later blocks, and the page has
    // to finish.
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
    bounded(Duration::from_secs(20), async {
        tokio::select! {
            response = &mut query => panic!("the page finished while its later reads were held: {response:?}"),
            () = first_reads.wait_for(FIRST_READ_BLOCKS) => {}
        }
    })
    .await
    .expect("the rejected value's first read finishes");
    later.release();
    let held_page = bounded(Duration::from_secs(20), &mut query)
        .await
        .expect("the page finishes once the store releases its reads")
        .expect("held page");

    // The same page with a cold block cache and nothing parked.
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
    assert_eq!(held_page, unheld, "holding reads leaves the page unchanged");
}

/// A page examines at most 4,096 files, and one file more tells it that
/// candidates remain. Over a rejected value and a matching value of 20
/// files, a page ends with a cursor after the 4,096th file in walk order
/// when a file follows it, and with no cursor when the 4,096th file is the
/// last. A rejected value of 4,096 files, and one of 4,097, take two pages,
/// and the first page ends after the 4,096th rejected file. A rejected value
/// of 4,076 files takes one page.
#[tokio::test]
async fn a_page_ends_at_the_examined_budget_with_a_cursor_only_when_files_remain() {
    for rejected_files in [
        EXAMINED_PER_PAGE - MATCHING_FILES,
        EXAMINED_PER_PAGE,
        EXAMINED_PER_PAGE + 1,
    ] {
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
        let published = rejected_files.min(EXAMINED_PER_PAGE);
        publish_prepared_files(&namespace, "rejected", published, rejected).await;
        for index in published..rejected_files {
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
        // The page walks the rejected value's files in inode order.
        let mut rejected_inodes = Vec::with_capacity(rejected_files);
        for index in 0..rejected_files {
            let path = AbsolutePath::parse(format!("/rejected-{index:04}.txt")).expect("path");
            rejected_inodes.push(namespace.stat(&path).await.expect("stat").inode_id);
        }
        rejected_inodes.sort_unstable();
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
        // Three pages are more than any case takes, so a cursor that repeats
        // fails the test instead of paging without end.
        for _ in 0..3 {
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
        let expected_pages = if rejected_files + MATCHING_FILES > EXAMINED_PER_PAGE {
            2
        } else {
            1
        };
        assert_eq!(
            pages.len(),
            expected_pages,
            "{rejected_files} rejected files take {expected_pages} pages"
        );
        if expected_pages == 2 {
            assert!(
                pages[0].matches.is_empty(),
                "the first page examines only rejected files"
            );
            let token = pages[0].next_cursor.as_ref().expect("a cursor");
            let decoded: GrepPageCursor = decode_cursor(token).expect("decode grep cursor");
            assert_eq!(
                decoded.last_inode_id,
                rejected_inodes[EXAMINED_PER_PAGE - 1],
                "the first page ends after the 4,096th rejected file"
            );
            assert_eq!(decoded.resume, GrepCursorPosition::AfterFile {});
        }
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
