//! Grep pages under the runtime's read permits.
//!
//! A page resolves its candidates in batches through
//! `stat_current_files_by_inode` and reads their content in an ordered queue
//! of content reads. Both take read permits from the runtime's execution
//! budget. The test runs first pages, each over a namespace of its own,
//! whose candidates need several batches. The store serves the content of
//! each namespace's first value and parks every other content read, so each
//! page fills its queue of content reads, takes its first result, and asks
//! for a read permit for its next batch while its other reads have permits.
//! The test releases the parked reads only once every page has taken its
//! first result and asked for that permit, and the pages then have to
//! finish, with the permits returned.

use crate::common::{
    page_request, publish_prepared_files, request, share_writer, CountFinished, GrepHost,
};
use crate::grep_step_permits::content_object_writer;
use loonfs::{ExecutionBudget, ExecutionBudgetStats, NamespaceId, SharedObjectStore};
use loonfs_grep::codec::ContentValue;
use loonfs_objectstore::layout::content_id_of;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{
    BlockingStore, InterceptStore, KeyPredicate, OperationContext, OperationSelector,
};
use loonfs_types::ContentId;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tempfile::tempdir;

/// Content values in the namespace, within the page's budget of 256 values
/// whose content it reads. The 4,092 files are within the page's budget of
/// 4,096 examined candidates, so the page has no next page.
const VALUES: usize = 132;
/// Files of each value. A batch resolves at most 1,000 candidates: 32 values
/// of 31 files and 8 files of the 33rd. The first file of the 33rd value
/// closes the 32nd value's group, so a page fills its queue of 32 content
/// reads from its first batch, and once it takes the first result it needs
/// its second batch for the 33rd value's group.
const FILES_PER_VALUE: usize = 31;
/// The most pages that a case runs at once, each over a namespace of its own.
const MAX_PAGES: usize = 2;
/// The content reads that one page keeps in flight.
const GREP_CONTENT_READS_IN_FLIGHT: usize = 32;

/// Picks the store operations that [`CountFinished`] counts.
type Selects = Box<dyn Fn(&OperationContext<'_>) -> bool + Send + Sync>;
/// The test's store: a gate in front of a count of the finished reads of
/// each namespace's first value's content.
type PageStore = BlockingStore<InterceptStore<LocalFsStore, CountFinished<Selects>>>;

/// Runs a first page over each of `namespaces` at once through `host`, whose
/// reader draws from `budget`, and returns the budget's counts if the pages
/// are still running after the timeout.
///
/// The function releases the parked content reads once every page has read
/// its namespace's first value's content and the budget counts 32 reads
/// running or waiting for each page. A page has at most 32 content reads,
/// and once its first read has finished it has at most 31 until it takes the
/// first result and asks for its second batch. So every page has taken its
/// first result and asked for the second batch's permit before the function
/// releases anything.
async fn run_pages(
    blocking: &PageStore,
    host: &GrepHost,
    budget: &ExecutionBudget,
    namespaces: &[NamespaceId],
) -> Result<(), Box<ExecutionBudgetStats>> {
    let pages = namespaces.len();
    let finished = blocking.inner().interceptor();
    let before = finished.finished();
    // Every file has the pattern's grams and no match, so no page fills
    // before it has examined every candidate.
    let needle = request("needle");
    blocking.arm();
    let mut queries = pin!(futures::future::join_all(namespaces.iter().map(
        |namespace_id| host.grep(namespace_id, &needle, page_request(None, 1000))
    )));
    let started = pages * GREP_CONTENT_READS_IN_FLIGHT;
    let held = async {
        finished.wait_for(before + pages).await;
        loop {
            let stats = budget.stats();
            if stats.reads_running + stats.reads_waiting >= started {
                break;
            }
            tokio::task::yield_now().await;
        }
    };
    bounded(Duration::from_secs(30), async {
        tokio::select! {
            responses = &mut queries => panic!("the pages finished while their content reads were held: {responses:?}"),
            () = held => {}
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the content reads never parked: {:?}", budget.stats()));
    blocking.release();
    match bounded(Duration::from_secs(20), &mut queries).await {
        Ok(responses) => {
            for response in responses {
                let page = response.expect("grep page");
                assert!(page.matches.is_empty(), "no file matches");
                assert!(page.next_cursor.is_none(), "one page examines every file");
            }
            let stats = budget.stats();
            assert_eq!(
                (stats.reads_running, stats.reads_waiting),
                (0, 0),
                "the pages return every read permit"
            );
            Ok(())
        }
        Err(_) => Err(Box::new(budget.stats())),
    }
}

#[tokio::test]
async fn concurrent_grep_pages_finish_whatever_the_read_permits() {
    let directory = tempdir().expect("directory");
    // Once the pages start, the store serves the content of each
    // namespace's first value in walk order, and parks every other content
    // GET while the gate is armed. Each namespace's values differ from the
    // other's, so each page reads its first value's content itself.
    let paging = Arc::new(AtomicBool::new(false));
    let firsts = Arc::new(OnceLock::<BTreeSet<ContentId>>::new());
    let first_value = {
        let firsts = Arc::clone(&firsts);
        move |key: &str| {
            content_id_of(key).is_some_and(|content_id| {
                firsts
                    .get()
                    .is_some_and(|firsts| firsts.contains(&content_id))
            })
        }
    };
    let counted: Selects = Box::new({
        let first_value = first_value.clone();
        move |context| OperationSelector::Get.matches(context.kind()) && first_value(context.key())
    });
    let blocking = Arc::new(BlockingStore::matching(
        InterceptStore::with_interceptor(
            LocalFsStore::new(directory.path()).expect("store"),
            CountFinished::new(counted),
        ),
        {
            let paging = Arc::clone(&paging);
            let content = KeyPredicate::content_blob();
            move |context| {
                paging.load(Ordering::SeqCst)
                    && content.matches(context.key())
                    && OperationSelector::Get.matches(context.kind())
                    && !first_value(context.key())
            }
        },
    ));
    let store: SharedObjectStore = blocking.clone();
    let writer = content_object_writer(&store).await;
    share_writer(&store, &writer);
    let mut namespaces = Vec::new();
    let mut first_ids = BTreeSet::new();
    for page in 0..MAX_PAGES {
        let namespace_id =
            NamespaceId::parse(format!("page-permits-{page}")).expect("namespace id");
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let mut first: Option<ContentValue> = None;
        for value in 0..VALUES {
            // The writer stores every value as a content object, so a
            // prepared value's content ID is its final one.
            let prepared = namespace
                .prepare_content(format!("needl edle {page} {value}\n").as_bytes())
                .await
                .expect("prepare content");
            let content_value = ContentValue::of(prepared.content_ref());
            first = Some(first.map_or(content_value, |first| first.min(content_value)));
            publish_prepared_files(
                &namespace,
                &format!("value-{value:03}"),
                FILES_PER_VALUE,
                prepared,
            )
            .await;
        }
        first_ids.insert(first.expect("a value").content_id());
        GrepHost::new(&store)
            .await
            .enable_grep_index(&namespace_id)
            .await
            .expect("index the namespace");
        namespaces.push(namespace_id);
    }
    firsts
        .set(first_ids)
        .expect("the first values are set once");

    // Each case is a number of read permits and a number of pages. A page
    // asks for its second batch's permit with 31 content reads started, so it
    // needs 32 permits. 31 and 2 permits don't fit one page, 62 don't fit two,
    // and 40 and the default of 64 fit. With one page and 2 or 31 permits,
    // the parked reads have every permit while the page waits for one, so a
    // walk that stopped polling its content reads while it waited for a
    // batch never finishes. With two pages and 62 permits, which page's
    // reads have the permits depends on the order the permits were granted,
    // and a permit can be free for a page's batch. In each case every page's
    // first content read gets a permit before the parked reads have them
    // all, so the test can wait for that read to finish.
    paging.store(true, Ordering::SeqCst);
    let default_permits = loonfs::DEFAULT_MAX_CONCURRENT_READS.get();
    let mut hung = Vec::new();
    for (permits, pages) in [(2, 1), (31, 1), (40, 1), (62, 2), (default_permits, 2)] {
        let budget = ExecutionBudget::builder()
            .max_concurrent_reads(NonZeroUsize::new(permits).expect("a read permit"))
            .build();
        let host =
            GrepHost::with_reader(&store, |builder| builder.execution_budget(budget.clone())).await;
        if let Err(stats) = run_pages(&blocking, &host, &budget, &namespaces[..pages]).await {
            hung.push((permits, pages, stats));
        }
    }
    assert!(
        hung.is_empty(),
        "these pages hung, as (read permits, pages, budget counts at the timeout): {hung:#?}"
    );
}
