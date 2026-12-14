//! Grep pages under the runtime's read permits.
//!
//! A page resolves its candidates in batches through
//! `stat_current_files_by_inode` and reads their content in an ordered queue
//! of content reads. Both take read permits from the runtime's execution
//! budget. These tests run first pages over a namespace whose candidates
//! need several batches. The store serves the first value's content and
//! holds every other content read, so each page fills its queue of content
//! reads, takes its first result, and asks for a read permit for its next
//! batch while the other reads have the permits. The store then releases
//! the reads, and the pages have to finish, with the permits returned.

use crate::common::{page_request, publish_one_value_files, request, share_writer, GrepHost};
use crate::grep_step_permits::content_object_writer;
use loonfs::{ExecutionBudget, ExecutionBudgetStats, NamespaceId, SharedObjectStore};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tempfile::tempdir;

/// Content values in the namespace, within the page's budget of 256 values
/// whose content it reads.
const VALUES: usize = 136;
/// Files of each value. A batch resolves at most 1,000 candidates, and 33
/// values of 30 files fit in one, so a page fills its queue of 32 content
/// reads from its first batch. Once it takes the first result, it needs its
/// second batch to complete the 33rd value's group. The 4,080 files are
/// within the page's budget of 4,096 examined candidates, so the page has no
/// next page.
const FILES_PER_VALUE: usize = 30;
/// The content reads that one page keeps in flight.
const GREP_CONTENT_READS_IN_FLIGHT: usize = 32;

/// Runs `pages` first pages at once through `host`, whose reader draws from
/// `budget`. The store releases the parked content reads once every page has
/// its 31 other content reads and the read of its second batch started.
/// Returns the budget's counts if the pages are still running after the
/// timeout.
async fn run_pages(
    blocking: &BlockingStore<LocalFsStore>,
    host: &GrepHost,
    budget: &ExecutionBudget,
    namespace_id: &NamespaceId,
    pages: usize,
) -> Result<(), Box<ExecutionBudgetStats>> {
    // Every file has the pattern's grams and no match, so no page fills
    // before it has examined every candidate.
    let needle = request("needle");
    blocking.arm();
    let mut queries = pin!(futures::future::join_all((0..pages).map(|_| host.grep(
        namespace_id,
        &needle,
        page_request(None, 1000)
    ))));
    let started = pages * GREP_CONTENT_READS_IN_FLIGHT;
    let held = async {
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
    // Once the pages start, the store serves the first content object that
    // a page reads, which is the first value's in walk order, and parks
    // every other content GET while the gate is armed.
    let paging = Arc::new(AtomicBool::new(false));
    let first_content = Arc::new(OnceLock::<String>::new());
    let blocking = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        {
            let paging = Arc::clone(&paging);
            let first_content = Arc::clone(&first_content);
            let content = KeyPredicate::content_blob();
            move |context| {
                paging.load(Ordering::SeqCst)
                    && content.matches(context.key())
                    && OperationSelector::Get.matches(context.kind())
                    && *first_content.get_or_init(|| context.key().to_owned()) != context.key()
            }
        },
    ));
    let store: SharedObjectStore = blocking.clone();
    let writer = content_object_writer(&store).await;
    share_writer(&store, &writer);
    let namespace_id = NamespaceId::parse("page-permits").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    for value in 0..VALUES {
        let content = format!("needl edle {value}\n");
        publish_one_value_files(
            &namespace,
            &format!("value-{value:02}"),
            FILES_PER_VALUE,
            content.as_bytes(),
        )
        .await;
    }
    GrepHost::new(&store)
        .await
        .enable_grep_index(&namespace_id)
        .await
        .expect("index the namespace");

    // Each case is a number of read permits and a number of pages. A page has
    // 31 content reads started when it asks for its second batch, so 40
    // permits fit one page and not two, and the default of 64 fits two pages
    // and not three. Where they don't fit, the parked reads have every permit
    // that the batches ask for, and a walk that stopped polling its content
    // reads while it waited for a batch never finishes.
    paging.store(true, Ordering::SeqCst);
    let default_permits = loonfs::DEFAULT_MAX_CONCURRENT_READS.get();
    let mut hung = Vec::new();
    for (permits, pages) in [
        (2, 1),
        (40, 1),
        (40, 2),
        (default_permits, 2),
        (default_permits, 3),
    ] {
        let budget = ExecutionBudget::builder()
            .max_concurrent_reads(NonZeroUsize::new(permits).expect("a read permit"))
            .build();
        let host =
            GrepHost::with_reader(&store, |builder| builder.execution_budget(budget.clone())).await;
        if let Err(stats) = run_pages(&blocking, &host, &budget, &namespace_id, pages).await {
            hung.push((permits, pages, stats));
        }
    }
    assert!(
        hung.is_empty(),
        "these pages hung, as (read permits, pages, budget counts at the timeout): {hung:#?}"
    );
}
