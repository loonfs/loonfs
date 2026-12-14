//! Grep pages under the runtime's read permits.
//!
//! A page resolves its candidates in batches through
//! `stat_current_files_by_inode` and reads their content in an ordered queue
//! of content reads. Both take read permits from the runtime's execution
//! budget. These tests run first pages over a namespace whose candidates
//! need a second batch, with a content read held at the store until every
//! read permit is taken, and check that the pages finish.

use crate::common::{page_request, publish_one_value_files, request, share_writer, GrepHost};
use crate::grep_step_permits::content_object_writer;
use loonfs::{ExecutionBudget, ExecutionBudgetStats, NamespaceId, SharedObjectStore};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector};
use std::num::NonZeroUsize;
use std::pin::pin;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// Content values in the namespace. More than the page's 32 content reads in
/// flight, so the page fills its queue before it runs out of values.
const VALUES: usize = 40;
/// Files of each value. 32 values of 30 files is 960 candidates, so the
/// page's second batch of candidates (a batch resolves at most 1,000) starts
/// while the first values' content reads are in flight.
const FILES_PER_VALUE: usize = 30;
/// The content reads that one page keeps in flight.
const GREP_CONTENT_READS_IN_FLIGHT: usize = 32;

/// How a set of concurrent first pages ended.
#[derive(Debug)]
enum Outcome {
    Finished,
    /// The pages were still running after the timeout, with these reads
    /// holding or waiting for permits.
    Hung(ExecutionBudgetStats),
}

/// Runs `pages` first pages at once through `host`, whose reader draws from
/// `budget` with `permits` read permits. Every content read parks at the
/// store until the content reads hold every permit, or every page has its
/// 32 content reads parked, and then the store releases them.
async fn run_pages(
    blocking: &BlockingStore<LocalFsStore>,
    host: &GrepHost,
    budget: &ExecutionBudget,
    permits: usize,
    namespace_id: &NamespaceId,
    pages: usize,
) -> Outcome {
    let needle = request("needle");
    blocking.arm();
    let mut queries = pin!(futures::future::join_all((0..pages).map(|_| host.grep(
        namespace_id,
        &needle,
        page_request(None, 1000)
    ))));
    let parked = permits.min(pages * GREP_CONTENT_READS_IN_FLIGHT);
    let held = async {
        while budget.stats().reads_running < parked {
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
    tokio::select! {
        responses = &mut queries => {
            for response in responses {
                response.expect("grep page");
            }
            Outcome::Finished
        }
        () = tokio::time::sleep(Duration::from_secs(20)) => Outcome::Hung(budget.stats()),
    }
}

#[tokio::test]
async fn concurrent_grep_pages_finish_whatever_the_read_permits() {
    let directory = tempdir().expect("directory");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::content_blob(),
        OperationSelector::Get,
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
        let content = format!("needle {value}\n");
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

    // Each case is a number of read permits and a number of pages. One page
    // keeps at most 31 content reads in flight while it resolves its next
    // batch, so 40 permits fit one page and not two, and the default of 64
    // fits two pages and not three.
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
        let outcome = run_pages(&blocking, &host, &budget, permits, &namespace_id, pages).await;
        eprintln!("{pages} page(s) under {permits} read permits: {outcome:?}");
        if let Outcome::Hung(stats) = outcome {
            hung.push((permits, pages, stats));
        }
    }
    assert!(
        hung.is_empty(),
        "these pages hung, as (read permits, pages, budget counts at the timeout): {hung:#?}"
    );
}
