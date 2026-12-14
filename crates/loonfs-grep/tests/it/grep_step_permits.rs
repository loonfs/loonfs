//! How many grep steps hold file content or index segments at once.

use crate::common::GrepHost;
use loonfs::engine::PermitCounts;
use loonfs::{InlineContentPolicy, LoonFs, NamespaceId, SharedObjectStore, Writable};
use loonfs_grep::{GramIndexBuildPolicy, GrepBuildOutcome, GrepReorganizeOutcome, GrepStepBudget};
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily, KeyPrefix};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, NamespaceOverlapStore, OperationSelector,
};
use std::assert_matches;
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// Watches content reads and writes and grep segment reads and writes,
/// keyed by the namespace that owns them.
fn content_watch(inner: LocalFsStore) -> NamespaceOverlapStore<LocalFsStore> {
    NamespaceOverlapStore::new(inner, |context| {
        let kind = context.kind();
        (OperationSelector::Get.matches(kind) || OperationSelector::Put.matches(kind))
            .then(|| content_namespace(context.key()))
            .flatten()
    })
}

/// The pool of a content object or the namespace of a grep segment. Each
/// namespace in these tests is created without a source, so each has a pool
/// of its own.
fn content_namespace(key: &str) -> Option<String> {
    parse_object_key(key).and_then(|parsed| match (parsed.family(), parsed.prefix()) {
        (DurableObjectFamily::ContentBlob, KeyPrefix::Pool(id))
        | (DurableObjectFamily::ExtensionSegment, KeyPrefix::Namespace(id)) => Some(id.to_owned()),
        _ => None,
    })
}

/// A writer that stores every file as a content object, so a step's content
/// reads reach the store.
pub(crate) async fn content_object_writer(store: &SharedObjectStore) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id(
            "grep-step-permits-writer",
        ))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            inline_content: InlineContentPolicy {
                inline_content_threshold_bytes: 0,
                ..InlineContentPolicy::default()
            },
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

async fn put_files(writer: &LoonFs<Writable>, namespace_id: &NamespaceId, prefix: &str) {
    let namespace = writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace");
    for index in 0..2 {
        namespace
            .put_file(
                &format!("/{prefix}-{index}.txt"),
                format!("needle {prefix} {index}\n").as_bytes(),
            )
            .await
            .expect("put file");
    }
}

async fn namespace_with_files(writer: &LoonFs<Writable>, name: &str) -> NamespaceId {
    let namespace_id = NamespaceId::parse(name).expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    put_files(writer, &namespace_id, "first").await;
    namespace_id
}

async fn blocking_setup(
    directory: &tempfile::TempDir,
) -> (Arc<BlockingStore<LocalFsStore>>, LoonFs<Writable>, GrepHost) {
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::content_blob(),
        OperationSelector::Get,
    ));
    let store: SharedObjectStore = blocking.clone();
    let writer = content_object_writer(&store).await;
    let host = GrepHost::new(&store).await;
    (blocking, writer, host)
}

/// Starts a build step and returns it parked at its first content read,
/// holding a step permit.
async fn parked_build_step<'a>(
    blocking: &BlockingStore<LocalFsStore>,
    budgeted: &'a GrepHost,
    namespace_id: &'a NamespaceId,
) -> Pin<Box<impl Future<Output = loonfs_grep::Result<GrepBuildOutcome>> + 'a>> {
    blocking.block_next();
    let mut step = Box::pin(async move {
        budgeted
            .steps_of(namespace_id, 0)
            .await
            .build_step(GramIndexBuildPolicy::default())
            .await
    });
    tokio::select! {
        outcome = &mut step => panic!("the step finished while its read was held: {outcome:?}"),
        () = blocking.wait_until_blocked() => {}
    }
    step
}

/// Drives `step` until `budget` reports `expected`. The step must not finish
/// first.
async fn drive_until_reported(
    step: &mut (impl Future<Output = loonfs_grep::Result<GrepBuildOutcome>> + Unpin),
    budget: &GrepStepBudget,
    expected: PermitCounts,
) {
    let reported = async {
        while budget.stats() != expected {
            tokio::task::yield_now().await;
        }
    };
    bounded(Duration::from_secs(10), async {
        tokio::select! {
            outcome = step => panic!("the step finished before the budget reported {expected:?}: {outcome:?}"),
            () = reported => {}
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the budget reported {:?}, not {expected:?}", budget.stats()));
}

#[tokio::test]
async fn no_more_grep_steps_hold_content_than_the_limit() {
    let directory = tempdir().expect("directory");
    let watch = Arc::new(content_watch(
        LocalFsStore::new(directory.path()).expect("store"),
    ));
    let store: SharedObjectStore = watch.clone();
    let writer = content_object_writer(&store).await;
    let host = GrepHost::new(&store).await;
    let budgeted = &host.with_budget(&GrepStepBudget::new(NonZeroUsize::MIN));
    let mut namespaces = Vec::new();
    for index in 0..3 {
        let namespace_id = namespace_with_files(&writer, &format!("permits-{index}")).await;
        budgeted
            .enable_of(&namespace_id)
            .await
            .expect("enable grep");
        namespaces.push(namespace_id);
    }
    // The backfill run and the incremental run make a reorganize step due.
    let policy = GramIndexBuildPolicy {
        max_runs: NonZeroUsize::new(2).expect("two delta runs"),
        ..GramIndexBuildPolicy::default()
    };
    watch.reset_peak();

    let backfills =
        futures::future::try_join_all(namespaces.iter().map(|namespace_id| async move {
            budgeted
                .steps_of(namespace_id, 0)
                .await
                .build_step(policy)
                .await
        }))
        .await
        .expect("backfill steps");
    for namespace_id in &namespaces {
        put_files(&writer, namespace_id, "second").await;
    }
    let increments =
        futures::future::try_join_all(namespaces.iter().map(|namespace_id| async move {
            budgeted
                .steps_of(namespace_id, 0)
                .await
                .build_step(policy)
                .await
        }))
        .await
        .expect("incremental steps");
    let reorganizations =
        futures::future::try_join_all(namespaces.iter().map(|namespace_id| async move {
            budgeted
                .steps_of(namespace_id, 0)
                .await
                .reorganize_step(policy)
                .await
        }))
        .await
        .expect("reorganize steps");

    for outcome in backfills.iter().chain(&increments) {
        assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
    }
    for outcome in &reorganizations {
        assert_matches!(outcome, GrepReorganizeOutcome::UnitWritten { .. });
    }
    assert_eq!(
        watch.peak_namespaces(),
        1,
        "one step holds content at a time, across every namespace"
    );
}

#[tokio::test]
async fn workers_over_two_stores_share_one_step_permit() {
    let first_directory = tempdir().expect("directory");
    let second_directory = tempdir().expect("directory");
    let (blocking, first_writer, first_host) = blocking_setup(&first_directory).await;
    let (_, second_writer, second_host) = blocking_setup(&second_directory).await;
    let budget = GrepStepBudget::new(NonZeroUsize::MIN);
    let first_budgeted = first_host.with_budget(&budget);
    let second_budgeted = second_host.with_budget(&budget);
    let first = namespace_with_files(&first_writer, "first").await;
    let second = namespace_with_files(&second_writer, "second").await;
    first_budgeted.enable_of(&first).await.expect("enable grep");
    second_budgeted
        .enable_of(&second)
        .await
        .expect("enable grep");

    let holding_step = parked_build_step(&blocking, &first_budgeted, &first).await;
    assert_eq!(
        budget.stats(),
        PermitCounts {
            running: 1,
            waiting: 0
        }
    );
    let mut waiting_step = Box::pin(async {
        second_budgeted
            .steps_of(&second, 0)
            .await
            .build_step(GramIndexBuildPolicy::default())
            .await
    });
    drive_until_reported(
        &mut waiting_step,
        &budget,
        PermitCounts {
            running: 1,
            waiting: 1,
        },
    )
    .await;

    blocking.release();
    let outcome = holding_step.await.expect("holding step");
    assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
    let outcome = bounded(Duration::from_secs(10), waiting_step)
        .await
        .expect("the waiting step takes the permit the first step returned")
        .expect("waiting step");
    assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
    assert_eq!(budget.stats(), PermitCounts::default());
}

#[tokio::test]
async fn an_up_to_date_step_on_either_worker_takes_no_permit() {
    let first_directory = tempdir().expect("directory");
    let second_directory = tempdir().expect("directory");
    let (blocking, first_writer, first_host) = blocking_setup(&first_directory).await;
    let (_, second_writer, second_host) = blocking_setup(&second_directory).await;
    let budget = GrepStepBudget::new(NonZeroUsize::MIN);
    let first_budgeted = first_host.with_budget(&budget);
    let second_budgeted = second_host.with_budget(&budget);
    let mut current = Vec::new();
    for (writer, host, budgeted) in [
        (&first_writer, &first_host, &first_budgeted),
        (&second_writer, &second_host, &second_budgeted),
    ] {
        let namespace_id = namespace_with_files(writer, "current").await;
        host.enable_grep_index(&namespace_id)
            .await
            .expect("index the current namespace");
        current.push((budgeted, namespace_id));
    }
    let busy = namespace_with_files(&first_writer, "busy").await;
    first_budgeted.enable_of(&busy).await.expect("enable grep");

    let busy_step = parked_build_step(&blocking, &first_budgeted, &busy).await;
    for (budgeted, namespace_id) in &current {
        let outcome = bounded(
            Duration::from_secs(10),
            budgeted
                .steps_of(namespace_id, 0)
                .await
                .build_step(GramIndexBuildPolicy::default()),
        )
        .await
        .expect("an up-to-date step does not wait for the held permit")
        .expect("build step");
        assert_matches!(outcome, GrepBuildOutcome::UpToDate { .. });
    }
    assert_eq!(
        budget.stats(),
        PermitCounts {
            running: 1,
            waiting: 0
        }
    );

    blocking.release();
    let outcome = busy_step.await.expect("busy step");
    assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
}

#[tokio::test]
async fn a_dropped_step_returns_its_permit() {
    let directory = tempdir().expect("directory");
    let (blocking, writer, host) = blocking_setup(&directory).await;
    let budgeted = host.with_budget(&GrepStepBudget::new(NonZeroUsize::MIN));
    let holding = namespace_with_files(&writer, "holding").await;
    let waiting = namespace_with_files(&writer, "waiting").await;
    for namespace_id in [&holding, &waiting] {
        budgeted.enable_of(namespace_id).await.expect("enable grep");
    }
    let policy = GramIndexBuildPolicy::default();

    // One step takes the only permit and parks at its first content read.
    blocking.block_next();
    let mut holding_step = Box::pin(async {
        budgeted
            .steps_of(&holding, 0)
            .await
            .build_step(policy)
            .await
    });
    tokio::select! {
        outcome = &mut holding_step => panic!("the holding step finished while its read was held: {outcome:?}"),
        () = blocking.wait_until_blocked() => {}
    }
    // Another step with work waits for that permit, and is dropped waiting.
    bounded(Duration::from_millis(200), async {
        budgeted
            .steps_of(&waiting, 0)
            .await
            .build_step(policy)
            .await
    })
    .await
    .expect_err("a step with work waits while the only permit is held");
    drop(holding_step);
    blocking.release();

    let outcome = bounded(
        Duration::from_secs(10),
        budgeted.steps_of(&waiting, 0).await.build_step(policy),
    )
    .await
    .expect("both dropped steps returned the permit")
    .expect("build step");
    assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
}

#[tokio::test]
async fn a_step_dropped_while_waiting_leaves_the_counts_at_zero() {
    let directory = tempdir().expect("directory");
    let (blocking, writer, host) = blocking_setup(&directory).await;
    let budget = GrepStepBudget::new(NonZeroUsize::MIN);
    let budgeted = host.with_budget(&budget);
    let holding = namespace_with_files(&writer, "holding").await;
    let waiting = namespace_with_files(&writer, "waiting").await;
    for namespace_id in [&holding, &waiting] {
        budgeted.enable_of(namespace_id).await.expect("enable grep");
    }

    let holding_step = parked_build_step(&blocking, &budgeted, &holding).await;
    let mut waiting_step = Box::pin(async {
        budgeted
            .steps_of(&waiting, 0)
            .await
            .build_step(GramIndexBuildPolicy::default())
            .await
    });
    drive_until_reported(
        &mut waiting_step,
        &budget,
        PermitCounts {
            running: 1,
            waiting: 1,
        },
    )
    .await;
    drop(waiting_step);
    assert_eq!(
        budget.stats(),
        PermitCounts {
            running: 1,
            waiting: 0
        }
    );

    blocking.release();
    let outcome = holding_step.await.expect("holding step");
    assert_matches!(outcome, GrepBuildOutcome::Indexed { .. });
    assert_eq!(budget.stats(), PermitCounts::default());
}
