//! A maintenance scheduler that a host builds and drives without its loops.

use loonfs::metrics::DefaultMetricsRecorder;
use loonfs::{LoonFs, Maintenance, NamespaceId, SharedObjectStore};
use loonfs_http::{Namespaces, Scheduler, SchedulerConfig, SchedulerState, WriterSessions as _};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{KeyPredicate, RecordingStore};
use std::sync::Arc;
use std::time::Duration;

const DAY_MS: u64 = 24 * 60 * 60 * 1_000;

/// Returns the number of WAL objects in the tail of `namespace_id`.
async fn wal_tail_objects(maintenance: &Maintenance, namespace_id: &NamespaceId) -> u64 {
    maintenance
        .diagnostics(namespace_id)
        .await
        .expect("namespace diagnostics")
        .wal_tail_objects
}

/// Checks that a scheduler that a host builds starts no loop, so the store
/// sees no request while two days pass on the host's clock and on the Tokio
/// clock. Then `run_due_steps` folds the tail of the session that the table
/// holds, `run_round` folds the tail of a namespace without a session (both
/// past the fold age), and a round after `cancel` sends no request.
#[tokio::test(start_paused = true)]
async fn a_scheduler_runs_steps_only_when_its_host_calls_them() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let shared: SharedObjectStore = store.clone();
    let [held, unheld] = ["held", "unheld"].map(namespace_id);

    // A writer that ran before the host started left an unfolded tail.
    let writer = LoonFs::builder_with_store(shared.clone(), loonfs::Context::Service)
        .writer_id(writer_id("before-the-host"))
        .build()
        .await
        .expect("build the writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&unheld)
        .await
        .expect("create the namespace");
    writer
        .open_namespace(&unheld)
        .await
        .expect("open the namespace")
        .put_file("/tail.txt", b"unfolded")
        .await
        .expect("write the tail");
    let now_ms = writer.now_ms();
    writer.shutdown().await.expect("stop the writer");

    let clock = Arc::new(ManualClock::new(now_ms));
    let runtime = LoonFs::builder_with_store(shared, loonfs::Context::Service)
        .writer_id(writer_id("host"))
        .wall_clock(clock.clone())
        .monotonic_timer(clock.clone())
        .build()
        .await
        .expect("build the host runtime")
        .with_actor(loonfs_test_support::test_actor());
    let maintenance = runtime.maintenance();
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        SchedulerConfig::default(),
        Arc::clone(&namespaces),
        None,
        &DefaultMetricsRecorder::new(),
    );
    runtime
        .create_namespace(&held)
        .await
        .expect("create the namespace");
    let handle = namespaces.open(&held).await.expect("hold the session");
    handle
        .put_file("/tail.txt", b"unfolded")
        .await
        .expect("write the tail");

    store.reset();
    clock.advance_ms(2 * DAY_MS);
    tokio::time::advance(Duration::from_millis(2 * DAY_MS)).await;
    // Lets any task that the scheduler had spawned run its steps.
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
    assert!(
        store.take().is_empty(),
        "a scheduler that its host built runs no step on its own"
    );

    scheduler.run_due_steps().await;
    assert!(!store.take().is_empty());
    assert_eq!(
        wal_tail_objects(&maintenance, &held).await,
        0,
        "the session steps fold the held session's idle tail"
    );
    assert!(
        wal_tail_objects(&maintenance, &unheld).await > 0,
        "the session steps leave a namespace without a session to the round"
    );

    store.reset();
    let report = scheduler.run_round().await;
    assert!(!store.take().is_empty());
    assert_eq!(report.namespaces, 2);
    assert!(report.complete);
    assert_eq!(
        wal_tail_objects(&maintenance, &unheld).await,
        0,
        "the round's job folds the idle tail of a namespace without a session"
    );

    scheduler.cancel();
    store.reset();
    assert!(!scheduler.run_round().await.complete);
    assert!(
        store.take().is_empty(),
        "a round after `cancel` starts no step"
    );
    drop(handle);
    runtime.shutdown().await.expect("shut down the runtime");
}

/// Checks that, with `makes_collection_pass = false` and `sends_jobs = false`,
/// the host builds the scheduler over the HTTP API's table of writer
/// sessions, and that `Scheduler::run_due_steps` closes an idle session in
/// that table without a store request.
#[tokio::test]
async fn run_due_steps_closes_an_idle_session_when_the_host_makes_no_round() {
    use crate::common::http_split_support::test_config;
    use crate::common::{app, GrepMode};
    use loonfs::metrics::MetricValue;

    let temp_dir = tempfile::tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    for (index, mode) in [true, false].into_iter().enumerate() {
        let mut app_config = test_config(
            temp_dir.path().join("store"),
            "unmaintained-host",
            "unmaintained-host",
        );
        app_config.object_store = Some(store.clone());
        app_config.grep = GrepMode::Disabled;
        app_config.serves_maintenance = mode;
        app_config.scheduler.makes_collection_pass = false;
        app_config.scheduler.sends_jobs = false;
        app_config.scheduler.idle_session_close_after_ms = std::num::NonZeroU64::MIN;
        let (_, state) = app(app_config).await;
        // The table keeps the session open after the handle is dropped,
        // until the scheduler closes it.
        let sessions_open = || {
            state
                .http
                .metrics
                .snapshot()
                .by_name("loonfs.publisher.sessions_open")
                .find_map(|entry| match entry.value {
                    MetricValue::Gauge(value) => Some(value),
                    _ => None,
                })
                .unwrap_or(0)
        };

        let embedded_ns = namespace_id(&format!("unmaintained-embedded-{index}"));
        state
            .http
            .runtime
            .create_namespace(&embedded_ns)
            .await
            .expect("create namespace");
        drop(
            state
                .http
                .namespaces
                .open(&embedded_ns)
                .await
                .expect("open session"),
        );
        assert_eq!(sessions_open(), 1);

        store.take();
        let opened_ms = state.http.runtime.monotonic_timer().monotonic_now_ms();
        while state.http.runtime.monotonic_timer().monotonic_now_ms() <= opened_ms + 1 {
            tokio::task::yield_now().await;
        }
        state.scheduler.run_due_steps().await;
        assert_eq!(
            sessions_open(),
            0,
            "`Scheduler::run_due_steps` closes an idle session with `serves_maintenance = {mode}`"
        );
        assert!(
            store.take().is_empty(),
            "`Scheduler::run_due_steps` makes no store request for a session that never published"
        );
        state.http.runtime.shutdown().await.expect("shutdown");
    }
}
