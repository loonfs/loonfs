//! Concurrent steps preserve session progress and share the host's slots.

use super::retention::{retention_config, START_MS, WINDOW_MS};
use super::{scheduler_config, with_held, SchedulerServer};
use crate::scheduler::retries::MaintenanceCall;
use crate::WriterSessions as _;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector, RecordingStore};
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

/// Checks that a round's jobs on a namespace whose session steps are
/// running go through the same session beside the steps. The round reads the
/// namespace's due report while the step's fold is parked, its `metadata`
/// job waits for that fold in the session instead of skipping the
/// namespace, and its advance then moves the floor in the same session,
/// without a claim, in the same round.
#[tokio::test]
async fn a_job_runs_through_a_session_beside_its_running_step() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("beside-a-step");
    let namespace_prefix = loonfs_objectstore::keys::namespace_prefix(&namespace_id);
    let store = Arc::new(BlockingStore::new(
        RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::new({
            let namespace_prefix = namespace_prefix.clone();
            move |key| key.starts_with(&namespace_prefix) || key.starts_with("pools/")
        }),
        OperationSelector::Any,
    ));
    let mut config = retention_config(Some(WINDOW_MS));
    // The session's metadata step folds the session's tail, so the gate
    // parks the step at the fold's first request, which writes the folded
    // content under the pool's prefix. A gate on the namespace's prefix alone
    // would park one of the fold's concurrent segment puts and let the others
    // through.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    let server = SchedulerServer::start(store.clone(), &config, START_MS).await;
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    let seq = held
        .put_file("/old.txt", b"history")
        .await
        .expect("publish")
        .committed_seq;
    held.fold_wal().await.expect("fold the history");
    server.clock.advance_ms(2 * WINDOW_MS);
    held.put_file("/new.txt", b"recent").await.expect("publish");
    server
        .clock
        .advance_ms(config.scheduler.maintenance_interval_ms.get());
    let epoch = loonfs_core::test_support::namespace_store(&*store, &namespace_id)
        .load_read_state()
        .await
        .expect("the head")
        .writer_epoch;

    store.block_next();
    let steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    bounded(Duration::from_secs(10), store.wait_until_blocked())
        .await
        .expect("the step's fold parks");
    // The recording store is inside the gate, so the parked request isn't
    // recorded until the gate opens, and every request under the
    // namespace's prefix recorded from here on is the round's.
    store.inner().reset();
    let round = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_round().await }
    });
    bounded(Duration::from_secs(10), async {
        while !store
            .inner()
            .snapshot()
            .iter()
            .any(|operation| operation.key().starts_with(&namespace_prefix))
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the round reads the due report while the step's fold is parked");

    store.release();
    bounded(Duration::from_secs(10), steps)
        .await
        .expect("the steps finish")
        .expect("join the steps");
    let report = bounded(Duration::from_secs(10), round)
        .await
        .expect("the round finishes")
        .expect("join the round");
    assert!(report.complete);
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    assert_eq!(
        server.diagnostics(&namespace_id).await.retention_floor_seq,
        seq,
        "the round's advance moves the floor in the same round"
    );
    assert_eq!(
        loonfs_core::test_support::namespace_store(&*store, &namespace_id)
            .load_read_state()
            .await
            .expect("the head")
            .writer_epoch,
        epoch,
        "the jobs run in the session that the steps use, so nothing claims"
    );
    for call in MaintenanceCall::ALL {
        assert_eq!(server.call_failures(call), 0, "{call:?}");
    }
    drop(held);
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_publish_during_a_metadata_step_is_folded_by_the_next_run() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("concurrent-publish");
    let store = Arc::new(BlockingStore::new(
        RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
        OperationSelector::Any,
    ));
    let mut config = scheduler_config(None);
    // The session's metadata step folds the session's tail, so the gate
    // parks the step at the fold's first request.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    held.put_file("/first", b"first").await.expect("publish");
    server
        .clock
        .advance_ms(config.scheduler.maintenance_interval_ms.get());
    store.block_next();
    let steps = tokio::spawn({
        let scheduler = server.scheduler.clone();
        async move { scheduler.run_due_steps().await }
    });
    store.wait_until_blocked().await;
    held.put_file("/second", b"second")
        .await
        .expect("publish during the step");
    store.release();
    steps.await.expect("finish the step");
    store.inner().reset();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert!(
        !store.inner().take().is_empty(),
        "the next run folds the tail that the concurrent publish left"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    // The run after a fold reads the fold's manifest once.
    server.scheduler.run_due_steps().await;
    store.inner().reset();
    server.scheduler.run_due_steps().await;
    assert!(store.inner().take().is_empty());
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn session_steps_share_slots_with_a_parked_round_and_continue_when_a_slot_is_free() {
    for slots in [1, 2] {
        let directory = tempdir().expect("tempdir");
        let parked = namespace_id("a-parked");
        let later = namespace_id("b-later");
        let store = Arc::new(BlockingStore::new(
            RecordingStore::new(
                LocalFsStore::new(directory.path()).expect("store"),
                KeyPredicate::any(),
            ),
            KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&parked)),
            OperationSelector::Any,
        ));
        let mut config = scheduler_config(None);
        config.scheduler.max_concurrent_maintenance =
            std::num::NonZeroUsize::new(slots).expect("a nonzero slot count");
        // The session's metadata step folds the held session's tail, so a
        // run of the session steps sends requests.
        config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
        let server = SchedulerServer::start(store.clone(), &config, 0).await;
        server
            .runtime
            .create_namespace(&parked)
            .await
            .expect("create");
        store.block_next();
        let round = tokio::spawn({
            let scheduler = server.scheduler.clone();
            async move { scheduler.run_round().await }
        });
        store.wait_until_blocked().await;
        server
            .runtime
            .create_namespace(&later)
            .await
            .expect("create after listing");
        let held = server
            .scheduler
            .inner
            .namespaces
            .open(&later)
            .await
            .expect("open");
        held.put_file("/note", b"data").await.expect("publish");
        server
            .clock
            .advance_ms(config.scheduler.maintenance_interval_ms.get());
        store.inner().reset();
        let mut steps = Box::pin(server.scheduler.run_due_steps());
        if slots == 1 {
            assert!(futures::poll!(steps.as_mut()).is_pending());
            assert!(
                store.inner().take().is_empty(),
                "the round holds the only slot"
            );
        } else {
            steps.as_mut().await;
            assert!(
                server.metadata_caught_up(&later).await,
                "a free slot lets the session steps finish while the round waits"
            );
            assert!(!store.inner().take().is_empty());
        }
        assert!(!round.is_finished());
        store.release();
        assert!(round.await.expect("join the round").complete);
        if slots == 1 {
            steps.await;
        }
        server.runtime.shutdown().await.expect("shutdown");
    }
}

/// Checks that index work stays marked on its session when a lifecycle
/// change arrives during a build, and when the build's step is dropped
/// during its put. The session of the first gets another index step. The
/// dropped put ends the session of the second, so its steps close it
/// without a request.
#[tokio::test]
async fn cancelled_index_work_and_a_lifecycle_change_during_a_build_stay_dirty() {
    for cancel in [false, true] {
        let directory = tempdir().expect("tempdir");
        let namespace_id = namespace_id("index-during-steps");
        // The gate holds the manifest that publishes the build's steps.
        let store = Arc::new(BlockingStore::new(
            RecordingStore::new(
                LocalFsStore::new(directory.path()).expect("store"),
                KeyPredicate::any(),
            ),
            KeyPredicate::prefix(loonfs_objectstore::keys::metadata_manifest_prefix(
                &namespace_id,
            )),
            OperationSelector::PutCreateIfAbsent,
        ));
        let config = scheduler_config(Some(loonfs_grep::GramIndexBuildPolicy::default()));
        let server = SchedulerServer::start(store.clone(), &config, 0).await;
        server
            .runtime
            .create_namespace(&namespace_id)
            .await
            .expect("create");
        server.enable_index(&namespace_id).await;
        store.block_next();
        let mut steps = Box::pin(server.scheduler.run_due_steps());
        // The index step reads the store before it publishes, so the steps
        // run until the gate holds the index step's put.
        tokio::select! {
            () = steps.as_mut() => panic!("the steps finished without publishing"),
            () = store.wait_until_blocked() => {}
        }
        if cancel {
            drop(steps);
            store.release();
        } else {
            // The index step publishes through the writer session's engine,
            // so the disable, another publication of that session, waits for
            // the step's put, which the gate releases.
            let ((), ()) = tokio::join!(server.disable_index(&namespace_id), async {
                store.release();
                steps.await;
            });
        }
        assert_eq!(
            with_held(&server.scheduler.inner.namespaces, &namespace_id, |held| {
                held.index_marks != held.host_state.indexed_marks
            }),
            Some(true)
        );
        let end = with_held(&server.scheduler.inner.namespaces, &namespace_id, |held| {
            held.handle.session_status().end().cloned()
        });
        store.inner().reset();
        server.scheduler.run_due_steps().await;
        if cancel {
            assert_eq!(end, Some(Some(loonfs::SessionEnd::OutcomeUnknown)));
            assert!(server.scheduler.inner.namespaces.held_ids().is_empty());
        } else {
            assert_eq!(end, Some(None));
            assert!(
                !store.inner().take().is_empty(),
                "the dirty entry gets another index step"
            );
            server.scheduler.run_due_steps().await;
        }
        assert!(store.inner().take().is_empty());
        server.runtime.shutdown().await.expect("shutdown");
    }
}

#[tokio::test(start_paused = true)]
async fn a_step_parked_in_one_session_does_not_stop_another_sessions_fold_on_the_next_interval() {
    let directory = tempdir().expect("tempdir");
    let parked = namespace_id("a-parked");
    let folded = namespace_id("b-folded");
    let store = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&parked)),
        OperationSelector::Any,
    ));
    let mut config = scheduler_config(None);
    // The session's metadata step folds a session's tail once the manual
    // clock moves, so the gate parks the steps of `parked` at the fold.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    // The runs before the first commit make the step from the store, and
    // that step waits the retry interval, which the manual clock then passes.
    config.scheduler.metadata_retry_interval_ms = std::num::NonZeroU64::MIN;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    server
        .runtime
        .create_namespace(&parked)
        .await
        .expect("create");
    let namespaces = &server.scheduler.inner.namespaces;
    let parked_handle = namespaces.open(&parked).await.expect("open");
    let mut running = server.scheduler.start();
    // The first round starts with the loop. It finishes before the gate is
    // armed, so the gate parks the session steps and not the round.
    loonfs_test_support::clock::bounded(Duration::from_secs(60), async {
        while server.counter("loonfs.maintenance.rounds", &[("result", "ok")]) == 0 {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the first round finishes");
    parked_handle
        .put_file("/note", b"data")
        .await
        .expect("publish");
    store.block_next();
    server
        .clock
        .advance_ms(config.scheduler.maintenance_interval_ms.get());
    loonfs_test_support::clock::bounded(Duration::from_secs(60), store.wait_until_blocked())
        .await
        .expect("the session steps park at the fold of the first session");

    server
        .runtime
        .create_namespace(&folded)
        .await
        .expect("create");
    let folded_handle = namespaces.open(&folded).await.expect("open");
    folded_handle
        .put_file("/note", b"data")
        .await
        .expect("publish");
    server
        .clock
        .advance_ms(config.scheduler.maintenance_interval_ms.get());
    loonfs_test_support::clock::bounded(Duration::from_secs(60), async {
        while server.wal_tail_objects(&folded).await > 0 {
            tokio::time::advance(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("a later run folds the other session's tail while the first session's step is parked");

    store.release();
    server.scheduler.cancel();
    (&mut running.task).await.expect("the scheduler stops");
    drop((parked_handle, folded_handle));
    server.runtime.shutdown().await.expect("shutdown");
}
