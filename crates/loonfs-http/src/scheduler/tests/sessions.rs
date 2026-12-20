//! Metadata retry and close costs for held sessions.

use super::{
    fold_age_ms, held_ids, scheduler_config, seed_unfolded_tail, seed_writer, with_held,
    CollectionReport, SchedulerServer, DAY_MS, LONG_FOLD_AGE_MS, MINUTE_MS,
};
use crate::scheduler::retries::MaintenanceCall;
use crate::scheduler::steps::Run;
use crate::WriterSessions as _;
use loonfs::SharedObjectStore;
use loonfs_grep::GramIndexBuildPolicy;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{namespace_id, writer_id};
use loonfs_test_support::stores::{
    write_keys, BlockingStore, KeyPredicate, MemoryStore, MetadataMapStore, OperationSelector,
    RecordedOperation, RecordingStore,
};
use loonfs_types::ChecksumAlgorithm;
use std::assert_matches;
use std::collections::BTreeSet;
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::tempdir;

/// Checks that the steps of a session that has committed nothing send no
/// store request, that a
/// run of the session steps right after a commit reads the waiting tail from
/// the session's position without a store request, that the step waits for
/// its retry time, and that the run at the fold age folds the tail,
/// after which the session steps cost nothing.
#[tokio::test]
async fn session_steps_fold_tails_at_the_fold_age_from_the_position_and_then_cost_nothing() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("held-tail");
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
    store.reset();
    for _ in 0..100 {
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
    }
    assert!(
        store.take().is_empty(),
        "the position of a session that has committed nothing shows nothing due"
    );
    assert_eq!(held.last_published_seq(), None);
    for index in 0..2 {
        let commit = held
            .put_file(&format!("/note-{index}"), b"data")
            .await
            .expect("publish");
        assert_eq!(held.last_published_seq(), Some(commit.committed_seq));
        store.reset();
        server.scheduler.run_due_steps().await;
        assert!(
            store.take().is_empty(),
            "a run right after a commit reads the waiting tail from the session's position"
        );
        assert!(server.metadata_left_due(&namespace_id));
        let retry_at_ms = || {
            server
                .retry(&namespace_id, MaintenanceCall::Metadata)
                .retry_at_ms
        };
        let first_retry_at_ms = retry_at_ms();
        server
            .run_steps_after(config.scheduler.metadata_retry_interval_ms.get() - 1)
            .await;
        assert_eq!(
            retry_at_ms(),
            first_retry_at_ms,
            "metadata waits for its retry time"
        );
        server.run_steps_after(1).await;
        assert!(
            retry_at_ms() > first_retry_at_ms,
            "unfinished metadata is retried"
        );
        assert!(
            store.take().is_empty(),
            "the retry reads the session's position too"
        );
        assert!(server.wal_tail_objects(&namespace_id).await > 0);
        server
            .run_steps_after(
                fold_age_ms(&config) - config.scheduler.metadata_retry_interval_ms.get(),
            )
            .await;
        assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
        server.scheduler.run_due_steps().await;
        store.reset();
        for _ in 0..20 {
            server
                .run_steps_after(config.scheduler.maintenance_interval_ms.get())
                .await;
        }
        assert!(
            store.take().is_empty(),
            "a session with nothing due costs no requests"
        );
    }
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the session steps leave a quiet session's tail of 3 MiB of inline
/// values, below the fold triggers, until the tail reaches the fold age.
#[tokio::test]
async fn session_steps_leave_a_tail_below_the_fold_triggers_until_its_fold_age() {
    const MIB: usize = 1024 * 1024;
    const VALUE_BYTES: usize = 256 * 1024;
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(None);
    config.runtime.inline_content.inline_content_threshold_bytes = VALUE_BYTES;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("large-fold-trigger");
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
    store.reset();
    for index in 0..3 * MIB / VALUE_BYTES {
        held.put_file(&format!("/value-{index}"), &vec![b'x'; VALUE_BYTES])
            .await
            .expect("publish");
    }
    let content_objects = KeyPredicate::content_blob();
    assert!(
        store
            .take()
            .iter()
            .all(|operation| !content_objects.matches(operation.key())),
        "every value is written inline, so the tail has 3 MiB of inline bytes"
    );
    let tail_objects = server.wal_tail_objects(&namespace_id).await;
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert!(
        server.metadata_left_due(&namespace_id),
        "the tail waits for its fold age"
    );
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        tail_objects,
        "a tail below the fold triggers stays unfolded"
    );
    server.run_steps_after(fold_age_ms(&config)).await;
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a tail of fences alone never comes due by age, and that the
/// session steps fold a tail once its oldest commit reaches the fold age,
/// without another commit, while the tail's newest commit is younger.
#[tokio::test]
async fn a_tail_whose_oldest_commit_reaches_the_fold_age_folds_without_another_commit() {
    let directory = tempdir().expect("tempdir");
    let config = scheduler_config(None);
    let server = SchedulerServer::start(super::local_store(directory.path()), &config, 0).await;
    let namespace_id = namespace_id("oldest-commit");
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
    // The delete claims the namespace, so it writes a fence, and then
    // commits nothing, because the path doesn't exist.
    held.delete_path("/missing")
        .await
        .expect_err("a delete of a missing path");
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 1);
    server.run_steps_after(2 * fold_age_ms(&config)).await;
    assert!(
        server.metadata_caught_up(&namespace_id).await,
        "a tail of fences alone has no fold age"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 1);

    held.put_file("/first", b"data").await.expect("publish");
    let due_at_ms = server.runtime.now_ms() + fold_age_ms(&config);
    server.run_steps_after(10 * MINUTE_MS).await;
    held.put_file("/second", b"data").await.expect("publish");
    let interval_ms = config.scheduler.maintenance_interval_ms.get();
    while server.runtime.now_ms() + interval_ms < due_at_ms {
        server.run_steps_after(interval_ms).await;
    }
    assert!(
        server.wal_tail_objects(&namespace_id).await > 1,
        "the tail waits while its oldest commit is younger than the fold age"
    );
    server
        .run_steps_after(due_at_ms - server.runtime.now_ms())
        .await;
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        0,
        "the step at the oldest commit's fold age folds the tail"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the session steps fold the tail of a writer that commits
/// every 10 minutes, whose newest commit is never 15 minutes old, so that
/// its oldest unfolded commit is never older than the 15-minute fold age.
/// The commits at 0 and 10 minutes fold at 15, the commits at 20 and 30 at
/// 35, and the commits at 40 and 50 at 55.
#[tokio::test]
async fn a_writer_that_commits_every_ten_minutes_still_folds_at_the_fold_age() {
    const COMMITS: u64 = 6;
    let directory = tempdir().expect("tempdir");
    let config = scheduler_config(None);
    assert_eq!(fold_age_ms(&config), 15 * MINUTE_MS);
    let store = super::local_store(directory.path());
    let server = SchedulerServer::start(store, &config, 0).await;
    let namespace_id = namespace_id("ten-minute-writer");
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
    let mut folds = 0;
    for index in 0..COMMITS {
        held.put_file(&format!("/note-{index}"), b"data")
            .await
            .expect("publish");
        for _ in 0..10 {
            let had_tail = server.wal_tail_objects(&namespace_id).await > 0;
            server.run_steps_after(MINUTE_MS).await;
            let diagnostics = server
                .maintenance
                .maintenance()
                .diagnostics(&namespace_id)
                .await
                .expect("namespace diagnostics");
            if let Some(committed_at_ms) = diagnostics.wal_tail_oldest_commit_at_ms {
                assert!(
                    server.runtime.now_ms() - committed_at_ms <= fold_age_ms(&config),
                    "{diagnostics:?}"
                );
            } else if had_tail {
                folds += 1;
            }
        }
    }
    assert_eq!(
        folds, 3,
        "the tail folds once its oldest commit is 15 minutes old"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a scheduled metadata step waits for the fold that the
/// session is running, instead of folding the same tail at the same time.
/// The session's fold is parked at its first content write while the
/// session steps run. Afterward, each content object of the tail has been written once,
/// and no manifest put has failed its precondition.
#[tokio::test]
async fn a_metadata_step_waits_for_the_sessions_fold_instead_of_folding_the_tail_again() {
    // Each file is a put of half the largest inline value and an append of
    // one byte more, so the fold that covers both passes the inline
    // threshold and writes the file to a content object. The bytes don't
    // compress, so the tail reaches the fold trigger of WAL bytes for the
    // session and for the metadata step alike, with the last of these
    // appends.
    const FILE_BYTES: usize = loonfs_types::format::wal::MAX_WAL_INLINE_CONTENT_BYTES;
    const FILES: usize = loonfs_core::limits::FOLD_AT_WAL_BYTES.div_ceil(FILE_BYTES);
    const PUT_BYTES: usize = FILE_BYTES / 2;
    // The memory store responds at once, so a second fold that ran
    // alongside the parked one would write its content before the release.
    let blocking = Arc::new(BlockingStore::new(
        MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::content_blob(),
        OperationSelector::Put,
    ));
    let store = Arc::new(RecordingStore::new(blocking.clone(), KeyPredicate::any()));
    let mut config = scheduler_config(None);
    config.runtime.inline_content.inline_content_threshold_bytes = FILE_BYTES;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("held-folding");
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
    store.reset();
    blocking.block_next();
    for index in 0..FILES {
        let seed = u64::try_from(index).expect("a small index");
        let path = format!("/file-{index}");
        held.put_file(
            &path,
            &loonfs_test_support::bytes::incompressible_bytes(seed, PUT_BYTES),
        )
        .await
        .expect("publish");
        held.append_file(
            &path,
            &loonfs_test_support::bytes::incompressible_bytes(
                seed + FILES as u64,
                FILE_BYTES - PUT_BYTES + 1,
            ),
        )
        .await
        .expect("append");
    }
    // The last append brought the tail to the fold trigger and started the
    // session's fold, which parks at its first content write.
    blocking.wait_until_blocked().await;
    let release = async {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
        blocking.release();
    };
    tokio::join!(
        server.run_steps_after(config.scheduler.maintenance_interval_ms.get()),
        release
    );

    let operations = store.take();
    let content_puts = write_keys(&operations, &KeyPredicate::content_blob());
    assert_eq!(content_puts.len(), FILES, "{content_puts:#?}");
    assert_eq!(
        content_puts.iter().collect::<BTreeSet<_>>().len(),
        FILES,
        "{content_puts:#?}"
    );
    let manifest_puts = write_keys(&operations, &KeyPredicate::manifest(&namespace_id));
    assert_eq!(
        manifest_puts.iter().collect::<BTreeSet<_>>().len(),
        manifest_puts.len(),
        "{manifest_puts:#?}"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    assert!(server.metadata_caught_up(&namespace_id).await);
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a round's jobs fold every tail past the fold age: the tail
/// of a held session and the tail of a namespace without a session.
#[tokio::test]
async fn a_round_folds_every_tail_past_the_fold_age() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let shared: SharedObjectStore = store.clone();
    let (writer, now_ms) = seed_writer(&shared).await;
    let [held_id, unheld] = ["held", "without-a-session"].map(namespace_id);
    seed_unfolded_tail(&writer, &unheld).await;
    writer.shutdown().await.expect("shutdown writer");
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, now_ms + DAY_MS).await;
    let namespaces = &server.scheduler.inner.namespaces;
    server
        .runtime
        .create_namespace(&held_id)
        .await
        .expect("create");
    let held = namespaces.open(&held_id).await.expect("open");
    held.put_file("/note", b"data").await.expect("publish");
    for _ in 0..3 {
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
    }
    assert!(server.wal_tail_objects(&held_id).await > 0);
    server.clock.advance_ms(fold_age_ms(&config));
    assert!(server.scheduler.run_round().await.complete);
    for namespace_id in [&held_id, &unheld] {
        assert_eq!(
            server.wal_tail_objects(namespace_id).await,
            0,
            "the round folds the tail of {namespace_id}"
        );
    }
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn session_steps_leave_unheld_namespaces_for_the_round() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let shared: SharedObjectStore = store.clone();
    let (writer, now_ms) = seed_writer(&shared).await;
    let namespace_id = namespace_id("unheld");
    seed_unfolded_tail(&writer, &namespace_id).await;
    writer.shutdown().await.expect("shutdown writer");
    let server =
        SchedulerServer::start(store.clone(), &scheduler_config(None), now_ms + DAY_MS).await;
    store.reset();
    for _ in 0..100 {
        server.run_steps_after(5_000).await;
    }
    assert!(store.take().is_empty());
    assert!(server.wal_tail_objects(&namespace_id).await > 0);
    let report = server.scheduler.run_round().await;
    assert_eq!(report.namespaces, 1);
    assert!(report.complete);
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
}

/// Checks that a metadata step that published units and left work due runs
/// again at the next interval, and that one that published nothing waits for
/// the retry interval. The first step stops after 16 units and is due again
/// at the next interval. The next step's units are all refused (the store
/// reports no provider timestamp for the outputs), so that step stops after
/// three refused units and waits for the retry interval. The steps after
/// that finish the backlog with no further commit.
#[tokio::test]
async fn session_steps_finish_more_than_sixteen_metadata_units_without_another_publish() {
    let directory = tempdir().expect("tempdir");
    let refused = Arc::new(AtomicBool::new(false));
    let store = Arc::new(RecordingStore::new(
        MetadataMapStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::metadata_segment(),
            {
                let refused = Arc::clone(&refused);
                move |mut metadata| {
                    if refused.load(Ordering::SeqCst) {
                        metadata.last_modified_at_ms = None;
                    }
                    metadata
                }
            },
        ),
        KeyPredicate::any(),
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("held-backlog");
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
    for index in 0..4 * loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get() {
        held.put_file(&format!("/file-{index}"), b"data")
            .await
            .expect("publish");
        server
            .maintenance
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold");
    }
    let manifest_no = || async {
        server
            .maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("diagnostics")
            .current_manifest_no
            .expect("manifest")
            .0
    };
    let before = manifest_no().await;
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(manifest_no().await - before, 16, "16 compaction units");
    assert!(
        !server.metadata_left_due(&namespace_id),
        "a step that published units is due again at once"
    );

    refused.store(true, Ordering::SeqCst);
    let before = manifest_no().await;
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(manifest_no().await, before, "every unit is refused");
    assert_eq!(
        server.counter("loonfs.maintenance.compactions", &[("outcome", "refused")]),
        3,
        "the call ends after three refused units"
    );
    let retry = server.retry(&namespace_id, MaintenanceCall::Metadata);
    assert_eq!(
        (retry.attempts, retry.retry_at_ms),
        (
            0,
            server.scheduler.inner.timer.monotonic_now_ms()
                + config.scheduler.metadata_retry_interval_ms.get()
        ),
        "a step that published nothing, and didn't fail, waits for the retry interval"
    );
    refused.store(false, Ordering::SeqCst);
    store.reset();
    server
        .run_steps_after(config.scheduler.metadata_retry_interval_ms.get() - 1)
        .await;
    assert!(store.take().is_empty(), "the step waits for its retry time");
    let before = manifest_no().await;
    server.run_steps_after(1).await;
    assert!(
        manifest_no().await > before,
        "the step at the retry time publishes units"
    );

    for _ in 0..8 {
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
    }
    let response = server
        .maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .maintain_metadata(&loonfs::MaintenanceCancellation::new())
        .await
        .expect("the metadata call");
    assert_eq!(
        (response.outcome, response.compaction_units),
        (loonfs::MetadataMaintenanceOutcome::CaughtUp, 0),
        "the scheduler's steps finished the backlog"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the session steps never collect: an hour after a commit, a
/// run of an idle open session's steps sends no request, and the next round
/// collects the namespace, listing its WAL, segment and extension prefixes.
#[tokio::test]
async fn session_steps_never_collect_and_the_next_round_collects_an_open_session() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(Some(GramIndexBuildPolicy::default()));
    config.runtime.fold_age_ms = LONG_FOLD_AGE_MS;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("moved");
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
    held.put_file("/note", b"data").await.expect("publish");
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    server.scheduler.run_due_steps().await;
    store.reset();
    // Every hour until the tail is near its fold age.
    for _ in 0..11 {
        server.run_steps_after(60 * MINUTE_MS).await;
        assert!(
            store.take().is_empty(),
            "a run of an idle open session's steps sends no request"
        );
    }
    assert!(server.scheduler.run_round().await.complete);
    let listed: BTreeSet<_> = store
        .take()
        .into_iter()
        .filter(|operation| matches!(operation, RecordedOperation::List { .. }))
        .map(|operation| operation.key().to_owned())
        .collect();
    for prefix in [
        loonfs_objectstore::keys::wal_prefix(&namespace_id),
        loonfs_objectstore::keys::metadata_segment_prefix(&namespace_id),
        loonfs_objectstore::keys::extensions_prefix(&namespace_id),
    ] {
        assert!(
            listed.contains(prefix.as_str()),
            "the round's collection lists {prefix}: {listed:?}"
        );
    }
    drop(held);
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn idle_sessions_close_only_after_the_idle_threshold_and_all_callers_release_them() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(Some(GramIndexBuildPolicy::default()));
    // The first run folds the tail, so nothing is left due.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("idle-close");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let held = namespaces.open(&namespace_id).await.expect("open");
    held.put_file("/first", b"data").await.expect("publish");
    server.enable_index(&namespace_id).await;
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    server.scheduler.run_due_steps().await;
    drop(held);
    let first_epoch = loonfs_core::test_support::namespace_store(&*store, &namespace_id)
        .load_read_anchor(loonfs_core::time::Observation::now(std::sync::Arc::new(
            loonfs_types::StdMonotonicTimer::default(),
        )))
        .await
        .expect("anchor")
        .read_state()
        .writer_epoch;
    store.reset();
    server
        .run_steps_after(
            config.scheduler.idle_session_close_after_ms.get()
                - config.scheduler.maintenance_interval_ms.get(),
        )
        .await;
    assert_eq!(
        held_ids(namespaces).len(),
        1,
        "the threshold must be passed"
    );
    assert!(
        store.take().is_empty(),
        "a session with nothing due costs zero requests"
    );
    let request = namespaces
        .open(&namespace_id)
        .await
        .expect("open resets idle age");
    let clone = request.clone();
    drop(request);
    server.run_steps_after(1).await;
    assert_eq!(held_ids(namespaces).len(), 1);
    assert!(store.take().is_empty());
    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() + 1)
        .await;
    server.scheduler.run_due_steps().await;
    store.reset();
    server.scheduler.run_due_steps().await;
    assert_eq!(
        held_ids(namespaces).len(),
        1,
        "a request clone prevents closing"
    );
    assert!(
        store.take().is_empty(),
        "checking a clone costs zero requests"
    );
    drop(clone);
    server.scheduler.run_due_steps().await;
    assert!(held_ids(namespaces).is_empty());
    assert!(store.take().is_empty(), "closing costs zero requests");
    let reopened = namespaces.open(&namespace_id).await.expect("reopen");
    assert_eq!(reopened.last_published_seq(), None);
    reopened
        .put_file("/after-close", b"data")
        .await
        .expect("publish");
    assert_eq!(
        loonfs_core::test_support::namespace_store(&*store, &namespace_id)
            .load_read_anchor(loonfs_core::time::Observation::now(std::sync::Arc::new(
                loonfs_types::StdMonotonicTimer::default()
            )))
            .await
            .expect("anchor")
            .read_state()
            .writer_epoch
            .0,
        first_epoch.0 + 1
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the session steps leave a session that another writer fenced
/// in the table, without a store request, whether or not a caller has its
/// handle, and that they close the session of a namespace that the session
/// deleted.
#[tokio::test]
async fn session_steps_keep_a_fenced_session_and_close_the_session_of_a_deleted_namespace() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let [fenced, deleted] = ["fenced", "deleted"].map(namespace_id);
    for id in [&fenced, &deleted] {
        server.runtime.create_namespace(id).await.expect("create");
    }
    let other = loonfs::LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("other"))
        .build()
        .await
        .expect("other runtime")
        .with_actor(loonfs_test_support::test_actor());
    let held = namespaces.open(&fenced).await.expect("open");
    held.put_file("/mine", b"data").await.expect("publish");
    other
        .open_namespace(&fenced)
        .await
        .expect("open the other writer's session")
        .put_file("/theirs", b"data")
        .await
        .expect("the other writer takes the namespace");
    let error = held
        .put_file("/refused", b"data")
        .await
        .expect_err("the session is fenced");
    assert_eq!(error.code(), loonfs::ErrorCode::WriterFenced, "{error:?}");
    store.reset();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    drop(held);
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(
        held_ids(namespaces),
        std::slice::from_ref(&fenced),
        "the fenced session stays"
    );
    assert!(
        store.take().is_empty(),
        "the session steps run no step for a fenced session"
    );

    let held = namespaces.open(&deleted).await.expect("open");
    held.delete().await.expect("delete the namespace");
    drop(held);
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(
        held_ids(namespaces),
        std::slice::from_ref(&fenced),
        "the session of a deleted namespace closes"
    );
    assert_eq!(server.call_failures(MaintenanceCall::Metadata), 0);
    other.shutdown().await.expect("shutdown other");
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that commits to namespaces that don't exist, sent through the HTTP
/// API over the scheduler's table, return `namespace_not_found` and leave
/// no session in the table, so the session steps that follow find nothing
/// and send no request.
#[tokio::test]
async fn a_request_for_a_missing_namespace_leaves_no_session_for_the_steps() {
    use tower::ServiceExt as _;
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let state = crate::HttpState::new(
        crate::HttpConfig {
            serves_maintenance: false,
            max_download_bytes: None,
            max_upload_bytes: None,
            max_concurrent_uploads: 1,
            max_concurrent_downloads: 1,
            max_in_flight_requests: None,
            content_token_secret: "test-content-token-secret".into(),
            request_deadline_ms: 60_000,
            auth_policy: crate::AuthPolicy::Open,
        },
        crate::HttpHandles {
            namespaces: Arc::clone(namespaces) as Arc<dyn crate::WriterSessions>,
            direct_transfers: None,
            grep_service: None,
            metrics: crate::HttpMetrics::new(),
            usage_recorder: None,
        },
    );
    let router = crate::router(&state);
    for index in 0..8 {
        let body = r#"{"commit_id":"c","operations":[{"kind":"create_directory","path":"/a"}]}"#;
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(format!("/v0/namespaces/missing-{index}/commits"))
            .header("content-type", "application/json")
            .header("Loonfs-Actor", "test-actor")
            .header(
                loonfs_types::headers::CONTEXT,
                loonfs_types::headers::SERVICE_CONTEXT,
            )
            .body(axum::body::Body::from(body))
            .expect("request");
        let response = router.clone().oneshot(request).await.expect("response");
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
    }
    // Each request's end starts its session's close, which runs in its own
    // task and removes the entry.
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while !held_ids(namespaces).is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the requests leave nothing");
    store.reset();
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert!(store.take().is_empty(), "the steps find no session");
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a session whose namespace another runtime deleted is fenced
/// when its index step finds the deleting runtime's claim, though its
/// position shows no metadata work, so the metadata step doesn't see the
/// deletion. The index step returns `writer_fenced`, as a commit of the
/// session would, and not `namespace_deleted`, because the deletion claimed
/// a higher writer epoch before it published the tombstone. The fenced
/// session then gets no step and stays in the table.
#[tokio::test]
async fn a_session_stays_fenced_after_its_index_step_finds_another_runtimes_deletion() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let config = scheduler_config(Some(GramIndexBuildPolicy::default()));
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("deleted-elsewhere");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    namespaces
        .open(&namespace_id)
        .await
        .expect("open")
        .put_file("/note", b"data")
        .await
        .expect("publish");
    let other = loonfs::LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("other"))
        .build()
        .await
        .expect("other runtime")
        .with_actor(loonfs_test_support::test_actor());
    other
        .open_namespace(&namespace_id)
        .await
        .expect("open the other runtime's session")
        .delete()
        .await
        .expect("delete the namespace");
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    // The index step loads grep's entry from the session's position, whose
    // check finds the deletion, and the writer's load then finds the
    // deleting runtime's claim, so the step is fenced.
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(
        held_ids(namespaces),
        std::slice::from_ref(&namespace_id),
        "the fenced session stays"
    );
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    other.shutdown().await.expect("shutdown other");
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn aborted_uploads_close_without_a_publish_but_an_unfolded_tail_prevents_close() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(None);
    config.scheduler.idle_session_close_after_ms = std::num::NonZeroU64::MIN;
    config.runtime.fold_age_ms = const { std::num::NonZeroU64::new(60_000).unwrap() };
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let aborted = namespace_id("aborted-upload");
    let unfolded = namespace_id("idle-unfolded");
    for id in [&aborted, &unfolded] {
        server.runtime.create_namespace(id).await.expect("create");
    }
    let handle = namespaces.open(&aborted).await.expect("open");
    let upload = handle.create_upload().await.expect("upload");
    handle.abort_upload(&upload.upload_id).await.expect("abort");
    assert_eq!(handle.last_published_seq(), None);
    drop(handle);
    store.reset();
    server.run_steps_after(1).await;
    assert_eq!(held_ids(namespaces).len(), 1);
    assert!(store.take().is_empty());
    server.run_steps_after(1).await;
    assert!(held_ids(namespaces).is_empty());
    assert!(
        store.take().is_empty(),
        "an aborted upload closes without requests"
    );
    let handle = namespaces.open(&unfolded).await.expect("open");
    handle.put_file("/note", b"data").await.expect("publish");
    drop(handle);
    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(
        held_ids(namespaces).len(),
        1,
        "unfinished metadata prevents close"
    );
    assert!(!store.take().is_empty());
    assert!(server.wal_tail_objects(&unfolded).await > 0);
    store.reset();
    server
        .run_steps_after(fold_age_ms(&config) - config.scheduler.maintenance_interval_ms.get() - 1)
        .await;
    assert!(
        store.take().is_empty(),
        "a waiting tail needs no read before its age passes"
    );
    server.run_steps_after(1).await;
    assert!(
        held_ids(namespaces).is_empty(),
        "the run that folds the tail finds nothing else due and closes the session"
    );
    assert_eq!(server.wal_tail_objects(&unfolded).await, 0);
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a session whose own fold and compaction caught its metadata
/// up leaves the session steps nothing to do, so they cost no requests.
#[tokio::test]
async fn a_session_that_maintained_itself_leaves_the_session_steps_nothing_to_do() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let clock = Arc::new(loonfs_test_support::clock::ManualClock::new(0));
    let runtime = loonfs::LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("self-maintenance"))
        .wall_clock(clock.clone())
        .monotonic_timer(clock.clone())
        .session_fold_at_wal_objects(NonZeroU64::MIN)
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = namespace_id("self-maintained");
    runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let held = runtime.open_namespace(&namespace_id).await.expect("open");
    held.put_file("/note", b"data").await.expect("publish");
    runtime.drain().await.expect("self-maintenance finishes");
    let recorder = loonfs::metrics::DefaultMetricsRecorder::new();
    let namespaces = Arc::new(crate::Namespaces::new(runtime.clone(), None));
    namespaces.open(&namespace_id).await.expect("hold");
    let scheduler = super::Scheduler::new(scheduler_config(None).scheduler, namespaces, &recorder);
    store.reset();
    for _ in 0..100 {
        clock.advance_ms(5_000);
        scheduler.run_due_steps().await;
    }
    assert!(
        store.take().is_empty(),
        "self-maintenance leaves no work for the host"
    );
    runtime.shutdown().await.expect("shutdown");
}

/// Checks that the session steps read the runtime's paused timer, so a held session's
/// tail folds when that timer says its oldest commit reaches the fold age, and the
/// session closes exactly when that timer says the session is idle.
#[tokio::test]
async fn session_steps_see_a_session_as_idle_exactly_when_the_runtime_timer_does() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(None);
    config.runtime.fold_age_ms = const { std::num::NonZeroU64::new(60_000).unwrap() };
    // The runtime's timer starts a day ahead of the system timer, so a host
    // that read a second timer would disagree with it.
    let server = SchedulerServer::start(store.clone(), &config, DAY_MS).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("one-host-clock");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let handle = namespaces.open(&namespace_id).await.expect("open");
    handle.put_file("/note", b"data").await.expect("publish");
    drop(handle);

    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert!(server.wal_tail_objects(&namespace_id).await > 0);
    store.reset();
    server
        .run_steps_after(fold_age_ms(&config) - config.scheduler.maintenance_interval_ms.get() - 1)
        .await;
    assert!(
        store.take().is_empty(),
        "the tail is younger than the fold age on the runtime's timer"
    );
    server.run_steps_after(1).await;
    assert_eq!(
        server.wal_tail_objects(&namespace_id).await,
        0,
        "the tail folds once its oldest commit reaches the fold age"
    );

    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() - fold_age_ms(&config))
        .await;
    assert_eq!(
        held_ids(namespaces).len(),
        1,
        "the session is not idle yet on the runtime's timer"
    );
    server.run_steps_after(1).await;
    assert!(
        held_ids(namespaces).is_empty(),
        "the session closes once it is idle"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the close reads what a run found against the session's
/// current seq: an idle session whose metadata the run found caught up stays
/// open when it has published since the run began, and closes when it hasn't.
/// A run that found the namespace gone closes the session whatever its seq.
#[tokio::test]
async fn a_publish_since_the_run_began_keeps_an_idle_session_open() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store, &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("published-since");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let handle = namespaces.open(&namespace_id).await.expect("open");
    let began = handle.last_published_seq();
    handle.put_file("/note", b"data").await.expect("publish");
    let published = handle.last_published_seq();
    drop(handle);
    server
        .clock
        .advance_ms(config.scheduler.idle_session_close_after_ms.get() + 1);
    let close_due = |seq, namespace_gone| {
        let run = Run {
            seq,
            metadata_settled: true,
            namespace_gone,
        };
        with_held(namespaces, &namespace_id, |held| {
            server.scheduler.close_due(held, run)
        })
        .expect("a held session")
    };
    assert!(!close_due(began, false), "the session published since");
    assert!(close_due(published, false));
    assert!(close_due(began, true), "the namespace is gone");
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that the scheduler of a host whose rounds neither collect nor send
/// jobs, with `makes_collection_pass = false` and `sends_jobs = false`,
/// closes a session that ends early without a store request, folds an open
/// session's tail as its writer before the session passes
/// `idle_session_close_after_ms`, and that its round lists nothing.
#[tokio::test]
async fn a_scheduler_without_rounds_closes_idle_and_ended_sessions_without_store_requests() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(None);
    config.scheduler.makes_collection_pass = false;
    config.scheduler.sends_jobs = false;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;

    let idle_ns = namespace_id("unmaintained-idle");
    let ended_ns = namespace_id("unmaintained-ended");
    for ns in [&idle_ns, &ended_ns] {
        server
            .runtime
            .create_namespace(ns)
            .await
            .expect("create namespace");
        let handle = namespaces.open(ns).await.expect("open session");
        handle
            .put_file("/a.txt", b"hello")
            .await
            .expect("write file");
        if ns == &ended_ns {
            handle.close().await;
        }
    }
    store.take();

    // An ended session closes at the first run after its open, and an open
    // session stays until past `idle_session_close_after_ms`.
    server.run_steps_after(1).await;
    assert_eq!(held_ids(namespaces), vec![idle_ns.clone()]);
    assert!(
        store.take().is_empty(),
        "closing an ended session makes no store request"
    );

    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() - 1)
        .await;
    assert_eq!(held_ids(namespaces), vec![idle_ns.clone()]);

    server.run_steps_after(1).await;
    assert!(
        held_ids(namespaces).is_empty(),
        "an idle session closes once past `idle_session_close_after_ms`"
    );
    assert!(
        !store
            .take()
            .iter()
            .any(|operation| matches!(operation, RecordedOperation::List { .. })),
        "the session's own fold at the fold age lists nothing"
    );
    assert_eq!(
        server.wal_tail_objects(&idle_ns).await,
        0,
        "the idle session folds its own tail before it closes"
    );
    assert_eq!(
        server.wal_tail_objects(&ended_ns).await,
        0,
        "the caller's close folded the ended session's tail"
    );
    store.take();
    assert_eq!(
        server.scheduler.run_round().await,
        CollectionReport {
            namespaces: 0,
            pools: 0,
            listed_bytes: 0,
            complete: false,
            next_reclamation_at_ms: None,
        }
    );
    assert!(
        store.take().is_empty(),
        "a round without either half lists nothing"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a step's handle on a held session that the table closes
/// while the step runs can't publish or claim: its metadata call returns
/// `writer_session_closed`, and the session that the next open starts is
/// the namespace's only publisher, which the old handle doesn't fence.
#[tokio::test]
async fn a_steps_handle_on_a_session_that_the_table_closed_publishes_nothing() {
    let directory = tempdir().expect("tempdir");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store, &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("closed-mid-step");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    namespaces
        .open(&namespace_id)
        .await
        .expect("open")
        .put_file("/a", b"a")
        .await
        .expect("publish");
    // The handle that the session steps take for a held namespace's steps.
    let steps_handle =
        crate::scheduler::lock(&namespaces.entry(&namespace_id).expect("the held namespace"))
            .handle
            .clone();
    assert_matches!(
        namespaces
            .close(&namespace_id)
            .await
            .expect("the table closes the session"),
        Some(_)
    );
    let error = steps_handle
        .maintain_metadata(&loonfs::MaintenanceCancellation::new())
        .await
        .expect_err("the closed session's handle");
    assert_eq!(error.code(), loonfs::ErrorCode::WriterSessionClosed);

    let reopened = namespaces.open(&namespace_id).await.expect("a new session");
    reopened
        .put_file("/b", b"b")
        .await
        .expect("the new session commits");
    let error = steps_handle
        .fold_wal()
        .await
        .expect_err("the old handle stays closed");
    assert_eq!(error.code(), loonfs::ErrorCode::WriterSessionClosed);
    reopened
        .put_file("/c", b"c")
        .await
        .expect("nothing fenced the new session");
    drop(reopened);
    drop(steps_handle);
    server.runtime.shutdown().await.expect("shutdown");
}

/// Returns the writer epoch of the newest manifest of `namespace_id`.
async fn writer_epoch(store: &SharedObjectStore, namespace_id: &loonfs::NamespaceId) -> u64 {
    loonfs_core::test_support::namespace_store(store.as_ref(), namespace_id)
        .load_read_anchor(loonfs_core::time::Observation::now(Arc::new(
            loonfs_types::StdMonotonicTimer::default(),
        )))
        .await
        .expect("anchor")
        .read_state()
        .writer_epoch
        .0
}

/// Checks that a close whose caller is dropped after its close began
/// still ends the session and removes the table's entry, so the session
/// steps that follow find nothing to close and record no failed call.
#[tokio::test]
async fn a_close_whose_caller_is_dropped_still_removes_the_entry() {
    let blocking = Arc::new(BlockingStore::new(
        MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::family(loonfs_objectstore::layout::DurableObjectFamily::WalObject),
        OperationSelector::PutCreateIfAbsent,
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(blocking.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("dropped-close");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let held = namespaces.open(&namespace_id).await.expect("open");
    held.put_file("/a", b"a").await.expect("commit");
    blocking.block_next();
    let admitted = tokio::spawn({
        let held = held.clone();
        async move { held.put_file("/b", b"b").await }
    });
    blocking.wait_until_blocked().await;
    let mut closing = Box::pin(namespaces.close(&namespace_id));
    assert!(futures::poll!(closing.as_mut()).is_pending());
    drop(closing);
    drop(held);

    blocking.release();
    admitted
        .await
        .expect("join the admitted commit")
        .expect("the drain publishes the admitted commit");
    loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while !held_ids(namespaces).is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the close removes the entry without a caller");
    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() + 1)
        .await;
    for call in ["close", "metadata"] {
        assert_eq!(
            server.counter("loonfs.maintenance.call_failures", &[("call", call)]),
            0,
            "failed `{call}` calls"
        );
    }
    server.runtime.shutdown().await.expect("shutdown");
}

/// Pins what a server's round does after the server closed a namespace:
/// the close folded the tail, so a round finds no fold due, even after
/// the fold age has passed since the last commit, and claims nothing. A
/// round still claims a namespace that has work due.
#[tokio::test]
async fn a_round_after_a_close_finds_no_fold_due_and_claims_nothing() {
    let store: SharedObjectStore = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, DAY_MS).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("swept-after-close");
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    namespaces
        .open(&namespace_id)
        .await
        .expect("open")
        .put_file("/a", b"a")
        .await
        .expect("commit");
    let report = namespaces
        .close(&namespace_id)
        .await
        .expect("close")
        .expect("an open session");
    assert!(
        report.closed.is_some_and(|closed| closed.tail_folded),
        "{report:?}"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 0);
    let epoch_at_close = writer_epoch(&store, &namespace_id).await;

    server.clock.advance_ms(fold_age_ms(&config));
    assert!(server.scheduler.run_round().await.complete);
    assert_eq!(
        writer_epoch(&store, &namespace_id).await,
        epoch_at_close,
        "a round after the fold age claims nothing"
    );
    assert!(
        held_ids(namespaces).is_empty(),
        "the round opened no session"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that an idle session whose metadata step keeps failing closes in
/// the run whose failure brings the step's backoff to its cap, and that the
/// close makes one fold attempt of its own beside the step's. Both fail at
/// the manifest put, so the tail stays unfolded for the next round.
#[tokio::test]
async fn an_idle_close_at_the_metadata_backoff_cap_makes_one_fold_attempt() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id("capped-fold");
    let store = Arc::new(loonfs_test_support::stores::FailStore::new(
        LocalFsStore::new(directory.path()).expect("local store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
        loonfs_test_support::stores::InjectedError::PermissionDenied(
            "expired credentials".to_owned(),
        ),
    ));
    let config = scheduler_config(None);
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    server
        .runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create the namespace");
    namespaces
        .open(&namespace_id)
        .await
        .expect("open")
        .put_file("/tail.txt", b"unfolded")
        .await
        .expect("commit");
    store.fail_all();

    server.run_steps_after(fold_age_ms(&config) + 1).await;
    assert_eq!(
        server.counter(
            "loonfs.maintenance.call_failures",
            &[("call", MaintenanceCall::Metadata.as_str())]
        ),
        1,
        "the metadata step's fold fails"
    );
    let mut runs = 0;
    let attempts_in_last_run = loop {
        assert!(
            runs < 32,
            "the session closes once the backoff reaches its cap"
        );
        runs += 1;
        let before = store.attempts();
        server
            .run_steps_after(crate::scheduler::MAX_STEP_BACKOFF_MS)
            .await;
        if held_ids(namespaces).is_empty() {
            break store.attempts() - before;
        }
        assert_eq!(store.attempts() - before, 1, "the step's fold alone");
    };
    assert_eq!(
        attempts_in_last_run, 2,
        "the step's fold and the close's one fold attempt"
    );
    assert_eq!(server.wal_tail_objects(&namespace_id).await, 2);
    server.runtime.shutdown().await.expect("shutdown");
}
