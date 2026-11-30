//! Index lifecycle changes and unfinished index work on held entries.

use super::{
    fold_age_ms, held_ids, scheduler_config, seed_writer, with_held, SchedulerServer,
    LONG_FOLD_AGE_MS,
};
use crate::scheduler::retries::MaintenanceCall;
use crate::WriterSessions as _;
use loonfs::{CommitSeq, SharedObjectStore};
use loonfs_grep::entry::GrepIndexStatus;
use loonfs_grep::GrepWorkerConfig;
use loonfs_objectstore::layout::DurableObjectFamily;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, MetadataMapStore, OperationSelector, RecordingStore,
};
use loonfs_test_support::test_actor;
use std::assert_matches;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tempfile::tempdir;

#[tokio::test]
async fn session_steps_index_publishes_and_lifecycle_changes_then_cost_nothing() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(Some(GrepWorkerConfig::default()));
    config.runtime.fold_age_ms = LONG_FOLD_AGE_MS;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("index-changes");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    for index in 0..2 {
        let commit = held
            .put_file(&format!("/note-{index}"), b"needle", &test_actor())
            .await
            .expect("publish");
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
        server.scheduler.run_due_steps().await;
        store.reset();
        for _ in 0..20 {
            server.scheduler.run_due_steps().await;
        }
        assert!(
            store.take().is_empty(),
            "an idle held session costs no store request"
        );
        server.enable_index(&namespace_id).await;
        server.scheduler.run_due_steps().await;
        assert_eq!(
            server
                .grep_status(&namespace_id)
                .await
                .active_watermark()
                .expect("active")
                .built_through_seq(),
            commit.committed_seq
        );
        // The first build publishes a manifest, and the session's position
        // moves onto it and the manifest is cached, so the next
        // metadata step sends no request. Enabling the active index again
        // publishes nothing.
        store.reset();
        server.scheduler.run_due_steps().await;
        let after = store.take();
        assert!(after.is_empty(), "{after:#?}");
        server.scheduler.run_due_steps().await;
        assert!(store.take().is_empty(), "the lifecycle change is finished");
    }
    server.disable_index(&namespace_id).await;
    store.reset();
    server.scheduler.run_due_steps().await;
    assert!(!store.take().is_empty(), "disabling marks the entry dirty");
    server.scheduler.run_due_steps().await;
    assert!(
        store.take().is_empty(),
        "a disabled index costs no further requests"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn enabling_an_empty_namespace_holds_it_and_session_steps_build_without_a_commit() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let server = SchedulerServer::start(
        store.clone(),
        &scheduler_config(Some(GrepWorkerConfig::default())),
        0,
    )
    .await;
    let held_id = namespace_id("empty-held");
    let unheld_id = namespace_id("empty-unheld");
    for id in [&held_id, &unheld_id] {
        server
            .runtime
            .create_namespace(id, &test_actor())
            .await
            .expect("create");
    }
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&held_id)
        .await
        .expect("open");
    store.reset();
    server.scheduler.run_due_steps().await;
    assert!(
        store.take().is_empty(),
        "no commit or lifecycle change costs no requests"
    );
    for id in [&held_id, &unheld_id] {
        server.enable_index(id).await;
    }
    server.scheduler.run_due_steps().await;
    for id in [&held_id, &unheld_id] {
        assert_eq!(
            server
                .grep_status(id)
                .await
                .active_watermark()
                .expect("active")
                .built_through_seq(),
            CommitSeq(0)
        );
    }
    assert_eq!(held.last_published_seq(), None);
    store.reset();
    for _ in 0..20 {
        server.scheduler.run_due_steps().await;
    }
    assert!(
        store.take().is_empty(),
        "finished lifecycle changes cost no requests"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that, when the runtime's writer sessions don't build, the steps of
/// an open session whose index has work build nothing and send no request.
#[tokio::test]
async fn session_steps_that_dont_build_leave_the_index_backfilling() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(Some(GrepWorkerConfig::default()));
    config.runtime.fold_age_ms = LONG_FOLD_AGE_MS;
    config.runtime.writer_builds = false;
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("built-elsewhere");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    held.put_file("/note", b"needle", &test_actor())
        .await
        .expect("publish");
    server.enable_index(&namespace_id).await;
    store.reset();
    for _ in 0..3 {
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
    }
    let requests = store.take();
    assert!(requests.is_empty(), "{requests:#?}");
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Backfilling { .. }
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a session that receives a commit at every maintenance
/// interval gets its index step at every interval and stays open, because each commit opens the session
/// again, and that the session closes once the commits stop and its tail
/// is folded.
#[tokio::test]
async fn a_session_written_at_every_interval_is_indexed_at_every_interval_and_stays_open() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let mut config = scheduler_config(Some(GrepWorkerConfig::default()));
    // Two intervals without an open would make the session idle.
    config.scheduler.idle_session_close_after_ms = config
        .scheduler
        .maintenance_interval_ms
        .saturating_mul(const { std::num::NonZeroU64::new(2).unwrap() });
    let server = SchedulerServer::start(store, &config, 0).await;
    let namespaces = &server.scheduler.inner.namespaces;
    let namespace_id = namespace_id("steady");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    server.enable_index(&namespace_id).await;
    for index in 0..12 {
        // Each commit opens the session and drops its handle, as an HTTP
        // request does.
        let commit = namespaces
            .open(&namespace_id)
            .await
            .expect("open")
            .put_file(&format!("/note-{index}"), b"needle", &test_actor())
            .await
            .expect("publish");
        server
            .run_steps_after(config.scheduler.maintenance_interval_ms.get())
            .await;
        assert_eq!(
            server
                .grep_status(&namespace_id)
                .await
                .active_watermark()
                .expect("active")
                .built_through_seq(),
            commit.committed_seq,
            "run {index} indexes the commit before it"
        );
        assert_eq!(
            held_ids(namespaces),
            std::slice::from_ref(&namespace_id),
            "run {index} leaves the session open"
        );
    }
    server.run_steps_after(fold_age_ms(&config)).await;
    assert!(
        held_ids(namespaces).is_empty(),
        "once the commits stop, the run that folds the tail at its fold age closes the session"
    );
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn session_steps_finish_a_backfill_without_a_local_commit_before_closing() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let shared: SharedObjectStore = store.clone();
    let (writer, now_ms) = seed_writer(&shared).await;
    let namespace_id = namespace_id("pending-backfill");
    writer
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let session = writer.open_namespace(&namespace_id).expect("open");
    let files = super::super::MAX_GREP_STEPS_PER_INDEX_STEP + 4;
    for index in 0..files {
        session
            .put_file(&format!("/file-{index}"), b"needle", &test_actor())
            .await
            .expect("publish");
    }
    writer.shutdown().await.expect("stop writer");
    let config = scheduler_config(Some(GrepWorkerConfig {
        max_files_per_step: 1,
        ..GrepWorkerConfig::default()
    }));
    let server = SchedulerServer::start(store.clone(), &config, now_ms).await;
    server.enable_index(&namespace_id).await;
    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() + 1)
        .await;
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Backfilling { .. }
    );
    assert_eq!(held_ids(&server.scheduler.inner.namespaces).len(), 1);
    store.reset();
    server.scheduler.run_due_steps().await;
    assert!(
        !store.take().is_empty(),
        "unfinished backfill stays selected without a commit"
    );
    assert_eq!(
        server
            .grep_status(&namespace_id)
            .await
            .active_watermark()
            .expect("active")
            .built_through_seq(),
        CommitSeq(u64::try_from(files).expect("count"))
    );
    assert!(
        !server
            .grep_worker
            .as_ref()
            .expect("worker")
            .get_grep_index(&namespace_id)
            .await
            .expect("status")
            .reorganize_pending,
        "the index steps reorganized each full delta level before the next build step"
    );
    assert_eq!(
        with_held(&server.scheduler.inner.namespaces, &namespace_id, |held| {
            held.handle.last_published_seq()
        }),
        Some(None)
    );
    store.reset();
    server.scheduler.run_due_steps().await;
    assert!(store.take().is_empty(), "closing costs no store requests");
    assert!(held_ids(&server.scheduler.inner.namespaces).is_empty());
    server.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn pending_reorganization_keeps_an_idle_session_open() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let mut config = scheduler_config(Some(GrepWorkerConfig {
        max_files_per_step: 1,
        ..GrepWorkerConfig::default()
    }));
    // The first run folds the tail, so only the index step is left due.
    config.runtime.fold_age_ms = std::num::NonZeroU64::MIN;
    let mut server = SchedulerServer::start(store.clone(), &config, 0).await;
    let policy = &mut Arc::get_mut(&mut server.scheduler.inner)
        .expect("one owner")
        .grep
        .as_mut()
        .expect("grep")
        .policy;
    policy.max_delta_runs = NonZeroUsize::new(2).expect("positive");
    policy.max_decoded_input_rows_per_step = NonZeroUsize::new(1).expect("positive");
    let namespace_id = namespace_id("pending-reorganization");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    // Each file has about 40 grams, so the reorganization of the two
    // files' runs, one row at a time, takes more grep steps than one index step runs.
    for index in 0..2 {
        held.put_file(
            &format!("/file-{index}"),
            b"the quick brown fox jumps over the lazy dog",
            &test_actor(),
        )
        .await
        .expect("publish");
    }
    server.enable_index(&namespace_id).await;
    drop(held);
    server
        .run_steps_after(config.scheduler.idle_session_close_after_ms.get() + 1)
        .await;
    server.scheduler.run_due_steps().await;
    let worker = server.grep_worker.as_ref().expect("worker");
    assert!(
        worker
            .get_grep_index(&namespace_id)
            .await
            .expect("status")
            .reorganize_pending
    );
    let mut pending = true;
    for _ in 0..32 {
        store.reset();
        server.scheduler.run_due_steps().await;
        assert!(
            !store.take().is_empty(),
            "unfinished reorganization stays selected"
        );
        assert_eq!(held_ids(&server.scheduler.inner.namespaces).len(), 1);
        pending = worker
            .get_grep_index(&namespace_id)
            .await
            .expect("status")
            .reorganize_pending;
        if !pending {
            break;
        }
    }
    assert!(!pending);
    // The index step that finished the reorganization goes on to a build
    // step that finds nothing left, unless the index step's bound stopped
    // it first, and then the next index step does.
    for _ in 0..2 {
        store.reset();
        server.scheduler.run_due_steps().await;
        if held_ids(&server.scheduler.inner.namespaces).is_empty() {
            break;
        }
    }
    assert!(
        store.take().is_empty(),
        "a finished session closes without requests"
    );
    assert!(held_ids(&server.scheduler.inner.namespaces).is_empty());
    server.runtime.shutdown().await.expect("shutdown");
}

/// A store over the local store in `directory` that reports grep's segments
/// without a modification time while `undated` is set, and records the
/// requests on them.
fn undated_segments(
    directory: &std::path::Path,
    undated: &Arc<AtomicBool>,
) -> Arc<RecordingStore<MetadataMapStore<LocalFsStore>>> {
    let undated = Arc::clone(undated);
    Arc::new(RecordingStore::new(
        MetadataMapStore::new(
            LocalFsStore::new(directory).expect("store"),
            KeyPredicate::family(DurableObjectFamily::ExtensionSegment),
            move |mut metadata| {
                if undated.load(Ordering::SeqCst) {
                    metadata.last_modified_at_ms = None;
                }
                metadata
            },
        ),
        KeyPredicate::family(DurableObjectFamily::ExtensionSegment),
    ))
}

/// Checks that an index step whose publication is refused for a reason that
/// repeats (here a segment whose HEAD returns no modification time) counts
/// one failed `grep_index` call, and that the steps after it build again
/// only when the step's doubling failure backoff ends. Once the segments are
/// dated, the step after the backoff builds and publishes.
#[tokio::test]
async fn an_index_publication_refused_for_an_undated_segment_fails_the_step() {
    let directory = tempdir().expect("tempdir");
    let undated = Arc::new(AtomicBool::new(false));
    let store = undated_segments(directory.path(), &undated);
    let config = scheduler_config(Some(GrepWorkerConfig::default()));
    let server = SchedulerServer::start(store.clone(), &config, 0).await;
    let namespace_id = namespace_id("undated-index");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    held.put_file("/note", b"needle", &test_actor())
        .await
        .expect("commit");
    undated.store(true, Ordering::SeqCst);
    server.enable_index(&namespace_id).await;
    server.scheduler.run_due_steps().await;
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 1);
    assert!(store.counts().puts > 0, "the step wrote its segments");
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Backfilling { .. }
    );

    // The first failure's backoff is one interval and doubles with each
    // failure in a row, so the steps build at intervals 1 and 3 and not at
    // interval 2, where a step that counted the refusal as a success would
    // build again.
    let interval_ms = config.scheduler.maintenance_interval_ms.get();
    for (failures, builds) in [(2, true), (2, false), (3, true)] {
        store.reset();
        server.run_steps_after(interval_ms).await;
        assert_eq!(
            store.counts().puts > 0,
            builds,
            "a build after {failures} failures"
        );
        assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), failures);
    }

    undated.store(false, Ordering::SeqCst);
    server.run_steps_after(4 * interval_ms).await;
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 3);
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Active { .. }
    );
    server.runtime.shutdown().await.expect("shutdown");
}

/// Checks that an index step whose publication is refused because the
/// session disabled and enabled the index again while the step wrote its
/// segments counts no failure, and that the next interval's step builds the
/// new entry.
#[tokio::test]
async fn an_index_publication_refused_for_inputs_gone_counts_no_failure() {
    let directory = tempdir().expect("tempdir");
    let gate = Arc::new(BlockingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::family(DurableObjectFamily::ExtensionSegment),
        OperationSelector::Put,
    ));
    let config = scheduler_config(Some(GrepWorkerConfig::default()));
    let server = SchedulerServer::start(gate.clone(), &config, 0).await;
    let namespace_id = namespace_id("replaced-index");
    server
        .runtime
        .create_namespace(&namespace_id, &test_actor())
        .await
        .expect("create");
    let held = server
        .scheduler
        .inner
        .namespaces
        .open(&namespace_id)
        .await
        .expect("open");
    held.put_file("/note", b"needle", &test_actor())
        .await
        .expect("commit");
    server.enable_index(&namespace_id).await;
    gate.block_next();
    tokio::join!(server.scheduler.run_due_steps(), async {
        gate.wait_until_blocked().await;
        server.disable_index(&namespace_id).await;
        server.enable_index(&namespace_id).await;
        gate.release();
    });
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 0);

    server
        .run_steps_after(config.scheduler.maintenance_interval_ms.get())
        .await;
    assert_eq!(server.call_failures(MaintenanceCall::GrepIndex), 0);
    assert_matches!(
        server.grep_status(&namespace_id).await,
        GrepIndexStatus::Active { .. }
    );
    server.runtime.shutdown().await.expect("shutdown");
}
