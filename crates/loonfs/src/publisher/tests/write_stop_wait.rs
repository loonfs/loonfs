//! A new commit at the write stop waits in its session's queue for the
//! session's fold, for at most the write-stop wait.

use super::*;
use loonfs_test_support::clock::ManualClock;

/// The inline bytes of each waiting commit, which fill a WAL object's inline
/// budget, so that each commit publishes in a WAL object of its own.
const BODY_BYTES: usize = 1000;

/// A writer that records metrics, over a store that parks the next fold of
/// its namespace at the fold's manifest put once the test arms it.
struct Fixture {
    _directory: tempfile::TempDir,
    store: Arc<BlockingStore<LocalFsStore>>,
    recorder: Arc<DefaultMetricsRecorder>,
    writer: crate::LoonFs<crate::Writable>,
    namespace: crate::Namespace<crate::Writable>,
}

/// Creates a fixture with a writer built by `configure`, with its namespace
/// created and opened.
async fn fixture(
    configure: impl FnOnce(
        crate::LoonFsBuilder<crate::Writable>,
    ) -> crate::LoonFsBuilder<crate::Writable>,
) -> Fixture {
    seeded_fixture(configure, None).await
}

/// Creates a fixture whose namespace's tail is at the write stop before
/// the open: [`start_commit_at_the_write_stop`] starts a commit there.
async fn fixture_at_the_write_stop(
    configure: impl FnOnce(
        crate::LoonFsBuilder<crate::Writable>,
    ) -> crate::LoonFsBuilder<crate::Writable>,
) -> Fixture {
    seeded_fixture(configure, Some(MAX_UNFOLDED_WAL_OBJECTS)).await
}

/// Creates a fixture with a writer built by `configure`, with its namespace
/// created, its tail seeded to `seeded_objects` WAL objects from another
/// writer when that is given, and the namespace opened. The open's claim
/// appends the session's fence to the tail, one more WAL object.
async fn seeded_fixture(
    configure: impl FnOnce(
        crate::LoonFsBuilder<crate::Writable>,
    ) -> crate::LoonFsBuilder<crate::Writable>,
    seeded_objects: Option<u64>,
) -> Fixture {
    let prefix = metadata_manifest_prefix(&namespace_id());
    seeded_fixture_parking(configure, seeded_objects, move |operation| {
        operation.key().starts_with(&prefix) && is_fold(operation)
    })
    .await
}

fn namespace_id() -> NamespaceId {
    NamespaceId::parse("stopped").expect("valid namespace id")
}

/// Creates a fixture as [`seeded_fixture`] does, over a store that parks the
/// next operation that `parks` matches once the test arms it.
async fn seeded_fixture_parking(
    configure: impl FnOnce(
        crate::LoonFsBuilder<crate::Writable>,
    ) -> crate::LoonFsBuilder<crate::Writable>,
    seeded_objects: Option<u64>,
    parks: impl Fn(&OperationContext<'_>) -> bool + Send + Sync + 'static,
) -> Fixture {
    let directory = tempdir().expect("tempdir");
    let namespace_id = namespace_id();
    let store = Arc::new(BlockingStore::matching(
        LocalFsStore::new(directory.path()).expect("store"),
        parks,
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let builder = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .metrics_recorder(recorder.clone());
    let writer = configure(builder)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    if let Some(objects) = seeded_objects {
        seed_wal_tail(store.inner(), &namespace_id, objects).await;
    }
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    Fixture {
        _directory: directory,
        store,
        recorder,
        writer,
        namespace,
    }
}

/// Creates a publication policy whose write-stop wait ends in half a second.
fn short_write_stop_wait() -> crate::PublicationPolicy {
    crate::PublicationPolicy {
        write_stop_wait_budget_ms: 500,
        ..crate::PublicationPolicy::default()
    }
}

/// The write-stop wait of a writer whose clock the test moves.
///
/// The worker sleeps this long before the wait expires, so the test moves
/// the clock past the wait well before then.
const MANUAL_WRITE_STOP_WAIT_BUDGET_MS: u64 = 2_000;

/// Creates a fixture whose writer reads `clock`, with a write-stop wait of
/// [`MANUAL_WRITE_STOP_WAIT_BUDGET_MS`], and whose tail is seeded to
/// `seeded_objects` WAL objects before the open (see [`seeded_fixture`]).
async fn fixture_with_clock(clock: &Arc<ManualClock>, seeded_objects: u64) -> Fixture {
    let clock = Arc::clone(clock);
    seeded_fixture(
        |builder| {
            builder.monotonic_timer(clock).config(crate::RuntimeConfig {
                min_publish_interval_ms: 0,
                publication: crate::PublicationPolicy {
                    write_stop_wait_budget_ms: MANUAL_WRITE_STOP_WAIT_BUDGET_MS,
                    ..crate::PublicationPolicy::default()
                },
                ..crate::RuntimeConfig::default()
            })
        },
        Some(seeded_objects),
    )
    .await
}

fn spawn_commit(
    namespace: &crate::Namespace<crate::Writable>,
    candidate: CommitCandidate,
) -> JoinHandle<crate::Result<Commit>> {
    let namespace = namespace.clone();
    tokio::spawn(async move { namespace.commit_candidate(candidate).await })
}

/// Yields until `ready` returns true, and fails the test after ten seconds.
pub(super) async fn wait_until(mut ready: impl FnMut() -> bool, what: &str) {
    bounded(Duration::from_secs(10), async {
        while !ready() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

async fn unfolded_wal_objects<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> u64 {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_wal_tail_usage()
        .await
        .expect("load namespace diagnostics")
        .wal_tail_objects
}

/// Appends WAL objects from another writer until the namespace's tail has
/// `objects` WAL objects.
///
/// Runs before the namespace's open, whose claim acquires a later writer
/// epoch.
async fn seed_wal_tail<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    objects: u64,
) {
    // The other writer's epoch fence is one of the appended objects.
    let count = objects - unfolded_wal_objects(store, namespace_id).await - 1;
    loonfs_core::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("tail-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(count)
    .await
    .expect("seed the WAL tail");
    assert_eq!(unfolded_wal_objects(store, namespace_id).await, objects);
}

/// Parks the next fold of a fixture from [`fixture_at_the_write_stop`] at
/// its manifest put, and starts a commit, which the engine refuses at the
/// write stop.
///
/// Returns once the commit waits at the front of the queue, or once it has
/// settled after a short write-stop wait.
async fn start_commit_at_the_write_stop(fixture: &Fixture) -> JoinHandle<crate::Result<Commit>> {
    fixture.store.block_next();
    let commit = spawn_commit(
        &fixture.namespace,
        CommitCandidate::new(create_directory_request("at-the-stop", "at-the-stop")),
    );
    // The publish that the engine refuses starts the session's fold, after
    // the worker took the commit from the queue, so a queued commit beside a
    // fold task is a commit that waits.
    let publisher = fixture.namespace.session().publisher.clone();
    wait_until(
        || {
            let state = publisher_state(&publisher);
            (state.fold.is_some() && queued_candidates(&state) == 1) || commit.is_finished()
        },
        "the commit waits at the write stop",
    )
    .await;
    commit
}

async fn settle_commit(commit: JoinHandle<crate::Result<Commit>>) -> crate::Result<Commit> {
    bounded(Duration::from_secs(10), commit)
        .await
        .expect("the commit settles")
        .expect("join the commit")
}

async fn engine_wal_tail_objects(publisher: &NamespacePublisher) -> u64 {
    publisher
        .engine
        .lock()
        .await
        .wal_tail_objects()
        .unwrap_or(0)
}

/// Checks that a commit that waits at the write stop past the write-stop
/// wait returns `maintenance_required` with a reason that names the WAL
/// object stop, isn't committed, and that `write_stop_refusals` records it.
#[tokio::test]
async fn a_commit_past_the_write_stop_wait_returns_maintenance_required() {
    let fixture = fixture_at_the_write_stop(|builder| {
        builder.config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            publication: short_write_stop_wait(),
            ..crate::RuntimeConfig::default()
        })
    })
    .await;
    let commit = start_commit_at_the_write_stop(&fixture).await;
    let error = settle_commit(commit)
        .await
        .expect_err("the parked fold outlasts the write-stop wait");
    assert_eq!(error.code(), ErrorCode::MaintenanceRequired);
    assert_matches!(
        &error,
        Error::Core(CoreError::MaintenanceRequired { reason, .. })
            if reason.starts_with("the write-stop wait of ")
                && reason.contains(&format!("at the write stop of {MAX_UNFOLDED_WAL_OBJECTS} objects")),
        "{error}"
    );

    fixture.store.release();
    fixture
        .namespace
        .wait_for_fold()
        .await
        .expect("the released fold settles");
    let missing = fixture
        .namespace
        .stat("/at-the-stop")
        .await
        .expect_err("the refused commit isn't committed");
    assert_eq!(missing.code(), ErrorCode::PathNotFound);
    let recorder = &fixture.recorder;
    assert_eq!(counter(recorder, "loonfs.publisher.write_stop_waits"), 1);
    assert_eq!(counter(recorder, "loonfs.publisher.write_stop_refusals"), 1);
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that commits waiting at the write stop are committed in arrival
/// order, including when the first fold frees room for only some of them
/// and the rest wait for the next fold.
#[tokio::test]
async fn commits_waiting_at_the_write_stop_are_committed_in_arrival_order() {
    // The first fold frees the tail that it began with, the fold trigger's
    // length, so some of these commits wait for the next fold.
    let waiting_commits =
        usize::try_from(FOLD_AT_WAL_OBJECTS.get()).expect("a WAL object count") + 8;
    // The open's epoch fence and the first commit then reach the fold
    // trigger, and the fold parks at its manifest put, so it frees only the
    // tail that it began with.
    let fixture = seeded_fixture(
        |builder| {
            builder
                .execution_budget(one_fold_at_a_time())
                .config(crate::RuntimeConfig {
                    min_publish_interval_ms: 0,
                    inline_content: crate::InlineContentPolicy {
                        inline_content_wal_object_budget_bytes: BODY_BYTES,
                        ..crate::InlineContentPolicy::default()
                    },
                    ..crate::RuntimeConfig::default()
                })
        },
        Some(FOLD_AT_WAL_OBJECTS.get() - 2),
    )
    .await;
    let (store, namespace) = (&fixture.store, &fixture.namespace);
    let publisher = namespace.session().publisher.clone();
    store.block_next();
    for fill in 0.. {
        if engine_wal_tail_objects(&publisher).await >= MAX_UNFOLDED_WAL_OBJECTS {
            break;
        }
        let name = format!("fill-{fill}");
        namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(&name, &name)))
            .await
            .expect("fill the tail to the write stop");
        if fill == 0 {
            store.wait_until_blocked().await;
        }
    }
    // Queued for the only fold permit behind the parked fold, so the next
    // fold waits until the test drops the permit.
    let (drop_permit, permit_dropped) = oneshot::channel::<()>();
    let budget = fixture.writer.execution_budget().clone();
    let held = tokio::spawn(async move {
        let _permit = budget.fold_permit().await;
        let _ = permit_dropped.await;
    });
    wait_for_fold_waiters(&fixture.writer, 1).await;

    let mut commits = Vec::new();
    for index in 0..waiting_commits {
        let namespace = namespace.clone();
        commits.push(tokio::spawn(async move {
            namespace
                .put_file(&format!("/waiting-{index:02}"), &[b'w'; BODY_BYTES])
                .await
        }));
        wait_until(
            || publisher_state(&publisher).in_flight.len() > index,
            "the commit is admitted",
        )
        .await;
    }
    store.release();
    bounded(Duration::from_secs(10), async {
        while counter(&fixture.recorder, "loonfs.publisher.wal_folds") < 1
            || engine_wal_tail_objects(&publisher).await < MAX_UNFOLDED_WAL_OBJECTS
            || fixture.writer.execution_budget().stats().folds_waiting != 1
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the commits after the first fold refill the tail to the write stop");
    let still_waiting = queued_candidates(&publisher_state(&publisher));
    assert!(
        (1..waiting_commits).contains(&still_waiting),
        "the first fold frees room for some of the commits: {still_waiting} still wait"
    );

    drop(drop_permit);
    held.await.expect("join the permit holder");
    let mut committed_seqs = Vec::new();
    for commit in commits {
        committed_seqs.push(settle_commit(commit).await.expect("commit").committed_seq);
    }
    assert!(
        committed_seqs.windows(2).all(|pair| pair[0] < pair[1]),
        "commits are committed in arrival order: {committed_seqs:?}"
    );
    let recorder = &fixture.recorder;
    assert_eq!(
        counter(recorder, "loonfs.publisher.write_stop_waits"),
        loonfs_types::u64_from_usize(waiting_commits)
    );
    assert_eq!(counter(recorder, "loonfs.publisher.write_stop_refusals"), 0);
    assert_eq!(counter(recorder, "loonfs.publisher.wal_folds"), 2);
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that while one namespace's commit waits at the write stop, its
/// worker releases the publication slot, so another namespace publishes.
#[tokio::test]
async fn another_namespace_publishes_while_a_commit_waits_at_the_write_stop() {
    let fixture = fixture_at_the_write_stop(|builder| {
        builder.execution_budget(
            ExecutionBudget::builder()
                .max_concurrent_publications(NonZeroUsize::MIN)
                .build(),
        )
    })
    .await;
    let other_id = NamespaceId::parse("other").expect("valid namespace id");
    fixture
        .writer
        .create_namespace(&other_id)
        .await
        .expect("create the other namespace");
    let other = fixture
        .writer
        .open_namespace(&other_id)
        .await
        .expect("open the other namespace");
    let commit = start_commit_at_the_write_stop(&fixture).await;

    bounded(
        Duration::from_secs(10),
        other.commit_candidate(CommitCandidate::new(create_directory_request(
            "beside-the-stop",
            "docs",
        ))),
    )
    .await
    .expect("the other namespace doesn't wait for the publication slot")
    .expect("commit to the other namespace");
    assert!(!commit.is_finished(), "the commit still waits for its fold");

    fixture.store.release();
    settle_commit(commit)
        .await
        .expect("the commit is committed after the fold");
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that a session close waits for a commit at the write stop until
/// the commit is committed, and that a shutdown drain waits for one until it
/// reaches the write-stop wait. The closed session is closing while the
/// commit runs, and it has ended when the close returns.
#[tokio::test]
async fn closing_and_draining_wait_for_commits_at_the_write_stop() {
    let closing = fixture_at_the_write_stop(|builder| builder).await;
    let commit = start_commit_at_the_write_stop(&closing).await;
    let close = tokio::spawn(closing.namespace.clone().close());
    wait_until(
        || {
            closing.namespace.session_status()
                == NamespaceSessionStatus::Closing(SessionEnd::Closed)
        },
        "the close stops admitting work",
    )
    .await;
    assert!(!close.is_finished(), "the close waits for the commit");
    closing.store.release();
    settle_commit(commit)
        .await
        .expect("the commit is committed after the fold");
    let report = bounded(Duration::from_secs(10), close)
        .await
        .expect("the close finishes")
        .expect("join the close");
    assert_eq!(report.closed.map(|closed| closed.drained_commits), Some(1));
    assert_eq!(
        closing.namespace.session_status(),
        NamespaceSessionStatus::Ended(SessionEnd::Closed)
    );

    let draining = fixture_at_the_write_stop(|builder| {
        builder.config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            publication: short_write_stop_wait(),
            ..crate::RuntimeConfig::default()
        })
    })
    .await;
    let commit = start_commit_at_the_write_stop(&draining).await;
    let shutdown = tokio::spawn({
        let writer = draining.writer.clone();
        async move { writer.shutdown().await }
    });
    let error = settle_commit(commit)
        .await
        .expect_err("the commit reaches the write-stop wait during the drain");
    assert_eq!(error.code(), ErrorCode::MaintenanceRequired);
    draining.store.release();
    bounded(Duration::from_secs(10), shutdown)
        .await
        .expect("the drain finishes")
        .expect("join the drain")
        .expect("shut down writer");
}

/// Checks that a commit whose WAL put has an unknown outcome and brings
/// the tail to the write stop keeps `outcome_unknown` instead of waiting at
/// the write stop, and that the same request sent again through a new
/// session is committed.
///
/// The seeded tail and the open's epoch fence leave the tail one WAL object
/// below the write stop. The commit's WAL put is written, but its
/// acknowledgement is lost, which ends the session.
#[tokio::test]
async fn an_unknown_outcome_at_the_write_stop_keeps_outcome_unknown() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("unknown").expect("valid namespace id");
    let prefix = wal_prefix(&namespace_id);
    let failing = Arc::new(
        FailStore::matching(
            LocalFsStore::new(directory.path()).expect("store"),
            move |operation| {
                operation.key().starts_with(&prefix)
                    && matches!(
                        operation.kind(),
                        OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent }
                            if decode_wal_object_envelope_zstd(bytes)
                                .is_ok_and(|wal| matches!(wal.payload().body, loonfs_types::format::wal::WalObjectBody::Commits(_)))
                    )
            },
            InjectedError::Transport("lost commit acknowledgement".to_owned()),
        )
        .apply_then_fail(),
    );
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = crate::LoonFs::builder_with_store(failing.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    seed_wal_tail(failing.inner(), &namespace_id, MAX_UNFOLDED_WAL_OBJECTS - 2).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");

    failing.fail_next(1);
    let request = || CommitCandidate::new(create_directory_request("unknown", "unknown"));
    let error = bounded(
        Duration::from_secs(10),
        namespace.commit_candidate(request()),
    )
    .await
    .expect("the commit doesn't wait")
    .expect_err("the commit's outcome is unknown");
    assert_eq!(error.code(), ErrorCode::OutcomeUnknown);
    assert_eq!(
        unfolded_wal_objects(failing.inner(), &namespace_id).await,
        MAX_UNFOLDED_WAL_OBJECTS,
        "the written commit brings the tail to the write stop"
    );
    assert_eq!(counter(&recorder, "loonfs.publisher.write_stop_waits"), 0);

    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open a new session");
    namespace
        .commit_candidate(request())
        .await
        .expect("a retry with the same commit ID is committed");
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a retry of a committed request, queued behind a commit that
/// waits at the write stop, returns its original commit when that wait
/// expires, instead of `maintenance_required`.
#[tokio::test]
async fn a_retry_queued_behind_an_expired_wait_returns_its_original_commit() {
    let clock = Arc::new(ManualClock::new(0));
    // The open's epoch fence and the committed request fill the tail to the
    // write stop, and the fold that the request starts parks at its
    // manifest put.
    let fixture = fixture_with_clock(&clock, MAX_UNFOLDED_WAL_OBJECTS - 2).await;
    fixture.store.block_next();
    let committed = || CommitCandidate::new(create_directory_request("committed", "committed"));
    let original = fixture
        .namespace
        .commit_candidate(committed())
        .await
        .expect("commit below the write stop");
    let commit = spawn_commit(
        &fixture.namespace,
        CommitCandidate::new(create_directory_request("at-the-stop", "at-the-stop")),
    );
    let publisher = fixture.namespace.session().publisher.clone();
    // The worker took the new commit's batch, the second batch here, and put
    // the refused commit back in the queue.
    wait_until(
        || {
            counter(&fixture.recorder, "loonfs.publisher.batches") == 2
                && queued_candidates(&publisher_state(&publisher)) == 1
        },
        "the new commit waits at the write stop",
    )
    .await;
    let retry = spawn_commit(&fixture.namespace, committed());
    wait_until(
        || queued_candidates(&publisher_state(&publisher)) == 2,
        "the retry is queued behind the waiting commit",
    )
    .await;

    // Both commits entered the queue at the clock's start, so both have
    // waited for the whole write-stop wait when it expires.
    clock.advance_ms(MANUAL_WRITE_STOP_WAIT_BUDGET_MS);
    let error = settle_commit(commit)
        .await
        .expect_err("the waiting commit reaches the write-stop wait");
    assert_eq!(error.code(), ErrorCode::MaintenanceRequired);
    let replay = settle_commit(retry)
        .await
        .expect("the engine returns the retry's result from its receipt");
    assert_eq!(replay, original);
    fixture.store.release();
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that a new commit queued behind a commit that waits at the write
/// stop, and past the write-stop wait when that wait expires, returns
/// `maintenance_required` only after the engine examines it at the next
/// publish.
#[tokio::test]
async fn a_commit_queued_behind_an_expired_wait_is_refused_after_the_engine_examines_it() {
    let clock = Arc::new(ManualClock::new(0));
    let fixture = fixture_with_clock(&clock, MAX_UNFOLDED_WAL_OBJECTS).await;
    let commit = start_commit_at_the_write_stop(&fixture).await;
    let behind = spawn_commit(
        &fixture.namespace,
        CommitCandidate::new(create_directory_request("behind", "behind")),
    );
    let publisher = fixture.namespace.session().publisher.clone();
    wait_until(
        || queued_candidates(&publisher_state(&publisher)) == 2,
        "the new commit is queued behind the waiting commit",
    )
    .await;

    clock.advance_ms(MANUAL_WRITE_STOP_WAIT_BUDGET_MS);
    for commit in [commit, behind] {
        let error = settle_commit(commit)
            .await
            .expect_err("the commit waits for the whole write-stop wait");
        assert_eq!(error.code(), ErrorCode::MaintenanceRequired);
    }
    let recorder = &fixture.recorder;
    assert_eq!(
        counter(recorder, "loonfs.publisher.batches"),
        2,
        "the commit behind is published once before it is refused"
    );
    assert_eq!(counter(recorder, "loonfs.publisher.write_stop_refusals"), 2);
    assert_eq!(
        crate::test_support::histogram_count(
            &recorder.snapshot(),
            "loonfs.publisher.write_stop_wait_seconds"
        ),
        2
    );
    fixture.store.release();
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that a commit that waits at the write stop while a deletion
/// waits for its fold permit is woken by the deletion's fold, and isn't
/// refused once its wait expires while the tombstone's put is in flight:
/// it waits for the deletion's pause and returns `namespace_deleted`.
#[tokio::test]
async fn a_commit_at_the_write_stop_is_woken_by_a_deletions_fold() {
    let clock = Arc::new(ManualClock::new(0));
    let timer = Arc::clone(&clock);
    let fixture = seeded_fixture_parking(
        |builder| {
            builder
                .monotonic_timer(timer)
                .execution_budget(one_fold_at_a_time())
                .config(crate::RuntimeConfig {
                    min_publish_interval_ms: 0,
                    publication: crate::PublicationPolicy {
                        write_stop_wait_budget_ms: MANUAL_WRITE_STOP_WAIT_BUDGET_MS,
                        ..crate::PublicationPolicy::default()
                    },
                    ..crate::RuntimeConfig::default()
                })
        },
        Some(MAX_UNFOLDED_WAL_OBJECTS),
        super::deletion::is_tombstone_put,
    )
    .await;
    let publisher = fixture.namespace.session().publisher.clone();
    let budget = fixture.writer.execution_budget().clone();
    let permit = budget.fold_permit().await;
    fixture.store.block_next();
    let namespace = fixture.namespace.clone();
    let delete = tokio::spawn(async move {
        namespace
            .delete_with_options(&crate::DeleteNamespaceOptions::default())
            .await
    });
    wait_for_fold_waiters(&fixture.writer, 1).await;
    let commit = spawn_commit(
        &fixture.namespace,
        CommitCandidate::new(create_directory_request("at-the-stop", "at-the-stop")),
    );
    wait_until(
        || {
            let state = publisher_state(&publisher);
            state.fold.is_some() && queued_candidates(&state) == 1
        },
        "the commit waits at the write stop",
    )
    .await;

    drop(permit);
    fixture.store.wait_until_blocked().await;
    clock.advance_ms(MANUAL_WRITE_STOP_WAIT_BUDGET_MS);
    wait_until(
        || queued_candidates(&publisher_state(&publisher)) == 0 || commit.is_finished(),
        "the commit leaves the queue",
    )
    .await;
    assert!(
        !commit.is_finished(),
        "the woken commit waits for the deletion's pause"
    );
    fixture.store.release();

    bounded(Duration::from_secs(10), delete)
        .await
        .expect("the deletion settles")
        .expect("join the deletion")
        .expect("the deletion");
    let refused = settle_commit(commit)
        .await
        .expect_err("a commit queued at the pause");
    assert_eq!(refused.code(), ErrorCode::NamespaceDeleted);
    assert_eq!(
        counter(&fixture.recorder, "loonfs.publisher.write_stop_refusals"),
        0
    );
    fixture.writer.shutdown().await.expect("shut down writer");
}

/// Checks that a commit waits at the byte write stop, `MAX_UNFOLDED_WAL_BYTES`
/// of unfolded WAL bytes, while the session's fold of a tail of few large
/// commits runs, long before the WAL object stop, and is committed once the
/// fold publishes.
#[tokio::test]
async fn a_commit_at_the_byte_write_stop_waits_for_the_fold_and_commits() {
    use loonfs_core::limits::MAX_UNFOLDED_WAL_BYTES;
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    let values_per_commit = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES / MAX_WAL_INLINE_CONTENT_BYTES;
    // Each commit fills one WAL object with incompressible inline values, and
    // the inline tail limit stays above the byte write stop.
    let fixture = fixture(|builder| {
        builder.config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            inline_content: crate::InlineContentPolicy {
                inline_content_threshold_bytes: MAX_WAL_INLINE_CONTENT_BYTES,
                inline_content_wal_object_budget_bytes: MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
                inline_content_tail_limit_bytes: 2 * MAX_UNFOLDED_WAL_BYTES,
            },
            publication: crate::PublicationPolicy {
                max_estimated_bytes_per_namespace: NonZeroUsize::new(
                    2 * MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
                )
                .expect("a namespace byte limit"),
                ..crate::PublicationPolicy::default()
            },
            ..crate::RuntimeConfig::default()
        })
    })
    .await;
    let (namespace, publisher) = (
        &fixture.namespace,
        fixture.namespace.session().publisher.clone(),
    );
    // The first fold that the large commits start parks at its manifest put.
    fixture.store.block_next();
    let mut commits = 0;
    while engine_wal_tail_bytes(&publisher).await < MAX_UNFOLDED_WAL_BYTES {
        let mut prepared = Vec::new();
        for value in 0..values_per_commit {
            let seed = u64::try_from(commits * values_per_commit + value).expect("a seed");
            let bytes = loonfs_test_support::bytes::incompressible_bytes(
                seed,
                MAX_WAL_INLINE_CONTENT_BYTES,
            );
            prepared.push(namespace.prepare_content(&bytes).await.expect("prepare"));
        }
        let request = CommitIntent {
            commit_id: CommitId::generate(),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations: prepared
                .iter()
                .enumerate()
                .map(|(value, content)| {
                    put_operation(&format!("/large-{commits}-{value}"), content)
                })
                .collect(),
        };
        namespace
            .commit_candidate(CommitCandidate::prepared(request, prepared))
            .await
            .expect("a large commit below the write stop");
        commits += 1;
    }
    assert!(engine_wal_tail_objects(&publisher).await < MAX_UNFOLDED_WAL_OBJECTS);
    let commit = spawn_commit(
        namespace,
        CommitCandidate::new(create_directory_request("at-the-stop", "at-the-stop")),
    );
    wait_until(
        || {
            let state = publisher_state(&publisher);
            state.fold.is_some() && queued_candidates(&state) == 1
        },
        "the commit waits at the byte write stop",
    )
    .await;
    assert!(!commit.is_finished(), "the commit waits for the fold");
    fixture.store.release();
    settle_commit(commit)
        .await
        .expect("the commit is committed after the fold");
    fixture.writer.shutdown().await.expect("shut down writer");
}

async fn engine_wal_tail_bytes(publisher: &NamespacePublisher) -> usize {
    publisher.engine.lock().await.wal_tail_bytes().unwrap_or(0)
}

/// Returns whether a commit in `publisher`'s queue waits after the engine
/// refused it at a write stop whose reason contains `stop`.
fn waits_at_the_write_stop(publisher: &NamespacePublisher, stop: &str) -> bool {
    publisher_state(publisher).queue.iter().any(|batch| {
        batch.candidates.iter().any(|candidate| {
            candidate
                .write_stop_reason
                .as_deref()
                .is_some_and(|reason| reason.contains(stop))
        })
    })
}

/// Checks that a fold becomes due once the inline tail reaches a quarter of
/// the inline tail limit while commits still succeed, that commits stop once
/// the tail reaches the limit while that fold lags, that a commit that waits
/// past the write-stop wait returns `maintenance_required` with a reason
/// that names the inline stop, and that commits resume once the fold
/// publishes.
#[tokio::test]
async fn inline_commits_stop_at_the_inline_tail_limit_until_a_fold() {
    use loonfs_types::format::wal::{
        MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
    };

    // The smallest limit that a config accepts, filled by files of the
    // largest inline size, so the fold trigger is four files and the limit
    // sixteen.
    const LIMIT: usize = MAX_WAL_OBJECT_INLINE_CONTENT_BYTES;
    const FILES: usize = LIMIT / MAX_WAL_INLINE_CONTENT_BYTES;
    let fixture = fixture(|builder| {
        builder.config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            publication: short_write_stop_wait(),
            inline_content: crate::InlineContentPolicy {
                inline_content_threshold_bytes: MAX_WAL_INLINE_CONTENT_BYTES,
                inline_content_tail_limit_bytes: LIMIT,
                ..crate::InlineContentPolicy::default()
            },
            ..crate::RuntimeConfig::default()
        })
    })
    .await;
    let (namespace, publisher) = (
        &fixture.namespace,
        fixture.namespace.session().publisher.clone(),
    );
    let file = vec![b'f'; MAX_WAL_INLINE_CONTENT_BYTES];
    // The fourth file reaches the fold trigger, a quarter of the limit, and
    // the fold that it makes due parks at its manifest put.
    fixture.store.block_next();
    for index in 0..FILES / 4 {
        namespace
            .put_file(&format!("/file-{index}"), &file)
            .await
            .expect("a file below the fold trigger");
    }
    fixture.store.wait_until_blocked().await;
    assert!(publisher_state(&publisher).fold.is_some());
    for index in FILES / 4..FILES {
        namespace
            .put_file(&format!("/file-{index}"), &file)
            .await
            .expect("a commit below the limit while the fold is parked");
    }
    assert_eq!(
        publisher.engine.lock().await.wal_tail_inline_bytes(),
        Some(LIMIT)
    );

    let stopped = {
        let namespace = namespace.clone();
        tokio::spawn(async move { namespace.put_file("/stopped", b"stopped").await })
    };
    wait_until(
        || waits_at_the_write_stop(&publisher, "inline content bytes") || stopped.is_finished(),
        "the commit waits at the inline tail limit",
    )
    .await;
    let error = settle_commit(stopped)
        .await
        .expect_err("the parked fold outlasts the write-stop wait");
    assert_matches!(
        &error,
        Error::Core(CoreError::MaintenanceRequired { reason, .. })
            if reason.starts_with("the write-stop wait of ")
                && reason.contains(&format!("at the write stop of {LIMIT} inline content bytes")),
        "{error}"
    );

    fixture.store.release();
    namespace
        .wait_for_fold()
        .await
        .expect("the released fold settles");
    namespace
        .put_file("/resumed", b"resumed")
        .await
        .expect("an inline commit after the fold");
    let missing = namespace
        .stat("/stopped")
        .await
        .expect_err("the refused commit isn't committed");
    assert_eq!(missing.code(), ErrorCode::PathNotFound);
    assert_eq!(
        counter(&fixture.recorder, "loonfs.publisher.write_stop_refusals"),
        1
    );
    fixture.writer.shutdown().await.expect("shut down writer");
}
