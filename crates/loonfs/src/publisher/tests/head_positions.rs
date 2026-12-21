//! The read position that each writer session keeps for reads in its runtime.

use super::*;

/// Creates a writer and a namespace, and commits one directory through the
/// writer's session.
async fn published_namespace(
    store: SharedStore,
) -> (
    crate::LoonFs<crate::Writable>,
    crate::Namespace<crate::Writable>,
) {
    let writer = test_writer_with_interval(store, 0).await;
    let namespace = publish_once_into_each(
        &writer,
        &[NamespaceId::parse("demo").expect("valid namespace id")],
    )
    .await
    .pop()
    .expect("one namespace");
    (writer, namespace)
}

/// Creates a writer that reports to `recorder`, on a monotonic clock that
/// stays at 0.
///
/// The tests that read during a fold keep the answer to the fold's manifest
/// put until the read returns, so the read must not run the session's check.
/// If the position's last check were older than the maximum staleness, the
/// check would find the fold's manifest and wait for the publication lane,
/// which the fold keeps until its put returns.
async fn test_writer_with_recorder(
    store: SharedStore,
    recorder: Arc<DefaultMetricsRecorder>,
) -> crate::LoonFs<crate::Writable> {
    crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            trace_mode: TraceMode::Remote,
            ..crate::RuntimeConfig::default()
        })
        .metrics_recorder(recorder)
        .monotonic_timer(Arc::new(ManualClock::new(0)))
        .store_kind(ConfiguredObjectStoreKind::LocalFs)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

/// Returns how many reads started from `source`: `position`, `refreshed`,
/// `loaded`, or `eventual`.
fn reads_from(recorder: &DefaultMetricsRecorder, source: &str) -> u64 {
    crate::test_support::counter(
        &recorder.snapshot(),
        "loonfs.read_head.source",
        &[("source", source)],
    )
}

/// Checks that the position moves to each commit before the commit's caller
/// hears the result, and that a read-only view of the writable runtime finds
/// the same position.
#[tokio::test]
async fn the_read_position_follows_each_commit() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store.clone()).await;
    let namespace_id = namespace.id().clone();
    for name in ["second", "third"] {
        let commit = namespace
            .commit_candidate(CommitCandidate::new(create_directory_request(name, name)))
            .await
            .expect("commit");
        let position = writer
            .core
            .writer_position(&namespace_id)
            .expect("a position after a commit");
        assert_eq!(
            position.read_basis().head().seq,
            commit.committed_seq,
            "{name}"
        );
        assert_eq!(
            position.read_basis().basis().manifest_no(),
            current_manifest_no(&store, &namespace_id).await,
            "{name}"
        );
    }
    let reader = writer.read_only();
    assert_eq!(
        reader
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().head().seq),
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().head().seq),
        "a read-only view shares the writer's core"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a fold through maintenance moves the position to the fold's
/// manifest at the same head.
#[tokio::test]
async fn a_fold_moves_the_read_position_to_its_manifest() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = namespace.id().clone();
    let before = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after a commit");
    let folded = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    let after = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after the fold");
    assert_eq!(after.read_basis().basis().manifest_no(), folded.manifest_no);
    assert!(after.read_basis().basis().manifest_no() > before.read_basis().basis().manifest_no());
    assert_eq!(
        after.read_basis().head().seq,
        before.read_basis().head().seq
    );
    assert_eq!(
        after.read_basis().head().folded_wal_no,
        before.read_basis().head().wal_no
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a retention advance through maintenance runs in the
/// namespace's session: the advance moves the position onto the manifest
/// that records the floor, and the session's next commit publishes under the
/// same epoch, from a position whose floor is that manifest's.
#[tokio::test]
async fn an_advance_moves_the_sessions_position_onto_its_manifest() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let clock = Arc::new(ManualClock::at_system_time());
    let writer = crate::LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .wall_clock(clock.clone())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let commit = |name: &str| {
        namespace.commit_candidate(CommitCandidate::new(create_directory_request(name, name)))
    };
    let before = commit("before").await.expect("commit");
    let maintenance = writer.clone();
    maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold");
    let epoch = writer_epoch(&store, &namespace_id).await;
    clock.advance_ms(crate::GC_GRACE_WINDOW_MS);
    let advanced = maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .advance_retention_floor()
        .await
        .expect("advance the floor");
    assert_eq!(advanced.retention_floor_seq, before.committed_seq);
    let diagnostics = maintenance
        .maintenance()
        .diagnostics(&namespace_id)
        .await
        .expect("diagnostics");
    assert_eq!(diagnostics.retention_floor_seq, before.committed_seq);
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .expect("a position after the advance")
            .read_basis()
            .basis()
            .manifest_no(),
        current_manifest_no(&store, &namespace_id).await,
        "the advance's fold moves the position onto its manifest"
    );

    commit("after").await.expect("commit");
    assert_eq!(
        writer_epoch(&store, &namespace_id).await,
        epoch,
        "the advance claims no epoch"
    );
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .expect("a position after the commit")
            .read_basis()
            .basis()
            .manifest_no(),
        current_manifest_no(&store, &namespace_id).await,
        "the position's floor is the floor of the manifest that records the advance"
    );
    writer.shutdown().await.expect("shutdown");
}

/// The writer epoch of the namespace's current manifest.
async fn writer_epoch(
    store: &SharedStore,
    namespace_id: &NamespaceId,
) -> loonfs_types::WriterEpoch {
    loonfs_core::test_support::namespace_store(store.as_ref(), namespace_id)
        .load_current_manifest()
        .await
        .expect("load the current manifest")
        .payload()
        .writer_epoch
}

/// Checks that a session without a position, such as one that the test hook
/// dropped, stores one again at its next commit.
#[tokio::test]
async fn a_session_without_a_position_stores_one_at_its_next_commit() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = namespace.id().clone();
    writer.mode.publisher.drop_session_view(&namespace_id).await;
    assert!(writer.core.writer_position(&namespace_id).is_none());
    let commit = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after", "after",
        )))
        .await
        .expect("commit");
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().head().seq),
        Some(commit.committed_seq)
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a turn of the engine that stores a position leaves no cached
/// head beside it, so reads have one source at a time. The test shows the
/// state after the turn's release, and not the order of the release's drop
/// and store, which both run while the turn has the namespace's head gate.
///
/// The test puts back a cached head older than the position, as a head
/// cached before the open's claim is while the claim's engine release has
/// stored its position and its lane release hasn't run yet. A fence that
/// removes the position at that moment would otherwise leave an `eventual`
/// read the older head with no request.
#[tokio::test]
async fn a_turn_that_stores_a_position_leaves_no_older_cached_head() {
    let store: SharedStore = Arc::new(loonfs_test_support::stores::MemoryStore::new(
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    ));
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let publisher = namespace.session().publisher.clone();
    let cache = writer.core.head_and_wal_tail_cache();
    publisher.read_position.end_as_cached_head();
    let older = cache.get_head(&namespace_id).expect("the position's head");
    let committed = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "after", "after",
        )))
        .await
        .expect("a commit above the older head");
    assert!(older.read_basis().head().seq < committed.committed_seq);
    cache
        .start_head(&namespace_id)
        .install(loonfs_core::cache::CachedHead::clone(&older));
    assert!(
        cache.get_head(&namespace_id).is_some(),
        "the older head is back"
    );

    drop(publisher.lock_engine().await);

    assert!(
        cache.get_head(&namespace_id).is_none(),
        "the turn's release drops the older head"
    );
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().head().seq),
        Some(committed.committed_seq)
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a turn of the engine that finds the slot empty while the
/// engine keeps its own position drops the engine's position and loads it
/// again inside the turn, and sends the load's requests only after a read's
/// load in flight has cached its head.
///
/// The test discards the slot's position, as a read does when the position
/// can't follow the session's newest published manifest, which leaves the
/// engine's copy and drops the namespace's cached head. A strong read's load
/// of the namespace waits at a WAL read, and a commit started then waits for
/// the namespace's head gate. Once the load returns, the commit loads the
/// namespace before its WAL put.
#[tokio::test(start_paused = true)]
async fn a_turn_that_finds_the_slot_empty_loads_the_position_again() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(RecordingStore::new(
        BlockingStore::new(
            loonfs_test_support::stores::MemoryStore::new(
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            ),
            KeyPredicate::prefix(wal_prefix(&namespace_id)),
            OperationSelector::Get,
        ),
        KeyPredicate::any(),
    ));
    let (writer, namespace) = published_namespace(store.clone() as SharedStore).await;
    let publisher = namespace.session().publisher.clone();
    publisher.read_position.discard();
    assert!(publisher.read_position.is_empty());
    assert!(
        publisher
            .engine
            .try_lock()
            .expect("no turn runs")
            .writer_position()
            .is_some(),
        "the engine keeps its copy"
    );
    store.inner().block_next();
    let strong = writer.read_only().namespace(&namespace_id).strong();
    let (refreshed, commit) = futures::join!(strong.stat("/"), async {
        store.inner().wait_until_blocked().await;
        store.reset();
        let mut commit = std::pin::pin!(namespace.commit_candidate(CommitCandidate::new(
            create_directory_request("after", "after")
        )));
        assert!(
            bounded(Duration::from_secs(3_600), commit.as_mut())
                .await
                .is_err(),
            "the commit waits for the read's load"
        );
        assert_eq!(store.take(), [], "the commit sends nothing meanwhile");
        store.inner().release();
        commit.await.expect("the commit after the refresh")
    });
    refreshed.expect("the read whose load the commit waited for");
    let operations = store.take();
    let manifests = metadata_manifest_prefix(&namespace_id);
    assert!(
        operations.iter().any(|operation| matches!(
            operation,
            loonfs_test_support::stores::RecordedOperation::List { prefix } if *prefix == manifests
        )),
        "the commit loads the namespace, which lists its manifests: {operations:?}"
    );
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().head().seq),
        Some(commit.committed_seq)
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a turn waiting for the namespace's head gate doesn't have the
/// engine, so a turn cancelled there leaves the engine to the follow of the
/// session's newest published manifest.
///
/// A strong read's refresh keeps the gate shared while it waits at its WAL
/// probe. A turn that waits for the gate meanwhile doesn't have the engine,
/// so a publication of the lane in that wait finds the engine free and
/// follows its manifest at once (see `NamespacePublisher::follow_published`),
/// and dropping the turn skips no release.
#[tokio::test(start_paused = true)]
async fn a_turn_waiting_for_the_gate_holds_no_engine() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(BlockingStore::new(
        loonfs_test_support::stores::MemoryStore::new(loonfs_types::ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::Get,
    ));
    let (writer, namespace) = published_namespace(store.clone() as SharedStore).await;
    let publisher = namespace.session().publisher.clone();
    publisher.read_position.end_as_cached_head();
    assert!(
        writer
            .core
            .head_and_wal_tail_cache()
            .get_head(&namespace_id)
            .is_some(),
        "the position became the cached head"
    );
    store.block_next();
    let strong = writer.read_only().namespace(&namespace_id).strong();
    let (refreshed, ()) = futures::join!(strong.stat("/"), async {
        store.wait_until_blocked().await;
        {
            let mut turn = std::pin::pin!(publisher.lock_engine());
            assert!(
                bounded(Duration::from_secs(3_600), turn.as_mut())
                    .await
                    .is_err(),
                "the turn waits for the read's refresh"
            );
            assert!(
                publisher.engine.try_lock().is_ok(),
                "the turn that waits for the gate doesn't have the engine"
            );
        }
        store.release();
    });
    refreshed.expect("the read whose refresh the turn waited for");
    drop(publisher.lock_engine().await);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a read through a read-only handle waits for a turn of the
/// namespace's engine after every writable value of the runtime is gone.
///
/// The session's tasks keep running on their own copies of the publisher
/// once the session registry is dropped with the last writable value, and
/// a read can no longer find the session's position. The runtime core keeps
/// the head gate, so the read's load still waits for the turn, which a kept
/// copy of the publisher stands in for here.
#[tokio::test(start_paused = true)]
async fn a_read_only_handle_waits_for_a_turn_after_the_writable_values_are_gone() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store: SharedStore = Arc::new(loonfs_test_support::stores::MemoryStore::new(
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    ));
    let (writer, namespace) = published_namespace(store).await;
    let reader = writer.read_only().namespace(&namespace_id).strong();
    let publisher = namespace.session().publisher.clone();
    let turn = publisher.lock_engine().await;
    drop(namespace);
    drop(writer);

    let mut read = std::pin::pin!(reader.stat("/"));
    assert!(
        bounded(Duration::from_secs(3_600), read.as_mut())
            .await
            .is_err(),
        "the read's load waits for the turn"
    );
    drop(turn);
    read.await.expect("the read after the turn");
}

/// Checks that an engine release that finds the engine without a position
/// discards the slot's position and installs nothing in the read cache, so
/// no read can take the discarded position as the cached head.
#[tokio::test]
async fn a_release_without_an_engine_position_installs_no_cached_head() {
    let store: SharedStore = Arc::new(loonfs_test_support::stores::MemoryStore::new(
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    ));
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let publisher = namespace.session().publisher.clone();
    let cache = writer.core.head_and_wal_tail_cache();
    assert!(writer.core.writer_position(&namespace_id).is_some());
    let inserts = cache.head_stats().inserts;

    publisher.lock_engine().await.invalidate_projection();

    assert!(writer.core.writer_position(&namespace_id).is_none());
    assert!(cache.get_head(&namespace_id).is_none(), "no cached head");
    assert_eq!(
        cache.head_stats().inserts,
        inserts,
        "the discard installed no head"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that an open of a session that has its epoch and no position
/// loads the position, and returns the load's error when the load fails. So
/// an open never returns a session whose position no open loaded.
#[tokio::test]
async fn an_open_of_a_session_without_a_position_loads_it_or_fails() {
    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(FailStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(loonfs_objectstore::keys::namespace_prefix(&namespace_id)),
        OperationSelector::Read,
        InjectedError::Transport("load".into()),
    ));
    let writer = test_writer_with_interval(store.clone() as SharedStore, 0).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    let first = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let publisher = first.session().publisher.clone();
    writer.mode.publisher.drop_session_view(&namespace_id).await;
    assert!(publisher.has_writer_epoch());
    assert!(publisher.current_position().is_none());

    store.fail_all();
    writer
        .open_namespace(&namespace_id)
        .await
        .expect_err("the open's load of the position fails");
    assert!(publisher.current_position().is_none());
    store.clear();
    let second = writer
        .open_namespace(&namespace_id)
        .await
        .expect("the open loads the position");
    assert!(second.session().publisher.current_position().is_some());
    drop((first, second));
    writer.shutdown().await.expect("shutdown");
}

/// An operation that first loads the session's position, with a read
/// permit, when the session keeps none.
#[derive(Debug, Clone, Copy)]
enum PositionLoad {
    Snapshot,
    RetentionWindow,
}

/// Checks that a shutdown ends a snapshot creation's and a retention window
/// change's wait for a read permit on a session without a position, and that
/// each returns `shutting_down`. Each operation waits for the permit to load
/// the position. The caller keeps the runtime's only read permit until the
/// shutdown returns, as a kept read view does, so a shutdown that waited for
/// either operation would never return.
#[tokio::test]
async fn a_shutdown_ends_a_wait_for_the_read_permit_that_loads_a_position() {
    for load in [PositionLoad::Snapshot, PositionLoad::RetentionWindow] {
        let store: SharedStore = Arc::new(loonfs_test_support::stores::MemoryStore::new(
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        ));
        let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
        let writer = TestCore {
            execution_budget: ExecutionBudget::builder()
                .max_concurrent_reads(NonZeroUsize::MIN)
                .build(),
            ..TestCore::unpaced()
        }
        .writer(store)
        .await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        writer.mode.publisher.drop_session_view(&namespace_id).await;
        assert!(namespace.session().publisher.current_position().is_none());

        let kept_view = writer.execution_budget().read_permit().await;
        let operation = tokio::spawn(async move {
            match load {
                PositionLoad::Snapshot => namespace.create_snapshot().await.map(drop),
                PositionLoad::RetentionWindow => {
                    namespace.set_retention_window(None).await.map(drop)
                }
            }
        });
        bounded(Duration::from_secs(10), async {
            while writer.execution_budget().stats().reads_waiting != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the operation waits for the read permit");
        bounded(Duration::from_secs(10), writer.shutdown())
            .await
            .expect("the shutdown doesn't wait for the operation")
            .expect("shutdown");
        let error = operation
            .await
            .expect("join the operation")
            .expect_err("the shutdown refuses the operation");
        assert_eq!(error.code(), ErrorCode::ShuttingDown, "{load:?}");
        drop(kept_view);
    }
}

/// Checks that a fold that this runtime publishes while a commit's WAL put is
/// in flight moves the position that reads start from onto its manifest at
/// once, without waiting for the publish to release the engine, and that the
/// commit is then in the tail above the fold's manifest. The session keeps
/// its writer epoch while the commit's put is in flight, so the fold
/// publishes without a claim (`writer_lane`
/// `MC_TwoQueuesFoldDuringCommitWitness`).
#[tokio::test]
async fn a_fold_moves_the_read_position_while_a_commits_put_is_in_flight() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let (writer, namespace) = published_namespace(store.clone() as SharedStore).await;
    let options = crate::CreateSnapshotOptions {
        name: Some("during".to_owned()),
        ..crate::CreateSnapshotOptions::default()
    };
    let before = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after a commit");
    store.block_next();
    let (during, snapshot) = futures::join!(
        namespace.commit_candidate(CommitCandidate::new(create_directory_request(
            "during", "during"
        ))),
        async {
            store.wait_until_blocked().await;
            let snapshot = bounded(
                Duration::from_secs(10),
                namespace.create_snapshot_with_options(&options),
            )
            .await
            .expect("the snapshot's fold doesn't wait for the commit's put")
            .expect("snapshot");
            assert_matches!(
                *namespace.session().publisher.lane.session_status().lock(),
                WriterSessionStatus::Acquired { .. },
                "the session keeps its epoch while the commit's put is in flight"
            );
            let moved = writer
                .core
                .writer_position(&namespace_id)
                .expect("reads keep a position while the commit's put is in flight");
            assert_eq!(
                moved.read_basis().basis().manifest_no(),
                snapshot.snapshot_id.manifest_no(),
                "the fold moves the position while the commit's put is in flight"
            );
            assert_eq!(
                moved.read_basis().head().seq,
                before.read_basis().head().seq
            );
            store.release();
            snapshot
        }
    );
    let during = during.expect("the publish succeeds");
    let after = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after the publish");
    assert_eq!(
        after.read_basis().basis().manifest_no(),
        snapshot.snapshot_id.manifest_no()
    );
    assert_eq!(after.read_basis().head().seq, during.committed_seq);
    assert_eq!(
        after.wal_tail_objects(),
        1,
        "the commit is in the tail above the fold's manifest"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a fold that this runtime publishes moves the position that
/// reads start from before anything releases the session's engine: the test
/// keeps the engine locked while the fold runs and reads.
#[tokio::test]
async fn a_fold_moves_the_read_position_before_the_engine_is_released() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = namespace.id().clone();
    let before = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after a commit");
    let engine = namespace.session().publisher.lock_engine().await;
    let folded = bounded(Duration::from_secs(10), namespace.fold_wal())
        .await
        .expect("the fold doesn't wait for the engine")
        .expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    let moved = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position while the engine is locked");
    assert_eq!(moved.read_basis().basis().manifest_no(), folded.manifest_no);
    assert_eq!(
        moved.read_basis().head().seq,
        before.read_basis().head().seq
    );
    drop(engine);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a settle of a position that already follows a newer
/// manifest of the session returns at once, without a request, while a
/// commit keeps the engine and a long publication keeps the lane.
///
/// The test keeps the engine, as a commit's WAL put does, while the fold
/// records its manifest, so only the position that reads start from follows
/// the fold's manifest. The test then keeps the lane, as a publication of the
/// lane does, and settles the manifest that the position had before the
/// fold, as a read whose check found the fold's manifest before its record
/// does.
#[tokio::test]
async fn a_settle_of_a_position_that_follows_a_newer_manifest_waits_for_nothing() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (writer, namespace) = published_namespace(recording.clone() as SharedStore).await;
    let namespace_id = namespace.id().clone();
    let replaced = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after a commit")
        .read_basis()
        .basis()
        .manifest_no();
    let publisher = namespace.session().publisher.clone();
    let engine = publisher.lock_engine().await;
    let folded = bounded(Duration::from_secs(10), namespace.fold_wal())
        .await
        .expect("the fold doesn't wait for the engine")
        .expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    let lane = publisher.lock_lane().await;
    recording.reset();
    bounded(
        Duration::from_secs(10),
        publisher.settle_replaced_position(replaced),
    )
    .await
    .expect("the settle waits for neither the lane nor the engine")
    .expect("settle");
    assert_eq!(recording.take(), [], "the settle loads nothing");
    assert_eq!(
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().basis().manifest_no()),
        Some(folded.manifest_no)
    );
    drop(lane);
    drop(engine);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a position that reads start from, and that can't follow the
/// session's status, is removed by the first read while the session's
/// engine is idle, so later reads find no position to move.
///
/// Another writer claims the namespace, and a fold through this runtime's
/// session then loses its put to the claim, which fences the session.
#[tokio::test]
async fn a_read_position_that_cannot_follow_a_publication_is_removed_by_the_next_read() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store.clone()).await;
    let rival = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
        .build()
        .await
        .expect("rival")
        .with_actor(loonfs_test_support::test_actor());
    rival
        .open_namespace(namespace.id())
        .await
        .expect("open namespace")
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "rival", "rival",
        )))
        .await
        .expect("the rival takes over the namespace");
    let fenced = namespace
        .fold_wal()
        .await
        .expect_err("a fold that loses to the rival's claim");
    assert_eq!(fenced.code(), crate::ErrorCode::WriterFenced, "{fenced:?}");
    let slot = &namespace.session().publisher.read_position;
    assert!(
        slot.current().is_none(),
        "the position can't follow the fenced session"
    );
    assert!(
        slot.stored().is_none(),
        "the read removed the position, so later reads find none"
    );
    rival.shutdown().await.expect("rival shutdown");
    writer.shutdown().await.expect("shutdown");
}

/// Returns the WAL objects and bytes of the tails that the session's engine
/// and the position that reads start from store, without following the
/// session's newest published manifest. The engine must be idle.
fn stored_tails(namespace: &crate::Namespace<crate::Writable>) -> [Option<(u64, usize)>; 2] {
    let publisher = &namespace.session().publisher;
    let tail = |position: &loonfs_core::publish::WriterPosition| {
        (position.wal_tail_objects(), position.wal_tail_bytes())
    };
    let engine = publisher
        .engine
        .try_lock()
        .expect("no task has the engine")
        .stored_position();
    [
        engine.as_ref().map(tail),
        publisher.read_position.stored().as_deref().map(tail),
    ]
}

/// Checks that a fold of an idle session's tail leaves neither the engine
/// nor the position that reads start from storing the folded tail.
#[tokio::test]
async fn a_fold_of_an_idle_session_leaves_no_copy_of_the_folded_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store).await;
    assert!(
        stored_tails(&namespace)
            .iter()
            .all(|tail| tail.is_some_and(|(objects, _)| objects > 0)),
        "the commit is in both stored tails"
    );
    let folded = namespace.fold_wal().await.expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    assert_eq!(
        stored_tails(&namespace),
        [Some((0, 0)), Some((0, 0))],
        "neither the engine nor the read copy stores the folded tail"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a commit whose WAL put was in flight during a fold puts back
/// a position without the tail that the fold covered: once the commit has
/// finished, the engine and the position that reads start from store only
/// that commit's WAL object.
#[tokio::test]
async fn a_commit_that_puts_back_its_position_after_a_fold_stores_no_folded_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(blocking_publication_store(temp_dir.path(), &namespace_id));
    let (writer, namespace) = published_namespace(store.clone() as SharedStore).await;
    store.block_next();
    let (during, ()) = futures::join!(
        namespace.commit_candidate(CommitCandidate::new(create_directory_request(
            "during", "during"
        ))),
        async {
            store.wait_until_blocked().await;
            let folded = namespace.fold_wal().await.expect("fold");
            assert_eq!(folded.outcome, FoldWalOutcome::Published);
            store.release();
        }
    );
    during.expect("the publish succeeds");
    let [engine, read_copy] = stored_tails(&namespace);
    assert_eq!(
        engine.map(|(objects, _)| objects),
        Some(1),
        "the engine stores only the commit's WAL object"
    );
    assert_eq!(read_copy, engine, "the read copy stores the same tail");
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a fold that finds the session's engine locked, and that a
/// read's check follows, leaves the folded tail in the engine until the
/// engine's release, and that the release then brings both stored positions
/// up to the fold's manifest.
#[tokio::test]
async fn the_release_after_a_fold_brings_both_stored_positions_up_to_it() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store).await;
    let namespace_id = namespace.id().clone();
    let engine = namespace.session().publisher.lock_engine().await;
    let folded = bounded(Duration::from_secs(10), namespace.fold_wal())
        .await
        .expect("the fold doesn't wait for the engine")
        .expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    let crate::runtime_core::CheckedPosition::Confirmed(checked) = writer
        .core
        .checked_writer_position(&namespace_id, None)
        .await
        .expect("a read's check between the record and the release")
    else {
        panic!("the check confirms a position");
    };
    assert_eq!(
        checked.read_basis().basis().manifest_no(),
        folded.manifest_no
    );
    assert!(
        engine
            .stored_position()
            .is_some_and(|position| position.wal_tail_objects() > 0),
        "the fold found the engine locked"
    );
    drop(engine);
    assert_eq!(
        stored_tails(&namespace),
        [Some((0, 0)), Some((0, 0))],
        "the release brings both stored positions up to the fold's manifest"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a publication of the session's lane moves the publication's
/// check onto the position that reads start from, so a read with a freshness
/// limit that the position's own check is past sends no request.
#[tokio::test]
async fn a_publication_of_the_lane_saves_the_next_reads_check() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let clock = Arc::new(ManualClock::new(1_000_000));
    let writer = crate::LoonFs::builder_with_store(
        recording.clone() as SharedStore,
        crate::Context::Service,
    )
    .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
    .config(crate::RuntimeConfig {
        min_publish_interval_ms: 0,
        max_staleness_ms: 1_000,
        ..crate::RuntimeConfig::default()
    })
    .monotonic_timer(clock.clone())
    .build()
    .await
    .expect("build writer")
    .with_actor(loonfs_test_support::test_actor());
    let namespace = publish_once_into_each(
        &writer,
        &[NamespaceId::parse("demo").expect("valid namespace id")],
    )
    .await
    .pop()
    .expect("one namespace");
    let namespace_id = namespace.id().clone();
    clock.advance_ms(1_000);
    let published = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .set_retention_window(Some(
            crate::RetentionWindow::new(2 * crate::GC_GRACE_WINDOW_MS)
                .expect("a window longer than the grace window"),
        ))
        .await
        .expect("change the window");
    assert_eq!(
        published.retention_window_ms,
        Some(2 * crate::GC_GRACE_WINDOW_MS)
    );
    let current = current_manifest_no(recording.as_ref(), &namespace_id).await;
    assert_eq!(
        Some(current),
        writer
            .core
            .writer_position(&namespace_id)
            .map(|position| position.read_basis().basis().manifest_no()),
        "the position moves onto the publication's manifest"
    );

    recording.reset();
    namespace.stat("/").await.expect("stat the root");
    assert_eq!(
        recording.take(),
        [],
        "the read takes the publication's check"
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a fenced session keeps no position, so reads in its runtime
/// stop starting from the head it last published.
#[tokio::test]
async fn a_fenced_session_keeps_no_read_position() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store")) as SharedStore;
    let (writer, namespace) = published_namespace(store.clone()).await;
    let rival = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
        .build()
        .await
        .expect("rival")
        .with_actor(loonfs_test_support::test_actor());
    rival
        .open_namespace(namespace.id())
        .await
        .expect("open namespace")
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "rival", "rival",
        )))
        .await
        .expect("the rival takes over the namespace");
    assert!(
        namespace
            .session()
            .publisher
            .read_position
            .current()
            .is_some(),
        "the session hasn't found the fence yet"
    );
    let fenced = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "fenced", "fenced",
        )))
        .await
        .expect_err("the old session is fenced");
    assert_eq!(fenced.code(), ErrorCode::WriterFenced);
    assert!(namespace
        .session()
        .publisher
        .read_position
        .current()
        .is_none());
    assert!(writer.core.writer_position(namespace.id()).is_none());
    rival.shutdown().await.expect("rival shutdown");
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a read during an explicit fold keeps the position, and that
/// the fold then moves the position to its manifest.
///
/// The fold's manifest is durable before the answer to its put arrives, and
/// the publisher learns of the manifest only once the fold returns. A read
/// between the two starts from the position, although the fold's manifest has
/// already replaced the position's manifest in the store.
#[tokio::test]
async fn a_read_during_an_explicit_fold_keeps_the_read_position() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(HeldFoldAnswer::new(temp_dir.path(), &namespace_id));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer =
        test_writer_with_recorder(store.clone() as SharedStore, Arc::clone(&recorder)).await;
    let namespace = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id))
        .await
        .pop()
        .expect("one namespace");
    let before = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after a commit");
    let maintenance = writer.clone();
    store.hold_next();
    let handle = maintenance
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let (folded, ()) = futures::join!(handle.fold_wal(), async {
        store.wait_until_held().await;
        let from_position = reads_from(&recorder, "position");
        namespace.stat("/docs").await.expect("stat during the fold");
        assert_eq!(
            reads_from(&recorder, "position"),
            from_position + 1,
            "the read starts from the position"
        );
        assert!(
            writer.core.writer_position(&namespace_id).is_some(),
            "the read keeps the position"
        );
        store.release();
    });
    let folded = folded.expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::Published);
    let after = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after the fold");
    assert_eq!(after.read_basis().basis().manifest_no(), folded.manifest_no);
    assert_eq!(
        after.read_basis().head().seq,
        before.read_basis().head().seq
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks the same for the session's own fold, which the publish that
/// crosses the fold threshold starts.
#[tokio::test]
async fn a_read_during_a_session_fold_keeps_the_read_position() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(HeldFoldAnswer::new(temp_dir.path(), &namespace_id));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer =
        test_writer_with_recorder(store.clone() as SharedStore, Arc::clone(&recorder)).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    loonfs_core::test_support::NamespaceFixture::new(
        store.as_ref(),
        &namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("fold-seed").expect("valid writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(FOLD_AT_WAL_OBJECTS.get() - 1)
    .await
    .expect("seed the WAL tail below the fold threshold");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    // The fold waits for a permit until the gate is armed, so the gate holds
    // the answer to the fold's manifest put and nothing else.
    let permits = hold_every_fold_permit(&writer).await;
    let committed = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "cross-threshold",
            "docs",
        )))
        .await
        .expect("publish across the fold threshold");
    wait_for_fold_waiters(&writer, 1).await;
    store.hold_next();
    drop(permits);
    store.wait_until_held().await;
    let from_position = reads_from(&recorder, "position");
    namespace.stat("/docs").await.expect("stat during the fold");
    assert_eq!(
        reads_from(&recorder, "position"),
        from_position + 1,
        "the read starts from the position"
    );
    assert!(
        writer.core.writer_position(&namespace_id).is_some(),
        "the read keeps the position"
    );
    store.release();
    namespace.wait_for_fold().await.expect("fold");
    let after = writer
        .core
        .writer_position(&namespace_id)
        .expect("a position after the fold");
    assert_eq!(after.read_basis().head().seq, committed.committed_seq);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that an open session that hasn't committed keeps the cached head
/// across a fold in its runtime that finds the manifest current, so the next
/// read sends no request. The open's claim writes the session's fence to
/// the WAL, so the session's first fold folds the fence, and its second
/// fold finds the manifest current.
#[tokio::test]
async fn a_fold_that_finds_the_manifest_current_keeps_an_unused_sessions_cached_head() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let writer = test_writer_with_interval(recording.clone() as SharedStore, 0).await;
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let fence = namespace.fold_wal().await.expect("fold the claim's fence");
    assert_eq!(fence.outcome, FoldWalOutcome::Published);
    let folded = namespace.fold_wal().await.expect("fold");
    assert_eq!(folded.outcome, FoldWalOutcome::AlreadyCurrent);

    recording.reset();
    namespace.stat("/").await.expect("stat the root");
    assert_eq!(recording.take(), [], "the read starts from the cached head");
    writer.shutdown().await.expect("shutdown");
}

/// Returns a writer over `store` whose reads take the cached head for a
/// minute, on a timer that doesn't move, so an eventual read never checks
/// the head that an earlier read cached.
async fn writer_with_a_long_staleness(store: SharedStore) -> crate::LoonFs<crate::Writable> {
    crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            max_staleness_ms: 60_000,
            ..crate::RuntimeConfig::default()
        })
        .monotonic_timer(Arc::new(ManualClock::new(1_000_000)))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

/// Waits until the session of `namespace` has no writer epoch.
async fn wait_for_the_epoch_to_end(namespace: &crate::Namespace<crate::Writable>) {
    bounded(Duration::from_secs(10), async {
        while matches!(
            *namespace.session().publisher.lane.session_status().lock(),
            WriterSessionStatus::Acquired { .. }
        ) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the session loses its epoch");
}

/// Checks that a read after a commit's acknowledgement sees the commit when
/// the session lost its epoch while the commit's WAL put was in flight: a
/// fold's manifest put has an unknown outcome, so the session has no
/// position, and a read that starts then loads the namespace. The load
/// waits for the namespace's head gate, which the commit's turn keeps across
/// its WAL put, so the read can't cache a head below the commit. That read
/// returns the commit, and so does a read after the acknowledgement, which
/// takes the cached head.
#[tokio::test(start_paused = true)]
async fn a_read_after_a_commit_acknowledged_without_the_epoch_sees_the_commit() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(FailStore::new(
        blocking_publications(
            loonfs_test_support::stores::MemoryStore::new(
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            ),
            &namespace_id,
        ),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost manifest acknowledgment".to_owned()),
    ));
    let writer = writer_with_a_long_staleness(store.clone() as SharedStore).await;
    let namespace = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id))
        .await
        .pop()
        .expect("one namespace");

    store.inner().block_next();
    let committing = namespace.clone();
    let commit = tokio::spawn(async move {
        committing
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "during", "during",
            )))
            .await
    });
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the commit reaches its WAL put");
    store.fail_next(1);
    assert_eq!(
        namespace
            .fold_wal()
            .await
            .expect_err("the fold's outcome is unknown")
            .code(),
        ErrorCode::OutcomeUnknown
    );
    wait_for_the_epoch_to_end(&namespace).await;
    let mut read = std::pin::pin!(namespace.stat("/during"));
    // The store answers at once and only the commit's WAL put is parked, so
    // a read that stays pending under the paused clock waits for the gate.
    assert!(
        bounded(Duration::from_secs(3_600), read.as_mut())
            .await
            .is_err(),
        "the read's load waits for the commit's turn"
    );
    store.inner().release();
    let (committed, read) = futures::join!(bounded(Duration::from_secs(10), commit), read);
    committed
        .expect("the commit settles")
        .expect("join the commit")
        .expect("the commit is acknowledged");
    read.expect("the read that waited for the commit sees the commit");
    namespace
        .stat("/during")
        .await
        .expect("the read after the acknowledgement sees the commit");
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a read after the acknowledgement of a window change whose
/// manifest put succeeds after the session lost its epoch to a commit's WAL
/// put with an unknown outcome reads the change's manifest or a later one,
/// though a read before the acknowledgement cached a head below the
/// manifest. That earlier read waits for the commit's turn to end, because
/// the session has no position and every turn keeps the namespace's head
/// gate.
#[tokio::test]
async fn a_read_after_a_publication_acknowledged_without_the_epoch_sees_the_publication() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(FailStore::new(
        BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost WAL acknowledgment".to_owned()),
    ));
    let writer = writer_with_a_long_staleness(store.clone() as SharedStore).await;
    let namespace = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id))
        .await
        .pop()
        .expect("one namespace");
    let before = current_manifest_no(store.as_ref(), &namespace_id).await;

    store.inner().block_next();
    let changing = namespace.clone();
    let change = tokio::spawn(async move {
        changing
            .set_retention_window(Some(
                crate::RetentionWindow::new(2 * crate::GC_GRACE_WINDOW_MS)
                    .expect("a window longer than the grace window"),
            ))
            .await
    });
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the window change reaches its manifest put");
    store.fail_next(1);
    let committing = namespace.clone();
    let commit = tokio::spawn(async move {
        committing
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "lost", "lost",
            )))
            .await
    });
    wait_for_the_epoch_to_end(&namespace).await;
    namespace.stat("/").await.expect("stat the root");
    store.inner().release();
    bounded(Duration::from_secs(10), change)
        .await
        .expect("the window change settles")
        .expect("join the window change")
        .expect("the window change is acknowledged");
    let read = writer
        .core
        .current_read_context(&namespace_id, crate::Consistency::Eventual)
        .await
        .expect("the read after the acknowledgement");
    assert!(
        read.read_basis().basis().manifest_no() > before,
        "the read is on the window change's manifest or later"
    );
    let _ = bounded(Duration::from_secs(10), commit)
        .await
        .expect("the commit settles");
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a session that records its end drops the namespace's cached
/// head even when the slot has no position, so the next `eventual` read sees
/// the commits of the writer that fenced it.
///
/// A window change parks at its manifest put with the lane. A commit's WAL
/// put is refused, which empties the slot and keeps the epoch, and a read
/// then caches the namespace's head. Another writer claims the namespace and
/// commits, and the parked put loses to the claim, so core records the fence
/// during the publication while the slot is empty, and the lane's release
/// sees it.
#[tokio::test]
async fn a_fence_found_with_an_empty_slot_drops_the_cached_head() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(FailStore::new(
        BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::PermissionDenied("refused WAL put".to_owned()),
    ));
    let writer = writer_with_a_long_staleness(store.clone() as SharedStore).await;
    let namespace = publish_once_into_each(&writer, std::slice::from_ref(&namespace_id))
        .await
        .pop()
        .expect("one namespace");

    store.inner().block_next();
    let changing = namespace.clone();
    let change = tokio::spawn(async move {
        changing
            .set_retention_window(Some(
                crate::RetentionWindow::new(2 * crate::GC_GRACE_WINDOW_MS)
                    .expect("a window longer than the grace window"),
            ))
            .await
    });
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the window change reaches its manifest put");
    store.fail_next(1);
    namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "refused", "refused",
        )))
        .await
        .expect_err("the WAL put is refused");
    assert!(namespace.session().publisher.read_position.is_empty());
    namespace.stat("/").await.expect("a read caches the head");

    let rival =
        crate::LoonFs::builder_with_store(store.clone() as SharedStore, crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
            .build()
            .await
            .expect("rival")
            .with_actor(loonfs_test_support::test_actor());
    let rival_commit = rival
        .open_namespace(&namespace_id)
        .await
        .expect("the rival claims")
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "rival", "rival",
        )))
        .await
        .expect("the rival commits");
    store.inner().release();
    let changed = bounded(Duration::from_secs(10), change)
        .await
        .expect("the window change settles")
        .expect("join the window change");
    assert_matches!(changed, Err(Error::Core(CoreError::WriterFenced(_))));

    let entry = namespace
        .stat("/rival")
        .await
        .expect("the read after the fence sees the rival's commit");
    assert_eq!(entry.head_seq, rival_commit.committed_seq);
    rival.shutdown().await.expect("rival shutdown");
    writer.shutdown().await.expect("shutdown");
}

/// The store under [`ReplacedView`]: every object reports an ancient age, so
/// a collection deletes the segments that only a replaced manifest lists, a
/// segment read can be held, and requests can be made to fail.
type ReplacedViewStore =
    FailStore<BlockingStore<loonfs_test_support::stores::MetadataMapStore<LocalFsStore>>>;

/// A writer whose namespace's bindings span several segments, which a
/// compaction then replaces, so that a batch held on a binding segment
/// finds the segment missing once a collection deletes it.
///
/// Once `armed`, every manifest request after a WAL put fails.
struct ReplacedView {
    _temp_dir: tempfile::TempDir,
    namespace_id: NamespaceId,
    armed: Arc<std::sync::atomic::AtomicBool>,
    /// The key of the last segment that a request started to read.
    last_segment_read: Arc<std::sync::Mutex<Option<String>>>,
    store: Arc<ReplacedViewStore>,
    timer: Arc<ManualClock>,
    recorder: Arc<DefaultMetricsRecorder>,
    writer: crate::LoonFs<crate::Writable>,
    namespace: crate::Namespace<crate::Writable>,
    publisher: NamespacePublisher,
}

impl ReplacedView {
    async fn new() -> Self {
        use crate::MetadataCache;
        use loonfs_test_support::stores::MetadataMapStore;
        use loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS;

        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
        let armed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let last_segment_read = Arc::new(std::sync::Mutex::new(None));
        let put = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (wal, manifests) = (
            wal_prefix(&namespace_id),
            metadata_manifest_prefix(&namespace_id),
        );
        let store = Arc::new(FailStore::matching(
            BlockingStore::new(
                MetadataMapStore::aged(
                    LocalFsStore::new(temp_dir.path()).expect("store"),
                    KeyPredicate::any(),
                ),
                KeyPredicate::metadata_segment(),
                OperationSelector::Read,
            ),
            {
                let (armed, put) = (Arc::clone(&armed), Arc::clone(&put));
                let last_segment_read = Arc::clone(&last_segment_read);
                let segments = KeyPredicate::metadata_segment();
                move |operation| {
                    if segments.matches(operation.key())
                        && OperationSelector::Read.matches(operation.kind())
                    {
                        *last_segment_read.lock().expect("segment read") =
                            Some(operation.key().to_owned());
                    }
                    if !armed.load(AtomicOrdering::SeqCst) {
                        return false;
                    }
                    if operation.key().starts_with(&wal)
                        && matches!(
                            operation.kind(),
                            OperationKind::Put {
                                mode: PutMode::CreateIfAbsent,
                                ..
                            }
                        )
                    {
                        put.store(true, AtomicOrdering::SeqCst);
                        return false;
                    }
                    put.load(AtomicOrdering::SeqCst) && operation.key().starts_with(&manifests)
                }
            },
            InjectedError::Transport("manifests unavailable".to_owned()),
        ));
        store.fail_all();
        let timer = Arc::new(ManualClock::new(1_000_000));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        // The writer keeps no segment block, so each plan reads its bindings
        // from the store.
        let writer = crate::LoonFs::builder_with_store(
            store.clone() as SharedStore,
            crate::Context::Service,
        )
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            max_staleness_ms: 60_000,
            ..crate::RuntimeConfig::default()
        })
        .metrics_recorder(recorder.clone())
        .monotonic_timer(timer.clone())
        .metadata_cache(MetadataCache::builder().max_segment_bytes(0).build())
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        for index in 0..2 * DEFAULT_MAX_DELTA_RUNS.get() {
            namespace
                .create_directory(&format!("/note-{index}"))
                .await
                .expect("commit");
            namespace.fold_wal().await.expect("fold");
        }
        let publisher = namespace.session().publisher.clone();
        Self {
            _temp_dir: temp_dir,
            namespace_id,
            armed,
            last_segment_read,
            store,
            timer,
            recorder,
            writer,
            namespace,
            publisher,
        }
    }

    /// Drops the session's view, so the next batch loads its view from the
    /// store, and returns the position that the session kept before.
    async fn drop_view(&self) -> loonfs_core::publish::WriterPosition {
        let position = self
            .publisher
            .lock_engine()
            .await
            .writer_position()
            .expect("the session's position");
        self.writer
            .mode
            .publisher
            .drop_session_view(&self.namespace_id)
            .await;
        position
    }

    /// Releases the publication permits in `slots`, waits until the batch
    /// that the worker takes holds a binding segment's read, and returns the
    /// segment's key.
    async fn hold_segment_read(&self, slots: Vec<BudgetPermit<'_>>) -> String {
        self.store.inner().block_next();
        drop(slots);
        bounded(
            Duration::from_secs(10),
            self.store.inner().wait_until_blocked(),
        )
        .await
        .expect("the batch reads a binding segment");
        self.last_segment_read
            .lock()
            .expect("segment read")
            .clone()
            .expect("the held read is a segment's")
    }

    /// Publishes a compaction from `position` through the session's lane,
    /// with the store's own ages, and runs a collection that deletes the
    /// replaced segments, `held` among them.
    async fn replace_view(&self, position: &loonfs_core::publish::WriterPosition, held: &str) {
        use loonfs_test_support::stores::MetadataMapStore;

        let now_ms = loonfs_core::limits::GC_GRACE_WINDOW_MS + 1;
        let compacted = loonfs_core::NamespaceWriterEngine::writer(
            loonfs_core::test_support::namespace_store(
                self.store.inner().inner().inner(),
                &self.namespace_id,
            ),
            loonfs_test_support::ids::writer_id("writer-a"),
        )
        .compact_in_lane(position, &self.publisher.lane)
        .await
        .expect("compact");
        assert_matches!(
            compacted,
            loonfs_core::CompactionUnitOutcome::Published { .. }
        );
        let recent = MetadataMapStore::new(
            self.store.inner().inner(),
            KeyPredicate::manifest(&self.namespace_id),
            move |mut metadata| {
                metadata.last_modified_at_ms = Some(now_ms - 1_000);
                metadata
            },
        );
        loonfs_core::test_support::namespace_store(&recent, &self.namespace_id)
            .gc(&WriterAt {
                writer_id: loonfs_test_support::ids::writer_id("collector"),
                now_ms,
            }
            .clock())
            .await
            .expect("collection");
        assert!(
            self.store
                .inner()
                .inner()
                .inner()
                .head(held)
                .await
                .expect("head the held segment")
                .is_none(),
            "the collection deleted the segment that the batch reads"
        );
    }
}

/// Checks that a read after a commit's acknowledgement sees the commit when
/// the commit's WAL put succeeded beside a request that found a segment of
/// the batch's view missing, so the session kept no position. A read before
/// the batch caches a head below the commit, and the engine's release drops
/// it, as every release does (see `NamespacePublisher::release_engine`).
/// The other request's second attempt fails its load, so nothing restores a
/// position before the commit is acknowledged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_after_a_commit_beside_a_replaced_view_sees_the_commit() {
    let fixture = ReplacedView::new().await;
    let position = fixture.drop_view().await;
    let (writer, namespace) = (&fixture.writer, &fixture.namespace);

    // `/a-fresh` sorts before every binding, so its plan reads no segment,
    // and `/note-0`'s plan reads the bindings that the compaction drops.
    let slots = hold_every_publication_permit(writer).await;
    let commit = |commit_id: &'static str, path: &'static str| {
        let namespace = namespace.clone();
        tokio::spawn(async move {
            namespace
                .commit_candidate(CommitCandidate::new(create_directory_request(
                    commit_id, path,
                )))
                .await
        })
    };
    let fresh = commit("fresh", "a-fresh");
    let lookup = commit("lookup", "note-0");
    bounded(
        Duration::from_secs(10),
        wait_for_queued_candidates(&fixture.publisher, 2),
    )
    .await
    .expect("both requests queued");
    namespace.stat("/").await.expect("a read before the batch");
    let primed = writer
        .core
        .head_and_wal_tail_cache()
        .get_head(&fixture.namespace_id)
        .expect("the read caches the head")
        .read_basis()
        .head()
        .seq;
    let held = fixture.hold_segment_read(slots).await;
    fixture.replace_view(&position, &held).await;
    fixture.armed.store(true, AtomicOrdering::SeqCst);
    fixture.store.inner().release();
    let committed = bounded(Duration::from_secs(10), fresh)
        .await
        .expect("the commit settles")
        .expect("join the commit")
        .expect("the commit is acknowledged");
    assert!(
        primed < committed.committed_seq,
        "the cached head is below the commit"
    );
    let failed = bounded(Duration::from_secs(10), lookup)
        .await
        .expect("the other request settles")
        .expect("join the other request")
        .expect_err("the other request's second load fails");
    assert_matches!(failed, Error::Core(CoreError::Store { .. }));
    fixture.armed.store(false, AtomicOrdering::SeqCst);
    assert_eq!(
        namespace.last_published_seq(),
        Some(committed.committed_seq)
    );
    namespace
        .stat("/a-fresh")
        .await
        .expect("the read after the acknowledgement sees the commit");
    fixture.writer.shutdown().await.expect("shutdown");
}

/// Checks what happens when an accepted commit's content proof expires in
/// the batch where a request behind it finds a segment of the batch's view
/// missing. The request's `manifest_replaced` was planned behind an accepted
/// commit, so it depends on the batch, and the batch, which sends no put,
/// leaves the request out in place of that error. The request goes back to
/// the queue, and the worker takes it as a batch of its own, which plans it
/// from the manifest that replaced the view's and commits it. The expired
/// commit gets its own error, and no request gets a result planned from the
/// replaced manifest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replaced_view_found_behind_an_expired_proof_goes_back_to_the_queue() {
    use super::merges::{admit_all, recv_error};
    use super::publication_clock::expiring_put;

    let fixture = ReplacedView::new().await;
    let (writer, namespace) = (&fixture.writer, &fixture.namespace);
    // The proof expires a minute from now, and the clock moves two minutes
    // while the batch reads a segment, after the batch's admission.
    let expiring = expiring_put(
        fixture.store.as_ref(),
        writer,
        &fixture.publisher,
        "a-expiring",
        writer.core.now_ms() + 60_000,
    )
    .await;
    let position = fixture.drop_view().await;
    let batches_before = counter(&fixture.recorder, "loonfs.publisher.batches");

    // `/a-expiring` sorts before every binding, so its plan reads no
    // segment, and the plan of `/note-0/child` reads the bindings that the
    // compaction drops.
    let slots = hold_every_publication_permit(writer).await;
    let [expired, lookup] = admit_all(
        &fixture.publisher,
        [
            expiring,
            CommitCandidate::new(create_directory_request("lookup", "note-0/child")),
        ],
    );
    let held = fixture.hold_segment_read(slots).await;
    fixture.timer.advance_ms(120_000);
    fixture.replace_view(&position, &held).await;
    fixture.store.inner().release();

    assert_eq!(
        recv_error(expired).await.code(),
        ErrorCode::ContentNotPrepared
    );
    let committed = recv_commit(lookup, "the lookup").await;
    assert_eq!(
        counter(&fixture.recorder, "loonfs.publisher.batches") - batches_before,
        2,
        "the lookup went back to the queue and the worker took it again"
    );
    namespace
        .stat("/note-0/child")
        .await
        .expect("the read sees the lookup's directory");
    assert_eq!(
        namespace.last_published_seq(),
        Some(committed.committed_seq)
    );
    fixture.writer.shutdown().await.expect("shutdown");
}
