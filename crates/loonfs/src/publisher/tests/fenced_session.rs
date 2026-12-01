//! Admission and task ownership after a writer session is fenced.

use super::*;
use crate::{ExecutionBudgetStats, LoonFs, Namespace, Writable};

/// Returns writer A's runtime, its handle of a session that writer B has
/// since superseded, and the recorder of writer A's metrics.
async fn superseded_session(
    store: SharedStore,
) -> (
    LoonFs<Writable>,
    Namespace<Writable>,
    Arc<DefaultMetricsRecorder>,
) {
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .execution_budget(
            ExecutionBudget::builder()
                .max_concurrent_publications(NonZeroUsize::MIN)
                .build(),
        )
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("fenced").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let namespace = writer.open_namespace(&namespace_id).await.expect("open");
    namespace
        .create_directory("/first")
        .await
        .expect("first writer");
    writer.drain().await.expect("first publication ends");
    let rival = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
        .build()
        .await
        .expect("rival")
        .with_actor(loonfs_test_support::test_actor());
    rival
        .open_namespace(&namespace_id)
        .await
        .expect("rival session")
        .create_directory("/second")
        .await
        .expect("take over");
    rival.shutdown().await.expect("rival shutdown");
    (writer, namespace, recorder)
}

async fn discover_fence(namespace: &Namespace<Writable>) -> Error {
    let error = namespace
        .commit_candidate(CommitCandidate::new(create_directory_request(
            "discover", "discover",
        )))
        .await
        .expect_err("discover the fence");
    assert_eq!(error.code(), ErrorCode::WriterFenced);
    assert!(matches!(
        namespace.session_status().end(),
        Some(SessionEnd::Fenced(_))
    ));
    error
}

fn assert_no_work(publisher: &NamespacePublisher) {
    let state = publisher.lock_state();
    assert!(state.queue.is_empty());
    assert!(state.in_flight.is_empty());
    assert!(state.worker.is_none());
    assert!(state.fold.is_none());
    assert!(state.compaction.is_none());
    assert_eq!(state.next_task_id, 0);
}

async fn assert_old_handle_refuses_submission(delete: bool) {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (writer, old, _) = superseded_session(store.clone()).await;
    let first_error = discover_fence(&old).await;
    writer.drain().await.expect("fenced work ends");
    let publisher = &old.session().publisher;
    let replacement = writer.open_namespace(old.id()).await.expect("replacement");
    assert!(!Arc::ptr_eq(
        &publisher.state,
        &replacement.session().publisher.state
    ));
    let capacity = writer.execution_budget().publication_permit().await;
    let before = writer.execution_budget().stats();
    let usage = publisher.context.admission.namespace_usage(old.id());
    let requests = store.counts();
    let mut submission = Box::pin(async {
        if delete {
            old.delete().await.map(|_| ())
        } else {
            old.commit_candidate(CommitCandidate::new(create_directory_request(
                "late", "late",
            )))
            .await
            .map(|_| ())
        }
    });
    let error = match futures::poll!(submission.as_mut()) {
        std::task::Poll::Ready(Err(error)) => error,
        other => panic!("expected an immediate fencing error, got {other:?}"),
    };
    assert_eq!(error.to_error_response(), first_error.to_error_response());
    assert_eq!(publisher.context.admission.namespace_usage(old.id()), usage);
    assert_eq!(writer.execution_budget().stats(), before);
    assert_eq!(store.counts(), requests);
    assert_no_work(publisher);
    bounded(Duration::from_secs(10), writer.shutdown())
        .await
        .expect("shutdown completes")
        .expect("shutdown");
    assert_no_work(publisher);
    assert_no_work(&replacement.session().publisher);
    assert_eq!(writer.execution_budget().stats(), before);
    drop(capacity);
    assert_eq!(
        writer.execution_budget().stats(),
        ExecutionBudgetStats::default()
    );
}

/// Checks that a fenced session keeps its fence through a close and through
/// the runtime's shutdown. Its status names the fence, and a commit through
/// its handle returns the `writer_fenced` that found the fence.
#[tokio::test]
async fn a_fenced_session_keeps_its_fence_through_a_close_and_a_shutdown() {
    for shut_down in [false, true] {
        let directory = tempdir().expect("tempdir");
        let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let (writer, old, _) = superseded_session(store).await;
        let fence = discover_fence(&old).await;
        if shut_down {
            writer.shutdown().await.expect("shutdown");
        } else {
            assert!(old.clone().close().await.fenced);
        }
        assert!(
            matches!(
                old.session_status(),
                NamespaceSessionStatus::Ended(SessionEnd::Fenced(_))
            ),
            "shut down {shut_down}"
        );
        let error = old
            .commit_candidate(CommitCandidate::new(create_directory_request(
                "late", "late",
            )))
            .await
            .expect_err("the fenced session refuses the commit");
        assert_eq!(
            error.to_error_response(),
            fence.to_error_response(),
            "shut down {shut_down}"
        );
        writer.shutdown().await.expect("shutdown");
    }
}

#[tokio::test]
async fn an_old_fenced_handle_refuses_a_commit_before_admission() {
    assert_old_handle_refuses_submission(false).await;
}

#[tokio::test]
async fn an_old_fenced_handle_refuses_a_delete_before_admission() {
    assert_old_handle_refuses_submission(true).await;
}

#[tokio::test]
async fn a_fenced_session_starts_no_fold_or_compaction() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (writer, old, _) = superseded_session(store.clone()).await;
    discover_fence(&old).await;
    writer.drain().await.expect("fenced work ends");
    let replacement = writer.open_namespace(old.id()).await.expect("replacement");
    let publisher = &old.session().publisher;
    let requests = store.counts();
    assert!(publisher.start_fold().is_none());
    publisher.start_compaction();
    assert_no_work(publisher);
    assert_eq!(store.counts(), requests);
    let maintenance = writer.clone();
    assert_eq!(
        maintenance
            .open_namespace(old.id())
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("explicit fold")
            .outcome,
        FoldWalOutcome::Published
    );
    assert_no_work(publisher);
    assert_no_work(&replacement.session().publisher);
    let requests = store.counts();
    let report = old.clone().close().await;
    assert!(report.fenced);
    assert_no_work(publisher);
    assert_eq!(store.counts(), requests);
    assert_eq!(replacement.session_status(), NamespaceSessionStatus::Open);
    writer.shutdown().await.expect("shutdown");
    assert_eq!(
        writer.execution_budget().stats(),
        ExecutionBudgetStats::default()
    );
}

#[tokio::test]
async fn a_fenced_session_cancels_its_compaction_unit_and_records_one_displacement() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (writer, old, recorder) = superseded_session(store).await;
    let publisher = &old.session().publisher;
    assert!(!publisher.stop.is_cancelled());
    assert_eq!(counter(&recorder, "loonfs.publisher.sessions_fenced"), 0);
    discover_fence(&old).await;
    assert!(
        publisher.stop.is_cancelled(),
        "the unit that found the fence cancelled the session's compaction"
    );
    // A later unit of the fenced session finds the same fence, and the
    // session's displacement stays recorded once.
    discover_fence(&old).await;
    assert_eq!(counter(&recorder, "loonfs.publisher.sessions_fenced"), 1);
    writer.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn a_candidate_charged_before_fencing_is_refused_at_queue_insertion() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (writer, old, _) = superseded_session(store).await;
    let publisher = &old.session().publisher;
    let candidate = PreparedCandidate::new(CommitCandidate::new(create_directory_request(
        "late", "late",
    )));
    let identity = candidate.candidate.semantic_identity(old.id());
    let permit = publisher
        .context
        .admission
        .acquire_candidate(old.id(), &candidate)
        .expect("admit before fencing");
    discover_fence(&old).await;
    writer.drain().await.expect("fenced work ends");
    let _replacement = writer.open_namespace(old.id()).await.expect("replacement");
    let (sender, _receiver) = oneshot::channel();
    let admission = publisher.admit(
        candidate.candidate.commit_id().clone(),
        candidate,
        identity,
        AdmittedWaiter::new(sender, &permit),
        0,
    );
    assert!(matches!(admission, Err(CoreError::WriterFenced(_))));
    drop(permit);
    assert_no_work(publisher);
    assert_eq!(
        publisher.context.admission.namespace_usage(old.id()),
        (0, 0)
    );
    assert_eq!(
        writer.execution_budget().stats(),
        ExecutionBudgetStats::default()
    );
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a commit queued behind the unit that finds the fence is
/// refused with the fence, that an open is refused while that work runs, and
/// that the fenced session leaves the table with its last handle.
#[tokio::test]
async fn a_fenced_session_refuses_its_queued_work_and_leaves_with_its_last_handle() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    ));
    let (writer, old, _) = superseded_session(store.clone()).await;
    let namespace_id = old.id().clone();
    let publisher = &old.session().publisher.clone();
    let engine = publisher.engine.lock().await;
    let mut discovery = Box::pin(discover_fence(&old));
    assert!(futures::poll!(discovery.as_mut()).is_pending());
    bounded(Duration::from_secs(10), async {
        while writer.execution_budget().stats().publications_running != 1 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("worker holds publication capacity");
    let mut queued_commit = Box::pin(old.commit_candidate(CommitCandidate::new(
        create_directory_request("queued", "queued"),
    )));
    assert!(futures::poll!(queued_commit.as_mut()).is_pending());
    assert_eq!(publisher.lock_state().queue.len(), 1);
    let mut capacity = Box::pin(writer.execution_budget().publication_permit());
    assert!(futures::poll!(capacity.as_mut()).is_pending());
    drop(engine);
    let first_error = discovery.await;
    let capacity = capacity.await;
    assert!(writer.mode.publisher.live_publisher(old.id()).is_some());
    assert_eq!(
        writer
            .open_namespace(old.id())
            .await
            .expect_err("queued work still belongs to old session")
            .code(),
        ErrorCode::WriterFenced
    );
    {
        let state = publisher.lock_state();
        assert_eq!(state.next_task_id, 0);
        assert!(state.fold.is_none());
        assert!(state.compaction.is_none());
        assert_eq!(state.queue.len(), 1);
    }
    let requests = store.counts();
    let mut shutdown = Box::pin(writer.shutdown());
    assert!(futures::poll!(shutdown.as_mut()).is_pending());
    drop(capacity);
    assert_eq!(
        queued_commit
            .await
            .expect_err("queued commit is fenced")
            .to_error_response(),
        first_error.to_error_response()
    );
    bounded(Duration::from_secs(10), shutdown)
        .await
        .expect("shutdown drains queued work")
        .expect("shutdown");
    assert_no_work(publisher);
    assert!(writer
        .mode
        .publisher
        .live_publisher(&namespace_id)
        .is_some());
    drop(old);
    assert!(writer
        .mode
        .publisher
        .live_publisher(&namespace_id)
        .is_none());
    assert_eq!(store.counts(), requests);
    assert_eq!(
        publisher.context.admission.namespace_usage(&namespace_id),
        (0, 0)
    );
    assert_eq!(
        writer.execution_budget().stats(),
        ExecutionBudgetStats::default()
    );
}

/// Checks that a fold of a session that another writer displaced loses its
/// manifest put to that writer's claim, returns `writer_fenced` without
/// building again, cancels the session's compaction, and records one
/// displacement.
#[tokio::test]
async fn a_fold_that_loses_its_put_to_a_claim_is_fenced_and_records_one_displacement() {
    let directory = tempdir().expect("tempdir");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let (writer, old, recorder) = superseded_session(store).await;
    let publisher = &old.session().publisher;
    let error = old.fold_wal().await.expect_err("the fold loses its put");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
    assert!(publisher.stop.is_cancelled());
    assert_eq!(counter(&recorder, "loonfs.publisher.sessions_fenced"), 1);
    writer.shutdown().await.expect("shutdown");
}

/// Checks that a compaction unit of a session that another writer
/// displaced, planned from the session's position, loses its manifest put
/// to that writer's claim, returns `writer_fenced`, cancels the session's
/// compaction, and records one displacement.
#[tokio::test]
async fn a_compaction_unit_that_loses_its_put_to_a_claim_is_fenced_and_records_one_displacement() {
    let directory = tempdir().expect("tempdir");
    let store: SharedStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .metrics_recorder(recorder.clone())
        .config(crate::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..crate::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_id = NamespaceId::parse("fenced-unit").expect("namespace id");
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("create");
    let old = writer.open_namespace(&namespace_id).await.expect("open");
    for index in 0..loonfs_types::format::segment_blocks::DEFAULT_MAX_DELTA_RUNS.get() + 2 {
        old.create_directory(&format!("/d{index}"))
            .await
            .expect("commit");
        old.fold_wal().await.expect("fold");
    }
    writer.drain().await.expect("drain");
    let rival = LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-b"))
        .build()
        .await
        .expect("rival")
        .with_actor(loonfs_test_support::test_actor());
    rival
        .open_namespace(&namespace_id)
        .await
        .expect("rival session")
        .create_directory("/rival")
        .await
        .expect("take over");
    rival.shutdown().await.expect("rival shutdown");
    let publisher = &old.session().publisher;
    let error = old
        .maintain_metadata_while_due(&crate::MaintenanceCancellation::new())
        .await
        .expect_err("the unit loses its put");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
    assert_eq!(
        crate::test_support::compactions(&recorder, "failed"),
        1,
        "the compaction unit failed, not a fold"
    );
    assert!(publisher.stop.is_cancelled());
    assert_eq!(counter(&recorder, "loonfs.publisher.sessions_fenced"), 1);
    writer.shutdown().await.expect("shutdown");
}
