//! The per-namespace handle: opening, sharing, closing, dropping, epochs,
//! and the read-only mode.

use crate::common::{block_on, data_wal_put_for, expect_code, writer_epoch};
use loonfs::test_support::writer;
use loonfs::{
    CloseNamespaceReport, ClosedSession, CreateNamespaceOptions, ErrorCode, LoonFs,
    NamespaceDiagnostics, NamespaceId, NamespaceSessionStatus, RetentionWindow, RuntimeConfig,
    SessionEnd, SharedObjectStore, Writable,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::clock::bounded;
use loonfs_test_support::stores::{
    request_lines, BlockingStore, FailStore, InjectedError, KeyPredicate, OperationSelector,
    RecordedOperation, RecordingStore,
};
use std::sync::{Arc, Barrier};
use std::time::Duration;
use tempfile::tempdir;

async fn create_namespace(writer: &LoonFs<Writable>, namespace_id: &NamespaceId) {
    writer
        .create_namespace(namespace_id)
        .await
        .expect("create namespace");
}

/// Returns the namespace's state in the store, read by a new runtime with
/// nothing cached.
async fn stored_state(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
) -> NamespaceDiagnostics {
    writer(store.clone(), "stored-state")
        .await
        .maintenance()
        .diagnostics(namespace_id)
        .await
        .expect("namespace diagnostics")
}

#[tokio::test]
async fn a_namespace_created_without_a_window_has_the_runtimes_default_window() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create store"));
    let default_window_ms = RetentionWindow::new(30 * 86_400_000).ok();
    let own_window_ms = RetentionWindow::new(86_400_000).ok();
    let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("default-window"))
        .config(RuntimeConfig {
            default_retention_window_ms: default_window_ms,
            ..RuntimeConfig::default()
        })
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    for (name, requested, expected) in [
        ("defaulted", None, default_window_ms),
        ("own", own_window_ms, own_window_ms),
    ] {
        let namespace_id = NamespaceId::parse(name).expect("namespace id");
        writer
            .create_namespace_with_options(
                &namespace_id,
                &CreateNamespaceOptions {
                    retention_window_ms: requested,
                    ..CreateNamespaceOptions::default()
                },
            )
            .await
            .expect("create namespace");
        let metadata = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .strong()
            .metadata()
            .await
            .expect("namespace metadata");
        assert_eq!(
            metadata.retention_window_ms,
            expected.map(RetentionWindow::get),
            "{name}"
        );
    }
    assert_eq!(
        writer
            .capabilities()
            .limits
            .get(loonfs_types::LIMIT_NAMESPACE_DEFAULT_RETENTION_WINDOW_MS)
            .copied(),
        default_window_ms.map(RetentionWindow::get),
        "the runtime advertises the window that a namespace created without one receives"
    );

    let short = serde_json::from_value::<RuntimeConfig>(serde_json::json!({
        "default_retention_window_ms": loonfs::GC_GRACE_WINDOW_MS - 1
    }))
    .expect_err("a default window shorter than the grace window doesn't decode");
    assert!(
        short.to_string().contains("shorter than the grace window"),
        "{short}"
    );
}

/// Checks that the open of a new session claims the namespace: the open puts
/// the claim manifest at the next manifest number with the next writer epoch
/// and puts its fence at the first WAL number, and the first commit after the
/// open puts only its own WAL object and keeps the epoch.
#[tokio::test]
async fn opening_claims_the_epoch_and_the_first_commit_sends_only_its_wal_put() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        KeyPredicate::any(),
    ));
    let store: SharedObjectStore = recording.clone();
    let writer = writer(store.clone(), "claiming-open").await;
    let namespace_id = NamespaceId::parse("claiming-open").expect("namespace id");
    create_namespace(&writer, &namespace_id).await;
    let created = writer_epoch(&store, &namespace_id).await;
    let created_manifest_no = stored_state(&store, &namespace_id)
        .await
        .current_manifest_no
        .expect("the created namespace has a manifest");
    let claim_manifest = loonfs_objectstore::keys::metadata_manifest_object(
        &namespace_id,
        &created_manifest_no
            .successor()
            .expect("next manifest number"),
    );
    let puts = |operations: &[RecordedOperation]| {
        operations
            .iter()
            .filter_map(|operation| match operation {
                RecordedOperation::Put { key, .. } => Some(key.clone()),
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    recording.reset();
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let operations = recording.take();
    assert_eq!(
        puts(&operations),
        vec![
            claim_manifest,
            crate::common::wal_key(&namespace_id, loonfs_types::WalNo(1)),
        ],
        "the open puts the claim manifest and then the fence: {operations:?}"
    );
    assert_eq!(writer_epoch(&store, &namespace_id).await, created + 1);

    recording.reset();
    namespace
        .create_directory("/first")
        .await
        .expect("first publish");
    let operations = recording.take();
    let commit_wal = crate::common::wal_key(&namespace_id, loonfs_types::WalNo(2));
    assert!(
        matches!(
            operations.as_slice(),
            [RecordedOperation::Put {
                key,
                mode: loonfs_objectstore::PutMode::CreateIfAbsent,
                ..
            }] if *key == commit_wal
        ),
        "the first commit after the open sends its WAL put and no claim: {operations:?}"
    );
    assert_eq!(writer_epoch(&store, &namespace_id).await, created + 1);
}

#[tokio::test]
async fn concurrent_opens_share_one_session_and_one_epoch() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create store"));
    let writer = writer(store.clone(), "shared-open").await;
    let namespace_id = NamespaceId::parse("shared-open").expect("namespace id");
    create_namespace(&writer, &namespace_id).await;
    let created = writer_epoch(&store, &namespace_id).await;
    let barrier = Arc::new(Barrier::new(8));

    let namespaces = std::thread::scope(|scope| {
        let openers = (0..8)
            .map(|_| {
                let writer = writer.clone();
                let namespace_id = namespace_id.clone();
                let barrier = Arc::clone(&barrier);
                scope.spawn(move || {
                    barrier.wait();
                    block_on(writer.open_namespace(&namespace_id)).expect("open namespace")
                })
            })
            .collect::<Vec<_>>();
        openers
            .into_iter()
            .map(|opener| opener.join().expect("join opener"))
            .collect::<Vec<_>>()
    });

    for (index, namespace) in namespaces.iter().enumerate() {
        namespace
            .create_directory(&format!("/from-{index}"))
            .await
            .expect("every handle publishes through the shared session");
    }
    assert_eq!(writer_epoch(&store, &namespace_id).await, created + 1);
}

/// Checks that a close refuses new work through every clone at once, drains
/// the commit whose WAL put is in flight and the commit queued behind it,
/// and then folds both, so the newest manifest's head is the last drained
/// commit and the store has no WAL tail above it.
#[tokio::test]
async fn close_drains_admitted_commits_folds_them_and_refuses_later_work_from_every_clone() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("close-drain").expect("namespace id");
    let blocking = Arc::new(BlockingStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        data_wal_put_for(&namespace_id),
    ));
    let store: SharedObjectStore = blocking.clone();
    let writer = writer(store.clone(), "close-drain").await;
    create_namespace(&writer, &namespace_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let clone = namespace.clone();

    blocking.block_next();
    let first = tokio::spawn({
        let namespace = namespace.clone();
        async move { namespace.create_directory("/first").await }
    });
    bounded(Duration::from_secs(10), blocking.wait_until_blocked())
        .await
        .expect("the first commit's WAL put is in flight");
    let mut second = Box::pin(clone.create_directory("/second"));
    assert!(futures::poll!(second.as_mut()).is_pending());

    let mut close = Box::pin(namespace.close());
    assert!(futures::poll!(close.as_mut()).is_pending());
    expect_code(
        clone.create_directory("/third").await,
        ErrorCode::WriterSessionClosed,
    );

    blocking.release();
    let first = first
        .await
        .expect("join first mutation")
        .expect("first mutation commits");
    let second = second.await.expect("second mutation commits");
    let report = bounded(Duration::from_secs(10), close)
        .await
        .expect("the close ends");
    assert_eq!(
        report,
        CloseNamespaceReport {
            closed: Some(ClosedSession {
                drained_commits: 2,
                tail_folded: true,
            }),
            fenced: None,
        }
    );
    let stored = stored_state(&store, &namespace_id).await;
    assert_eq!(
        stored.head_seq,
        first.committed_seq.max(second.committed_seq)
    );
    assert_eq!(stored.wal_tail_objects, 0, "the close folded the tail");
}

/// Checks that a close whose fold can't put its manifest still ends the
/// session, reports the tail unfolded, and leaves the drained commit in the
/// WAL tail, where the next session finds it.
#[tokio::test]
async fn a_close_whose_fold_fails_ends_the_session_and_reports_the_tail_unfolded() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("close-fold-fails").expect("namespace id");
    let failing = Arc::new(FailStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("manifest puts refused".to_owned()),
    ));
    let store: SharedObjectStore = failing.clone();
    let writer = writer(store.clone(), "close-fold-fails").await;
    create_namespace(&writer, &namespace_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let commit = namespace
        .create_directory("/unfolded")
        .await
        .expect("claim and commit");

    failing.fail_all();
    let report = bounded(Duration::from_secs(10), namespace.close())
        .await
        .expect("the close ends");
    assert_eq!(
        report,
        CloseNamespaceReport {
            closed: Some(ClosedSession {
                drained_commits: 0,
                tail_folded: false,
            }),
            fenced: None,
        }
    );
    assert_eq!(failing.attempts(), 1, "the fold puts its manifest once");
    failing.clear();
    let stored = stored_state(&store, &namespace_id).await;
    assert_eq!(stored.head_seq, commit.committed_seq);
    assert!(stored.wal_tail_oldest_commit_at_ms.is_some());
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("the next open starts a new session")
        .create_directory("/after")
        .await
        .expect("the new session commits");
}

/// The sessions whose close has nothing to fold.
#[derive(Debug, Clone, Copy)]
enum NothingToFold {
    /// A session that only opened, so its tail is its claim's fence.
    Opened,
    /// A session that another writer fenced.
    Fenced,
    /// A session that deleted its namespace.
    Deleted,
    /// A session whose last commit is folded.
    FoldedTail,
    /// A session whose tail has only its claim's fence, because its one
    /// commit was refused.
    FencesOnly,
}

/// How a test ends a session.
#[derive(Debug, Clone, Copy)]
enum Ending {
    /// The session's handle closes it.
    Close,
    /// The runtime's shutdown closes it.
    Shutdown,
}

/// Checks that the close of a session that only opened, of a fenced
/// session, of a session that deleted its namespace, and of a session whose
/// tail has no commit sends no store request after the open's claim, so the
/// close neither folds nor claims, whether the session's handle closes it or
/// the runtime's shutdown does. A tail without a commit counts as folded,
/// such as the tail of a session that only opened, and a fenced session and
/// a deleted namespace leave the tail unfolded.
#[tokio::test]
async fn a_close_or_a_shutdown_with_nothing_to_fold_sends_no_store_request() {
    let cases = [
        NothingToFold::Opened,
        NothingToFold::Fenced,
        NothingToFold::Deleted,
        NothingToFold::FoldedTail,
        NothingToFold::FencesOnly,
    ];
    for (case, ending) in cases
        .into_iter()
        .flat_map(|case| [(case, Ending::Close), (case, Ending::Shutdown)])
    {
        let temp_dir = tempdir().expect("tempdir");
        let recording = Arc::new(RecordingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create store"),
            KeyPredicate::any(),
        ));
        let store: SharedObjectStore = recording.clone();
        let namespace_id = NamespaceId::parse("nothing-to-fold").expect("namespace id");
        let writer = writer(store.clone(), "nothing-to-fold").await;
        create_namespace(&writer, &namespace_id).await;
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        match case {
            NothingToFold::Opened => {
                let stored = stored_state(&store, &namespace_id).await;
                assert_eq!(
                    (stored.wal_tail_objects, stored.wal_tail_oldest_commit_at_ms),
                    (1, None),
                    "the open's fence is the tail"
                );
            }
            NothingToFold::Fenced => {
                namespace
                    .create_directory("/first")
                    .await
                    .expect("claim and commit");
                let other = loonfs::test_support::writer(store.clone(), "other-writer").await;
                other
                    .open_namespace(&namespace_id)
                    .await
                    .expect("open the other writer")
                    .create_directory("/other")
                    .await
                    .expect("the other writer claims");
                expect_code(
                    namespace.create_directory("/fenced").await,
                    ErrorCode::WriterFenced,
                );
            }
            NothingToFold::Deleted => {
                namespace
                    .create_directory("/first")
                    .await
                    .expect("claim and commit");
                namespace.delete().await.expect("delete the namespace");
            }
            NothingToFold::FoldedTail => {
                namespace
                    .create_directory("/first")
                    .await
                    .expect("claim and commit");
                namespace.fold_wal().await.expect("fold the tail");
            }
            NothingToFold::FencesOnly => {
                expect_code(
                    namespace.delete_path("/missing").await,
                    ErrorCode::PathNotFound,
                );
                let stored = stored_state(&store, &namespace_id).await;
                assert_eq!(
                    (stored.wal_tail_objects, stored.wal_tail_oldest_commit_at_ms),
                    (1, None),
                    "the claim's fence is the tail"
                );
            }
        }
        recording.reset();
        match ending {
            Ending::Close => {
                let report = bounded(Duration::from_secs(10), namespace.close())
                    .await
                    .expect("the close ends");
                assert_eq!(
                    report.closed,
                    Some(ClosedSession {
                        drained_commits: 0,
                        tail_folded: matches!(
                            case,
                            NothingToFold::Opened
                                | NothingToFold::FoldedTail
                                | NothingToFold::FencesOnly
                        ),
                    }),
                    "{case:?}"
                );
                assert_eq!(
                    report.fenced.is_some(),
                    matches!(case, NothingToFold::Fenced),
                    "{case:?}"
                );
            }
            Ending::Shutdown => {
                bounded(Duration::from_secs(10), writer.shutdown())
                    .await
                    .expect("the shutdown ends")
                    .expect("shutdown");
            }
        }
        assert_eq!(recording.take(), Vec::new(), "{case:?} {ending:?}");
    }
}

/// Checks that the close's fold keeps the session: an open, a second close
/// and the runtime's shutdown wait for the fold, which publishes the drained
/// commit. The open then starts a new session, which claims the namespace.
/// An open that waited while the shutdown began returns `shutting_down`.
#[tokio::test]
async fn an_open_a_second_close_and_shutdown_wait_for_the_closes_fold() {
    for shutting_down in [false, true] {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("closing-fold").expect("namespace id");
        let blocking = Arc::new(BlockingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
        ));
        let store: SharedObjectStore = blocking.clone();
        let writer = writer(store.clone(), "closing-fold").await;
        create_namespace(&writer, &namespace_id).await;
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let commit = namespace
            .create_directory("/folded")
            .await
            .expect("claim and commit");
        let claimed = writer_epoch(&store, &namespace_id).await;
        let second_handle = namespace.clone();

        blocking.block_next();
        let close = tokio::spawn(namespace.close());
        bounded(Duration::from_secs(10), blocking.wait_until_blocked())
            .await
            .expect("the close's fold puts its manifest");
        let mut opening = Box::pin(writer.open_namespace(&namespace_id));
        assert!(futures::poll!(opening.as_mut()).is_pending());
        let mut second = Box::pin(second_handle.close());
        assert!(futures::poll!(second.as_mut()).is_pending());
        let mut shutdown = Box::pin(writer.shutdown());
        if shutting_down {
            assert!(futures::poll!(shutdown.as_mut()).is_pending());
        }

        blocking.release();
        let report = bounded(Duration::from_secs(10), close)
            .await
            .expect("the close ends")
            .expect("join the close");
        assert_eq!(
            report,
            CloseNamespaceReport {
                closed: Some(ClosedSession {
                    drained_commits: 0,
                    tail_folded: true,
                }),
                fenced: None,
            }
        );
        let second = bounded(Duration::from_secs(10), second)
            .await
            .expect("the second close ends");
        assert_eq!(
            second,
            CloseNamespaceReport {
                closed: None,
                fenced: None,
            }
        );
        let opened = bounded(Duration::from_secs(10), opening)
            .await
            .expect("the open ends");
        if shutting_down {
            expect_code(opened, ErrorCode::ShuttingDown);
        } else {
            let opened = opened.expect("the open starts a new session");
            assert_eq!(opened.session_status(), NamespaceSessionStatus::Open);
            assert_eq!(writer_epoch(&store, &namespace_id).await, claimed + 1);
        }
        bounded(Duration::from_secs(10), shutdown)
            .await
            .expect("the shutdown ends")
            .expect("shutdown");
        let stored = stored_state(&store, &namespace_id).await;
        assert_eq!(stored.head_seq, commit.committed_seq);
        // The close's fold published, and the tail has only the fence of the
        // new session's claim.
        let fences = if shutting_down { 0 } else { 1 };
        assert_eq!(stored.wal_tail_objects, fences);
    }
}

/// Checks that a close that runs during the runtime's shutdown joins
/// shutdown's close of the session instead of failing: while shutdown's
/// fold puts its manifest, a commit through the session's handle gets
/// `shutting_down`, and the handle's close waits for that fold, reports the
/// tail folded, and sends no request of its own.
#[tokio::test]
async fn a_close_during_shutdown_joins_shutdowns_close_of_the_session() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("close-in-shutdown").expect("namespace id");
    let blocking = Arc::new(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    let recording = Arc::new(RecordingStore::new(
        Arc::clone(&blocking),
        KeyPredicate::manifest(&namespace_id),
    ));
    let store: SharedObjectStore = recording.clone();
    let writer = writer(store.clone(), "close-in-shutdown").await;
    create_namespace(&writer, &namespace_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let commit = namespace
        .create_directory("/folded")
        .await
        .expect("claim and commit");

    recording.reset();
    blocking.block_next();
    let shutdown = tokio::spawn({
        let writer = writer.clone();
        async move { writer.shutdown().await }
    });
    bounded(Duration::from_secs(10), blocking.wait_until_blocked())
        .await
        .expect("shutdown's fold puts its manifest");
    expect_code(
        namespace.create_directory("/late").await,
        ErrorCode::ShuttingDown,
    );
    let mut close = Box::pin(namespace.clone().close());
    assert!(futures::poll!(close.as_mut()).is_pending());

    blocking.release();
    let (shutdown, close) = bounded(
        Duration::from_secs(10),
        futures::future::join(shutdown, close),
    )
    .await
    .expect("the shutdown and the close end");
    shutdown.expect("join the shutdown").expect("shutdown");
    assert_eq!(
        close,
        CloseNamespaceReport {
            closed: Some(ClosedSession {
                drained_commits: 0,
                tail_folded: true,
            }),
            fenced: None,
        }
    );
    let manifest_puts: Vec<String> = request_lines(&recording.take())
        .into_iter()
        .filter(|line| line.starts_with("put "))
        .collect();
    assert_eq!(
        manifest_puts,
        ["put close-in-shutdown MetadataManifest 00000000000000000004"],
        "only shutdown's fold puts a manifest"
    );
    let stored = stored_state(&store, &namespace_id).await;
    assert_eq!(stored.head_seq, commit.committed_seq);
    assert_eq!(stored.wal_tail_objects, 0, "shutdown's fold published");
}

/// Checks that a close whose fold finds that the session lost its writer
/// epoch claims nothing. A window change that the session admitted before
/// the close keeps the publication lane while its manifest put is in flight,
/// and the close's fold writes its segments and waits for the lane. The
/// window change's put then ends with an unknown outcome, which drops the
/// session's position and epoch, so the fold has no turn of the lane. The
/// close puts no claim manifest and no fence, reports the tail unfolded,
/// and leaves the namespace's epoch where it was.
#[tokio::test]
async fn a_close_whose_fold_finds_the_epoch_lost_claims_nothing() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("lost-epoch-close").expect("namespace id");
    let blocking = Arc::new(BlockingStore::new(
        FailStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create store"),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("the manifest put's outcome is lost".to_owned()),
        ),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::PutCreateIfAbsent,
    ));
    let recording = Arc::new(RecordingStore::new(blocking.clone(), KeyPredicate::any()));
    let store: SharedObjectStore = recording.clone();
    let writer = writer(store.clone(), "lost-epoch-close").await;
    create_namespace(&writer, &namespace_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .create_directory("/unfolded")
        .await
        .expect("claim and commit");
    let epoch = writer_epoch(&store, &namespace_id).await;

    blocking.block_next();
    let window = tokio::spawn({
        let namespace = namespace.clone();
        async move {
            namespace
                .set_retention_window(RetentionWindow::new(86_400_000).ok())
                .await
        }
    });
    bounded(Duration::from_secs(10), blocking.wait_until_blocked())
        .await
        .expect("the window change's manifest put is in flight");
    recording.reset();
    let close = tokio::spawn(namespace.close());
    let segments = KeyPredicate::metadata_segment();
    bounded(
        Duration::from_secs(10),
        crate::common::wait_for_operation(&recording, |operation| {
            matches!(operation, RecordedOperation::Put { key, .. } if segments.matches(key))
        }),
    )
    .await
    .expect("the close's fold writes its segments");
    blocking.inner().fail_next(1);
    blocking.release();
    expect_code(
        bounded(Duration::from_secs(10), window)
            .await
            .expect("the window change ends")
            .expect("join the window change"),
        ErrorCode::OutcomeUnknown,
    );
    let report = bounded(Duration::from_secs(10), close)
        .await
        .expect("the close ends")
        .expect("join the close");
    assert_eq!(
        report,
        CloseNamespaceReport {
            closed: Some(ClosedSession {
                drained_commits: 0,
                tail_folded: false,
            }),
            fenced: None,
        }
    );
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let wal = loonfs_objectstore::keys::wal_prefix(&namespace_id);
    // The recording logs the window change's put when its outcome arrives,
    // so that put is the one manifest put after the reset.
    let puts: Vec<String> = recording
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::Put { key, .. }
                if key.starts_with(&manifests) || key.starts_with(&wal) =>
            {
                Some(key)
            }
            _ => None,
        })
        .collect();
    assert_eq!(puts.len(), 1, "no claim manifest and no fence: {puts:?}");
    assert!(puts[0].starts_with(&manifests), "{puts:?}");
    assert_eq!(writer_epoch(&store, &namespace_id).await, epoch);
}

/// Checks the close of a session that another writer displaced without the
/// session knowing: the close's fold writes its segments and puts its
/// manifest at the number that the other writer's claim has, which fences
/// the session. The close claims nothing (no WAL put, and the other
/// writer's epoch stays the newest), and reports the tail unfolded.
#[tokio::test]
async fn a_close_after_an_unseen_displacement_loses_its_fold_and_claims_nothing() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("unseen-displacement").expect("namespace id");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        KeyPredicate::any(),
    ));
    let store: SharedObjectStore = recording.clone();
    let displaced = writer(store.clone(), "displaced-writer").await;
    create_namespace(&displaced, &namespace_id).await;
    let namespace = displaced
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .create_directory("/displaced")
        .await
        .expect("claim and commit");
    let other = writer(store.clone(), "newer-writer").await;
    other
        .open_namespace(&namespace_id)
        .await
        .expect("open the newer writer")
        .create_directory("/newer")
        .await
        .expect("the newer writer claims");
    let newer_epoch = writer_epoch(&store, &namespace_id).await;

    recording.reset();
    let report = bounded(Duration::from_secs(10), namespace.close())
        .await
        .expect("the close ends");
    assert_eq!(
        report.closed,
        Some(ClosedSession {
            drained_commits: 0,
            tail_folded: false,
        })
    );
    let fence = report.fenced.expect("the close finds the fence");
    assert_eq!(fence.active_epoch.0, newer_epoch);
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let wal = loonfs_objectstore::keys::wal_prefix(&namespace_id);
    let puts: Vec<String> = recording
        .take()
        .into_iter()
        .filter_map(|operation| match operation {
            RecordedOperation::Put { key, .. }
                if key.starts_with(&manifests) || key.starts_with(&wal) =>
            {
                Some(key)
            }
            _ => None,
        })
        .collect();
    assert_eq!(puts.len(), 1, "one manifest put and no WAL put: {puts:?}");
    assert!(puts[0].starts_with(&manifests), "{puts:?}");
    assert_eq!(writer_epoch(&store, &namespace_id).await, newer_epoch);
}

#[tokio::test]
async fn reopening_after_close_starts_a_new_epoch() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create store"));
    let writer = writer(store.clone(), "reopen").await;
    let namespace_id = NamespaceId::parse("reopen").expect("namespace id");
    create_namespace(&writer, &namespace_id).await;

    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .create_directory("/before")
        .await
        .expect("first session publishes");
    let first_epoch = writer_epoch(&store, &namespace_id).await;
    namespace.close().await;

    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect("reopen namespace");
    reopened
        .create_directory("/after")
        .await
        .expect("second session publishes");
    assert_eq!(writer_epoch(&store, &namespace_id).await, first_epoch + 1);
}

/// Checks that a session that another writer's open fences stays fenced for
/// every later commit until its close, and that an open after the close
/// starts a new session that takes the next epoch.
#[tokio::test]
async fn fencing_lasts_until_close_and_a_reopened_handle_takes_a_new_epoch() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create store"));
    let namespace_id = NamespaceId::parse("sticky-fence").expect("namespace id");
    let writer_a = writer(store.clone(), "writer-a").await;
    let writer_b = writer(store.clone(), "writer-b").await;
    create_namespace(&writer_a, &namespace_id).await;
    let handle_a = writer_a
        .open_namespace(&namespace_id)
        .await
        .expect("writer A claims the epoch");
    handle_a
        .create_directory("/a-one")
        .await
        .expect("writer A commits");
    let handle_b = writer_b
        .open_namespace(&namespace_id)
        .await
        .expect("writer B takes over");
    handle_b
        .create_directory("/b-one")
        .await
        .expect("writer B commits");
    let taken_over = writer_epoch(&store, &namespace_id).await;

    for path in ["/a-two", "/a-three"] {
        expect_code(
            handle_a.create_directory(path).await,
            ErrorCode::WriterFenced,
        );
    }
    assert!(matches!(
        handle_a.session_status().end(),
        Some(SessionEnd::Fenced(_))
    ));
    let report = handle_a.close().await;
    assert!(report.fenced.is_some());

    let reopened_a = writer_a
        .open_namespace(&namespace_id)
        .await
        .expect("the reopened session claims a new epoch");
    reopened_a
        .create_directory("/a-four")
        .await
        .expect("the reopened session commits");
    assert_eq!(writer_epoch(&store, &namespace_id).await, taken_over + 1);
}

#[tokio::test]
async fn dropping_the_last_clone_ends_the_session_and_a_kept_clone_keeps_it_open() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedObjectStore =
        Arc::new(LocalFsStore::new(temp_dir.path()).expect("create store"));
    let writer = writer(store.clone(), "drop-ends").await;
    let namespace_id = NamespaceId::parse("drop-ends").expect("namespace id");
    create_namespace(&writer, &namespace_id).await;

    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let kept = namespace.clone();
    namespace
        .create_directory("/first")
        .await
        .expect("first session publishes");
    let first_epoch = writer_epoch(&store, &namespace_id).await;
    drop(namespace);

    let shared = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open while a clone is kept");
    shared
        .create_directory("/shared")
        .await
        .expect("the kept session publishes");
    assert_eq!(
        writer_epoch(&store, &namespace_id).await,
        first_epoch,
        "a kept clone keeps the session and its epoch"
    );

    drop(kept);
    drop(shared);
    writer
        .drain()
        .await
        .expect("let the dropped session's admitted work finish");
    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect("reopen namespace");
    assert_eq!(reopened.session_status(), NamespaceSessionStatus::Open);
    reopened
        .create_directory("/reopened")
        .await
        .expect("the new session publishes");
    assert_eq!(
        writer_epoch(&store, &namespace_id).await,
        first_epoch + 1,
        "dropping the last clone ended the session"
    );
}

#[tokio::test]
async fn a_read_only_handle_does_no_io_and_does_not_keep_the_session_open() {
    let temp_dir = tempdir().expect("tempdir");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        KeyPredicate::any(),
    ));
    let store: SharedObjectStore = recording.clone();
    let writer = writer(store.clone(), "read-only").await;
    let namespace_id = NamespaceId::parse("read-only").expect("namespace id");
    create_namespace(&writer, &namespace_id).await;

    recording.reset();
    let namespace = writer.namespace(&namespace_id);
    let operations = recording.take();
    assert!(
        operations.is_empty(),
        "creating the handle touched {operations:?}"
    );

    let namespace_writer = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace_writer
        .create_directory("/first")
        .await
        .expect("first session publishes");
    let first_epoch = writer_epoch(&store, &namespace_id).await;
    let read_only = namespace_writer.read_only();
    drop(namespace_writer);
    writer
        .drain()
        .await
        .expect("let the dropped session's admitted work finish");

    let reopened = writer
        .open_namespace(&namespace_id)
        .await
        .expect("reopen namespace");
    reopened
        .create_directory("/reopened")
        .await
        .expect("the new session publishes");
    assert_eq!(
        writer_epoch(&store, &namespace_id).await,
        first_epoch + 1,
        "a read-only handle does not keep the session open"
    );
    for path in ["/first", "/reopened"] {
        read_only
            .stat(path)
            .await
            .expect("the derived handle reads both sessions' commits");
        namespace
            .stat(path)
            .await
            .expect("the reader's handle reads both sessions' commits");
    }
}

/// Checks that shutdown publishes the commits that open handles queued
/// before it, and then closes every open session with its fold: the session
/// whose commits it drained, and an idle session with a commit in its tail.
/// The next writer finds both tails folded.
#[tokio::test]
async fn shutdown_publishes_the_commits_open_handles_queued_and_folds_every_open_sessions_tail() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("shutdown-drain").expect("namespace id");
    let idle_id = NamespaceId::parse("shutdown-idle").expect("namespace id");
    let blocking = Arc::new(BlockingStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("create store"),
        data_wal_put_for(&namespace_id),
    ));
    let store: SharedObjectStore = blocking.clone();
    let writer = writer(store.clone(), "shutdown-drain").await;
    create_namespace(&writer, &namespace_id).await;
    create_namespace(&writer, &idle_id).await;
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    let idle = writer
        .open_namespace(&idle_id)
        .await
        .expect("open namespace");
    let idle_commit = idle
        .create_directory("/idle")
        .await
        .expect("claim and commit");

    blocking.block_next();
    let first = tokio::spawn({
        let namespace = namespace.clone();
        async move { namespace.create_directory("/first").await }
    });
    blocking.wait_until_blocked().await;
    let mut queued = Box::pin(namespace.create_directory("/queued"));
    assert!(futures::poll!(queued.as_mut()).is_pending());

    let mut shutdown = Box::pin(writer.shutdown());
    assert!(
        futures::poll!(shutdown.as_mut()).is_pending(),
        "the parked publish keeps shutdown waiting"
    );
    blocking.release();
    shutdown.await.expect("shut down the writer");

    let queued = match futures::poll!(queued.as_mut()) {
        std::task::Poll::Ready(result) => result.expect("the queued commit publishes"),
        std::task::Poll::Pending => panic!("shutdown returned before the queued commit published"),
    };
    let first = first
        .await
        .expect("join the parked commit")
        .expect("the parked commit publishes");
    for (namespace_id, head_seq) in [
        (&namespace_id, first.committed_seq.max(queued.committed_seq)),
        (&idle_id, idle_commit.committed_seq),
    ] {
        let stored = stored_state(&store, namespace_id).await;
        assert_eq!(stored.head_seq, head_seq, "{namespace_id}");
        assert_eq!(
            stored.wal_tail_objects, 0,
            "shutdown folded `{namespace_id}`"
        );
    }
}
