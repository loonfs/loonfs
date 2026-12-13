//! A panic in one commit's preparation, which the core contains to that
//! commit and the publisher records.

use super::*;
use loonfs_core::publish::InlineContent;
use loonfs_test_support::stores::PanicStore;

fn request(commit_id: &str, operations: Vec<FilesystemOperation>) -> CommitIntent {
    CommitIntent {
        commit_id: CommitId::parse(commit_id).expect("commit id"),
        actor_id: loonfs_test_support::test_actor(),
        subject: None,
        message: None,
        preconditions: Vec::new(),
        operations,
    }
}

fn path(path: &str) -> AbsolutePath {
    AbsolutePath::parse(path).expect("path")
}

fn append(at: &str, bytes: &[u8]) -> FilesystemOperation {
    FilesystemOperation::AppendFile {
        path: path(at),
        inline_content: bytes.to_vec(),
        expected_inode_id: None,
        expected_revision_no: None,
    }
}

/// Wraps `inner` in a store that panics on a content object's assembly
/// while the test arms it.
fn panicking_store<S>(inner: S) -> PanicStore<S> {
    PanicStore::panicking_on(inner, |operation| {
        matches!(operation.kind(), OperationKind::Assemble { .. })
    })
}

/// The commits that put `/a`, whose bytes stay in the WAL tail and are one
/// byte over the inline threshold, and copy it to `/b` with one more byte
/// appended to the chain they share. A copy of a smaller file would put its
/// bytes again instead of sharing the chain. An append
/// to `/a` then starts a new chain from `/a`'s revision, and its
/// preparation writes `/a`'s bytes from the tail to a content object.
fn setup_candidates() -> Vec<CommitCandidate> {
    let value = InlineContent::new(
        loonfs_types::ContentId::generate(),
        Bytes::from(vec![
            b'a';
            loonfs_core::limits::DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES
                + 1
        ]),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let put = FilesystemOperation::PutFile {
        path: path("/a"),
        content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
        behavior: DestinationBehavior::NoReplace,
        expected_inode_id: None,
        expected_revision_no: None,
    };
    let copy = FilesystemOperation::CopyPath {
        source_path: path("/a"),
        destination_path: path("/b"),
        precondition: Default::default(),
    };
    vec![
        CommitCandidate::with_inline_content(request("put", vec![put]), Vec::new(), vec![value]),
        CommitCandidate::new(request("copy", vec![copy])),
        CommitCandidate::new(request("grow", vec![append("/b", b"!")])),
    ]
}

/// The commit whose preparation panics while the store is armed.
fn panicking() -> CommitCandidate {
    CommitCandidate::new(request("panics", vec![append("/a", b"?")]))
}

/// Checks that `error` is the error of a commit whose preparation panicked,
/// and that the text that the caller sees includes none of the panic's
/// message.
fn assert_preparation_panicked(error: &Error) {
    assert_eq!(error.code(), ErrorCode::ServerError);
    assert_matches!(
        error,
        Error::Core(CoreError::CommitPreparationPanicked(panic))
            if panic.starts_with("injected panic")
    );
    let fixed = "the server hit a bug while it prepared the commit";
    assert_eq!(error.to_string(), fixed);
    assert_eq!(error.public_message(), fixed);
    assert_eq!(error.to_error_response().message, fixed);
}

/// Checks that a commit whose preparation panics returns `server_error` to
/// its caller after one preparation, that the writer records the panic in
/// `loonfs.publisher.panics` and in the count that a drain reports, and
/// that the namespace keeps committing.
#[tokio::test]
async fn a_panic_in_a_commits_preparation_fails_it_and_is_recorded() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(panicking_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
    ));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let writer = test_writer_with_cache(
        store.clone() as SharedStore,
        MetadataCache::default(),
        recorder.clone(),
    )
    .await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("bootstrap");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    for candidate in setup_candidates() {
        namespace
            .commit_candidate(candidate)
            .await
            .expect("setup commit");
    }

    store.arm();
    let error = namespace
        .commit_candidate(panicking())
        .await
        .expect_err("the preparation panicked");
    assert_preparation_panicked(&error);
    assert_eq!(
        store.attempts(),
        1,
        "the publisher doesn't prepare it again"
    );
    assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1);

    store.disarm();
    namespace
        .commit_candidate(panicking())
        .await
        .expect("the same commit once the store stops panicking");
    let drain_error = writer
        .drain()
        .await
        .expect_err("drain reports the contained panic");
    assert!(
        drain_error
            .to_string()
            .contains("1 publisher task(s) panicked"),
        "{drain_error}"
    );
}

/// Checks that a commit whose preparation panics gets `server_error` after
/// one preparation, whether it comes before or after a commit that the
/// batch accepted, when the batch's WAL put then has an unknown outcome.
/// The put's failure doesn't change the panicking
/// commit's result, the publisher doesn't prepare it again, and
/// `loonfs.publisher.panics` records the panic once. The neighbor returns
/// the put's `outcome_unknown`.
#[tokio::test]
async fn a_failed_put_after_a_panic_in_preparation_keeps_the_panics_result() {
    for panicking_first in [true, false] {
        let injected = InjectedError::Transport("lost WAL put".to_owned());
        let case = format!("panicking first: {panicking_first}");
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
        let namespace_prefix = loonfs_objectstore::keys::namespace_prefix(&namespace_id);
        let store = Arc::new(panicking_store(FailStore::matching(
            LocalFsStore::new(temp_dir.path()).expect("store"),
            move |operation| {
                operation.key().starts_with(&namespace_prefix)
                    && matches!(operation.kind(), OperationKind::Put { bytes, mode: PutMode::CreateIfAbsent } if is_publication(bytes))
            },
            injected,
        )));
        let recorder = Arc::new(DefaultMetricsRecorder::new());
        let (_session, publisher) = session_publisher(
            store.clone(),
            &namespace_id,
            TestCore {
                metrics_recorder: Some(recorder.clone()),
                ..TestCore::unpaced()
            },
        )
        .await;
        for candidate in setup_candidates() {
            let label = candidate.commit_id().to_string();
            let receiver = try_admit_candidate(&publisher, &namespace_id, candidate)
                .expect("admit setup commit");
            recv_commit(receiver, &label).await;
        }

        store.arm();
        store.inner().fail_next(1);
        let admit_panicking = || {
            try_admit_candidate(&publisher, &namespace_id, panicking())
                .expect("admit the panicking commit")
        };
        let admit_neighbor = || {
            admit_commit(
                &publisher,
                &namespace_id,
                create_directory_request("neighbor", "neighbor"),
            )
        };
        let (failed, neighbor) = if panicking_first {
            let failed = admit_panicking();
            (failed, admit_neighbor())
        } else {
            let neighbor = admit_neighbor();
            (admit_panicking(), neighbor)
        };
        let error = failed
            .await
            .expect("panicking receiver")
            .expect_err("the panicking commit fails");
        assert_preparation_panicked(&error);
        recv_unknown_outcome(neighbor, "neighbor").await;
        assert_eq!(store.attempts(), 1, "{case}: prepared once");
        assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1, "{case}");
        assert_eq!(store.inner().attempts(), 1, "{case}: one WAL put");
    }
}

/// Checks that a commit whose preparation panics keeps `server_error`, and
/// that `loonfs.publisher.panics` records the panic once, when the session's
/// check of the batch fails. The batch wrote nothing because the neighbor
/// was refused, and the check's failure replaces only the neighbor's
/// refusal, the one result that its confirmation would have backed.
#[tokio::test]
async fn a_failed_check_after_a_panic_in_preparation_keeps_the_panics_result() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let store = Arc::new(panicking_store(FailStore::matching(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        move |operation| {
            operation.key().starts_with(&manifests)
                && matches!(operation.kind(), OperationKind::Head)
        },
        InjectedError::Transport("check unavailable".to_owned()),
    )));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let (_session, publisher) = session_publisher(
        store.clone(),
        &namespace_id,
        TestCore {
            metrics_recorder: Some(recorder.clone()),
            ..TestCore::unpaced()
        },
    )
    .await;
    for candidate in setup_candidates() {
        let label = candidate.commit_id().to_string();
        let receiver =
            try_admit_candidate(&publisher, &namespace_id, candidate).expect("admit setup commit");
        recv_commit(receiver, &label).await;
    }

    store.arm();
    store.inner().fail_next(1);
    let failed = try_admit_candidate(&publisher, &namespace_id, panicking())
        .expect("admit the panicking commit");
    // `/a` is a file, so the neighbor is refused and the batch puts nothing.
    let neighbor = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("neighbor", "a"),
    );
    let error = failed
        .await
        .expect("panicking receiver")
        .expect_err("the panicking commit fails");
    assert_preparation_panicked(&error);
    let neighbor = neighbor
        .await
        .expect("neighbor receiver")
        .expect_err("the check fails");
    assert_matches!(
        neighbor,
        Error::Core(CoreError::ControlObjectLoad(_)),
        "the check's error replaces the refusal"
    );
    assert_eq!(store.inner().attempts(), 1, "the check ran and failed");
    assert_eq!(store.attempts(), 1, "prepared once");
    assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1);
}

/// Checks that a batch whose only commit's preparation panicked returns the
/// panic's `server_error` without a check of the session's position, so a
/// panic in that check can't replace it.
#[tokio::test]
async fn a_batch_of_a_panic_in_preparation_alone_sends_no_check() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(&namespace_id);
    let store = Arc::new(panicking_store(PanicStore::panicking_on(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        move |operation| {
            operation.key().starts_with(&manifests)
                && matches!(operation.kind(), OperationKind::Head)
        },
    )));
    let (_session, publisher) =
        session_publisher(store.clone(), &namespace_id, TestCore::unpaced()).await;
    for candidate in setup_candidates() {
        let label = candidate.commit_id().to_string();
        let receiver =
            try_admit_candidate(&publisher, &namespace_id, candidate).expect("admit setup commit");
        recv_commit(receiver, &label).await;
    }

    store.arm();
    store.inner().arm();
    let error = try_admit_candidate(&publisher, &namespace_id, panicking())
        .expect("admit the panicking commit")
        .await
        .expect("panicking receiver")
        .expect_err("the panicking commit fails");
    assert_preparation_panicked(&error);
    assert_eq!(store.inner().attempts(), 0, "no check");
    assert_eq!(store.attempts(), 1, "prepared once");
}

/// Checks that when the session's check doesn't confirm a batch that wrote
/// nothing, only the requests whose results don't stand are planned again:
/// the batch's commit whose preparation panics, between two refused
/// requests, keeps `server_error` and is prepared once, the panic is
/// recorded once, the two refused requests are planned again from a load,
/// and each request gets its own answer.
#[tokio::test]
async fn an_unconfirmed_check_plans_again_only_the_results_that_dont_stand() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let store = Arc::new(panicking_store(BlockingStore::new(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        KeyPredicate::manifest(&namespace_id),
        OperationSelector::Head,
    )));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let (session, publisher) = session_publisher(
        store.clone(),
        &namespace_id,
        TestCore {
            metrics_recorder: Some(recorder.clone()),
            ..TestCore::unpaced()
        },
    )
    .await;
    for candidate in setup_candidates() {
        let label = candidate.commit_id().to_string();
        let receiver =
            try_admit_candidate(&publisher, &namespace_id, candidate).expect("admit setup commit");
        recv_commit(receiver, &label).await;
    }
    let replays = counter(&recorder, "loonfs.publisher.tail_replays");
    // The test runs on one thread, so this thread's subscriber sees the
    // worker's spans.
    let (spans, _subscriber) = capture_closed_spans();

    store.arm();
    store.inner().block_next();
    // `/a` is a file and `/missing` doesn't exist, so both neighbors are
    // refused, each with its own error, and the batch puts nothing.
    let first = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("first", "a"),
    );
    let failed = try_admit_candidate(&publisher, &namespace_id, panicking())
        .expect("admit the panicking commit");
    let third = admit_commit(
        &publisher,
        &namespace_id,
        create_directory_request("third", "missing/child"),
    );
    bounded(Duration::from_secs(10), store.inner().wait_until_blocked())
        .await
        .expect("the session checks its position");
    // Without a position, the check doesn't confirm the batch.
    session
        ._writer
        .mode
        .publisher
        .drop_session_view(&namespace_id)
        .await;
    store.inner().release();

    let first = first
        .await
        .expect("first receiver")
        .expect_err("the first request is refused");
    let error = failed
        .await
        .expect("panicking receiver")
        .expect_err("the panicking commit fails");
    let third = third
        .await
        .expect("third receiver")
        .expect_err("the third request is refused");
    assert_eq!(
        (first.code(), third.code()),
        (ErrorCode::PathConflict, ErrorCode::PathNotFound)
    );
    assert_preparation_panicked(&error);
    assert_eq!(store.attempts(), 1, "prepared once");
    assert_eq!(counter(&recorder, "loonfs.publisher.panics"), 1);
    assert_eq!(
        counter(&recorder, "loonfs.publisher.tail_replays"),
        replays + 1,
        "the refused requests are planned again from a load"
    );
    let log = String::from_utf8(spans.lock().expect("spans lock").clone()).expect("utf8 log");
    // A line names the closing span last in its chain of spans.
    let prepared: Vec<_> = log
        .lines()
        .filter(|line| line.ends_with("close") || line.contains(": close "))
        .filter_map(|line| line.rsplit("loonfs.phase{").next())
        .filter_map(|span| span.split('}').next())
        .filter(|fields| fields.contains("phase=\"prepare_batch\""))
        .filter_map(|fields| fields.split("batch_size=").nth(1))
        .filter_map(|rest| rest.split(|c: char| !c.is_ascii_digit()).next())
        .collect();
    assert_eq!(
        prepared,
        ["3", "2"],
        "the second preparation plans both refused requests"
    );
}

/// A writer into a shared buffer, for [`capture_closed_spans`].
struct SpanSink(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for SpanSink {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("spans lock").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Installs a debug-level subscriber on this thread that writes a line for
/// each span that closes, with the span's fields, into the returned buffer,
/// until the guard drops.
fn capture_closed_spans() -> (
    Arc<std::sync::Mutex<Vec<u8>>>,
    tracing::subscriber::DefaultGuard,
) {
    let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&captured);
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
        .with_writer(move || SpanSink(Arc::clone(&sink)))
        .finish();
    (captured, tracing::subscriber::set_default(subscriber))
}
