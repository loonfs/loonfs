//! Grep's publications in the namespace manifest: the steps of one interval
//! publish once, a publication sends one HEAD for each segment that it
//! adds, a step takes its turn in the session's publication lane and is
//! refused over another change of the entry, and an unknown outcome keeps
//! what the put may list.

use crate::common::{
    control, fold_wal_and_advance_retention, page_request, writable_namespace, writer_session,
    GrepHost,
};
use loonfs::{LoonFs, SessionEnd, SharedObjectStore, Writable};
use loonfs_grep::entry::{grep_extension_name, GrepIndexStatus};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBuildOutcome, GrepDisableOutcome, GrepEnableOutcome, GrepError,
    GrepPublicationStats, GrepPublishOutcome, GrepReorganizeOutcome,
};
use loonfs_objectstore::keys::{
    extension_segment_prefix, extensions_prefix, metadata_manifest_prefix,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, OperationSelector, RecordingStore,
};
use loonfs_types::{
    ErrorCode, ExtensionSegmentId, GrepRequest, GrepScope, ManifestNo, NamespaceId,
};
use std::assert_matches;
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

fn needle() -> GrepRequest {
    GrepRequest {
        pattern: "needle".to_owned(),
        case_insensitive: false,
        scope: GrepScope::Namespace,
        allow_stale: false,
        allow_scan: false,
    }
}

/// A build policy whose steps each examine one file.
fn one_file_steps() -> GramIndexBuildPolicy {
    GramIndexBuildPolicy {
        max_files_per_step: NonZeroUsize::MIN,
        ..GramIndexBuildPolicy::default()
    }
}

/// Creates `namespace_id` over `store` with a file for each of `paths`, and
/// returns the writer.
async fn seed(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
    paths: &[&str],
) -> LoonFs<Writable> {
    let (writer, namespace) = writable_namespace(store, namespace_id).await;
    for path in paths {
        namespace.put_file(path, b"needle\n").await.expect("file");
    }
    writer
}

async fn manifest_no(store: &SharedObjectStore, namespace_id: &NamespaceId) -> ManifestNo {
    control::metadata_manifest(store, namespace_id)
        .await
        .payload()
        .manifest_no
}

/// Checks that the steps of a run publish once, when the run publishes, and
/// that a query reads the index that its view's manifest lists, so the run's
/// pending steps aren't searchable until then.
#[tokio::test]
async fn the_steps_of_a_run_publish_once_and_a_query_reads_the_published_entry() {
    let directory = tempfile::tempdir().expect("directory");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("one-publication");
    let _writer = seed(&store, &namespace_id, &["/a", "/b", "/c"]).await;
    let host = GrepHost::new(&store).await;
    // The held session is the namespace's writer for the whole run, so only
    // the enable claims the namespace.
    let _session = host
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("hold the writer session");
    assert_matches!(
        host.enable_of(&namespace_id).await,
        Ok(GrepEnableOutcome::Enabled { .. })
    );
    let enabled = manifest_no(&store, &namespace_id).await;

    let mut steps = host.steps_of(&namespace_id, u64::MAX).await;
    let mut indexed = 0;
    loop {
        match steps.build_step(one_file_steps()).await.expect("step") {
            GrepBuildOutcome::Indexed { .. } => indexed += 1,
            GrepBuildOutcome::UpToDate { .. } => break,
            other => panic!("unexpected build outcome {other:?}"),
        }
    }
    assert!(indexed >= 3, "one step for each file");
    assert_matches!(steps.pending_status(), Some(GrepIndexStatus::Active { .. }));
    assert_eq!(manifest_no(&store, &namespace_id).await, enabled);
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Backfilling { .. })
    );
    assert_matches!(
        host.grep(&namespace_id, &needle(), page_request(None, 10))
            .await,
        Err(GrepError::Backfilling)
    );

    assert_eq!(
        steps.publish().await.expect("publish"),
        GrepPublishOutcome::Published
    );
    assert_eq!(
        manifest_no(&store, &namespace_id).await,
        enabled.successor().expect("next")
    );
    assert_eq!(
        steps.publish().await.expect("publish nothing"),
        GrepPublishOutcome::NothingPending
    );
    assert_eq!(
        host.worker.publication_stats(),
        GrepPublicationStats {
            published: 2,
            refused: 0,
        },
        "the enable and the run published, and an empty publication isn't one"
    );
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("query the published index");
    assert_eq!(found.matches.len(), 3);
}

/// Returns the IDs of the segments that grep's published entry lists.
async fn published_segments(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
) -> BTreeSet<ExtensionSegmentId> {
    control::grep_entry(store, namespace_id)
        .await
        .expect("grep's entry")
        .segments()
        .map(|segment| segment.segment_id.clone())
        .collect()
}

/// Runs build steps until the index is up to date, and returns the number
/// of segments that they wrote.
async fn build_until_up_to_date(steps: &mut loonfs_grep::GrepSteps<'_, SharedObjectStore>) -> u64 {
    let mut written = 0;
    loop {
        match steps.build_step(one_file_steps()).await.expect("step") {
            GrepBuildOutcome::Indexed {
                segments_written, ..
            } => written += segments_written,
            GrepBuildOutcome::UpToDate { .. } => return written,
            other => panic!("unexpected build outcome {other:?}"),
        }
    }
}

/// Checks that each publication of grep's entry sends one HEAD for each
/// segment that it adds, and none for the segments that the entry it
/// started from lists. The enable and the disable send none, a publication
/// of build steps one for each segment that they wrote (3 for the backfill
/// of three files, then 1 with those 3 listed), and a reorganize step's
/// publication one for each output that it wrote (2 here), and none for
/// the inputs that the outputs replace.
#[tokio::test]
async fn a_publication_sends_one_head_for_each_segment_that_it_adds() {
    let directory = tempfile::tempdir().expect("directory");
    let namespace_id = namespace_id("publication-heads");
    let recording = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(extension_segment_prefix(
            &namespace_id,
            &grep_extension_name(),
        )),
    ));
    let store: SharedObjectStore = recording.clone();
    let _writer = seed(&store, &namespace_id, &["/a", "/b", "/c"]).await;
    let host = GrepHost::new(&store).await;
    let session = writer_session(&store, &namespace_id).await;
    let heads = || recording.count(OperationSelector::Head);
    recording.reset();
    assert_matches!(
        host.enable_of(&namespace_id).await,
        Ok(GrepEnableOutcome::Enabled { .. })
    );
    assert_eq!(heads(), 0, "an enable adds no segment");

    let mut steps = host.steps_of(&namespace_id, u64::MAX).await;
    let mut listed = BTreeSet::new();
    for (path, expected_heads) in [("/d", 3), ("/e", 1)] {
        let written = build_until_up_to_date(&mut steps).await;
        recording.reset();
        assert_eq!(
            steps.publish().await.expect("publish"),
            GrepPublishOutcome::Published
        );
        let published = published_segments(&store, &namespace_id).await;
        assert!(written > 0 && listed.is_subset(&published));
        assert_eq!(
            u64::try_from(heads()).expect("a count fits u64"),
            written,
            "one HEAD for each segment that the build steps wrote, after {} listed ones",
            listed.len()
        );
        assert_eq!(published.len() - listed.len(), heads());
        assert_eq!(heads(), expected_heads);
        listed = published;
        session.put_file(path, b"needle\n").await.expect("file");
    }

    let reorganize = GramIndexBuildPolicy {
        max_delta_runs: NonZeroUsize::MIN.saturating_add(1),
        ..one_file_steps()
    };
    let GrepReorganizeOutcome::UnitWritten {
        segments_written, ..
    } = steps.reorganize_step(reorganize).await.expect("reorganize")
    else {
        panic!("the delta level is past its limit of two runs");
    };
    recording.reset();
    assert_eq!(
        steps.publish().await.expect("publish"),
        GrepPublishOutcome::Published
    );
    let published = published_segments(&store, &namespace_id).await;
    assert_eq!(
        u64::try_from(heads()).expect("a count fits u64"),
        segments_written,
        "one HEAD for each output of the reorganize step"
    );
    assert_eq!(
        published.difference(&listed).count(),
        heads(),
        "no HEAD for a segment that the entry already lists"
    );
    assert_eq!(heads(), 2, "the reorganize step's two outputs");

    recording.reset();
    assert_matches!(
        host.disable_of(&namespace_id).await,
        Ok(GrepDisableOutcome::Disabled)
    );
    assert_eq!(heads(), 0, "a disable adds no segment");
}

/// Checks that a close of the writer session while a publication's install
/// waits for a HEAD of a segment that it adds ends the install at once with
/// the session's refusal, so the close doesn't wait for a slow store, and
/// that the install publishes nothing. The close's own fold of the WAL tail
/// is the only manifest that the session publishes after its open.
#[tokio::test]
async fn a_close_during_a_publications_heads_returns_the_sessions_refusal() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("closed-heads");
    let _writer = seed(&base, &namespace_id, &["/a"]).await;
    let gate = Arc::new(BlockingStore::new(
        base.clone(),
        KeyPredicate::prefix(extensions_prefix(&namespace_id)),
        OperationSelector::Head,
    ));
    let gated: SharedObjectStore = gate.clone();
    let host = GrepHost::new(&gated).await;
    host.enable_of(&namespace_id).await.expect("enable");
    let mut steps = host.steps_of(&namespace_id, u64::MAX).await;
    // The open of the steps' writer session published its claim, so the
    // manifest is compared from after the open.
    let before = control::metadata_manifest(&base, &namespace_id).await;
    assert!(build_until_up_to_date(&mut steps).await > 0);

    gate.block_next();
    let (published, ()) = tokio::join!(steps.publish(), async {
        gate.wait_until_blocked().await;
        let closed = loonfs_test_support::clock::bounded(
            std::time::Duration::from_secs(10),
            writer_session(&gated, &namespace_id).await.close(),
        )
        .await
        .expect("the close returns while the HEAD is held");
        assert!(closed.closed.expect("the session closes").tail_folded);
    });
    assert_eq!(
        published.expect_err("the closed session refuses").code(),
        ErrorCode::WriterSessionClosed
    );
    gate.release();
    // The close folds the seeded commit, which the session's position left
    // in the WAL tail, and that fold is the only manifest after the open.
    let after = control::metadata_manifest(&base, &namespace_id).await;
    assert_eq!(
        Some(after.payload().manifest_no),
        before.payload().manifest_no.successor().ok(),
        "the close's fold is the only publication"
    );
    assert_eq!(
        after.payload().extensions[&grep_extension_name()],
        before.payload().extensions[&grep_extension_name()],
        "the install published nothing"
    );
}

/// Checks that a rebootstrap and the backfill that it starts publish in one
/// manifest when the backfill finishes within the publish interval, so the
/// published entry follows its predecessor with a later build.
#[tokio::test]
async fn a_restart_and_its_finished_backfill_publish_together() {
    let directory = tempfile::tempdir().expect("directory");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("restart-in-one-change");
    let writer = seed(&store, &namespace_id, &["/a"]).await;
    let host = GrepHost::new(&store).await;
    host.enable_grep_index(&namespace_id).await.expect("enable");
    let GrepIndexStatus::Active {
        captured_seq: first_build,
        ..
    } = host.worker.lifecycle(&namespace_id).await.expect("status")
    else {
        panic!("the index is active");
    };
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .put_file("/b", b"needle\n")
        .await
        .expect("file");
    fold_wal_and_advance_retention(&store, &namespace_id).await;

    let mut steps = host.steps_of(&namespace_id, u64::MAX).await;
    assert_matches!(
        steps.build_step(one_file_steps()).await,
        Ok(GrepBuildOutcome::BackfillRestarted { .. }),
        "the floor passed the watermark"
    );
    loop {
        match steps.build_step(one_file_steps()).await.expect("step") {
            GrepBuildOutcome::Indexed { .. } => {}
            GrepBuildOutcome::UpToDate { .. } => break,
            other => panic!("unexpected build outcome {other:?}"),
        }
    }
    assert_eq!(
        steps.publish().await.expect("publish"),
        GrepPublishOutcome::Published
    );
    let GrepIndexStatus::Active {
        captured_seq: second_build,
        ..
    } = host.worker.lifecycle(&namespace_id).await.expect("status")
    else {
        panic!("the restarted backfill finished");
    };
    assert!(second_build > first_build);
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("query the rebuilt index");
    assert_eq!(found.matches.len(), 2);
    assert_eq!(found.built_through_seq, found.head_seq);
}

/// Checks that an enable whose publication loses its put to another
/// writer's enable returns `writer_fenced`, which the server sends once
/// more in a new session, instead of `Refused`, and that the other enable
/// is published. The session has its writer epoch before the enable, so the
/// put that loses is the enable's own.
#[tokio::test]
async fn an_enable_that_loses_to_another_writers_enable_is_fenced() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("lost-enable");
    let _writer = seed(&base, &namespace_id, &["/a"]).await;
    let gate = Arc::new(BlockingStore::new(
        base.clone(),
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    ));
    let gated: SharedObjectStore = gate.clone();
    let host = GrepHost::new(&gated).await;
    let rival = GrepHost::new(&base).await;
    let held = writer_session(&gated, &namespace_id).await;
    held.put_file("/claim", b"claim")
        .await
        .expect("the session claims the namespace with a commit");

    gate.block_next();
    let (lost, ()) = tokio::join!(host.enable_of(&namespace_id), async {
        gate.wait_until_blocked().await;
        assert_matches!(
            rival.enable_of(&namespace_id).await,
            Ok(GrepEnableOutcome::Enabled { .. })
        );
        gate.release();
    });
    let error = lost.expect_err("the rival's claim fences the host's session");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
    drop(held);
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Backfilling { .. }),
        "the rival's enable is published"
    );
}

/// Checks that a run of steps on server A, after another server claimed the
/// namespace and published another grep entry with a backfill to build, ends
/// fenced before it builds
/// anything: A's first step loads its basis from A's position, the check of
/// that position finds the other server's manifests, and the writer's load
/// returns `writer_fenced`. The step writes no segment, A's session is
/// fenced, and an enable on it returns `writer_fenced`, which the server
/// sends once more in a new session, instead of `grep_publication_conflict`.
#[tokio::test]
async fn a_run_of_steps_that_another_writer_displaced_ends_fenced() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("displaced-steps");
    let _writer = seed(&base, &namespace_id, &["/a", "/b"]).await;
    let host = GrepHost::new(&base).await;
    let held = writer_session(&base, &namespace_id).await;
    assert_matches!(
        host.worker.enable(&held).await,
        Ok(GrepEnableOutcome::Enabled { .. })
    );

    let rival_store: SharedObjectStore =
        Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let rival = GrepHost::new(&rival_store).await;
    assert_matches!(
        rival.disable_of(&namespace_id).await,
        Ok(GrepDisableOutcome::Disabled),
        "server B claims the namespace"
    );
    assert_matches!(
        rival.enable_of(&namespace_id).await,
        Ok(GrepEnableOutcome::Enabled { .. }),
        "server B publishes another entry, whose backfill has work to build"
    );
    let segments = directory
        .path()
        .join(loonfs_objectstore::keys::extension_segment_prefix(
            &namespace_id,
            &loonfs_grep::entry::grep_extension_name(),
        ));
    let before = file_count(&segments);
    let manifest = control::metadata_manifest(&base, &namespace_id).await;

    let mut steps = host.worker.steps(&held, u64::MAX);
    let error = steps
        .step(one_file_steps())
        .await
        .expect_err("A's step finds B's manifests above its position");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
    assert!(matches!(
        held.session_status().end(),
        Some(SessionEnd::Fenced(_))
    ));
    assert_eq!(file_count(&segments), before, "the step writes no segment");
    assert_eq!(
        control::metadata_manifest(&base, &namespace_id)
            .await
            .payload(),
        manifest.payload()
    );
    let error = host
        .worker
        .enable(&held)
        .await
        .expect_err("an enable on the fenced session");
    assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
}

/// Returns the number of files under `directory`, or 0 when it doesn't
/// exist.
fn file_count(directory: &std::path::Path) -> usize {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return 0;
    };
    entries
        .map(|entry| {
            let entry = entry.expect("a directory entry");
            if entry.file_type().expect("a file type").is_dir() {
                file_count(&entry.path())
            } else {
                1
            }
        })
        .sum()
}

/// Checks that an enable whose put has an unknown outcome returns
/// `outcome_unknown`.
#[tokio::test]
async fn an_enable_whose_put_has_an_unknown_outcome_fails() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("unknown-enable");
    let writer = seed(&base, &namespace_id, &[]).await;
    writer.shutdown().await.expect("shutdown");
    let failing = FailStore::new(
        base.clone(),
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
        InjectedError::Transport("lost enable request".to_owned()),
    );
    let failing = Arc::new(failing);
    let shared: SharedObjectStore = failing.clone();
    let host = GrepHost::new(&shared).await;
    // The session claims the namespace first, so the put that fails is the
    // enable's own.
    let held = writer_session(&shared, &namespace_id).await;
    held.put_file("/claim", b"claim")
        .await
        .expect("the session claims the namespace with a commit");
    failing.fail_next(1);

    let outcome = host.enable_of(&namespace_id).await;
    drop(held);

    assert_matches!(outcome, Err(error) if error.code() == ErrorCode::OutcomeUnknown);
    assert_matches!(host.worker.entry(&namespace_id).await, Ok(None));
}

/// Checks that a step's publication and the session's own retention window
/// change take their turns in the session's publication lane: the window
/// change waits while the step's put is in flight, then publishes over the
/// step's manifest, and neither is built again over the other.
#[tokio::test]
async fn a_step_and_the_sessions_window_change_take_their_turns_in_the_lane() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("rebuilt-step");
    let _writer = seed(&base, &namespace_id, &["/a", "/b"]).await;
    let gate = Arc::new(BlockingStore::new(
        base.clone(),
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
        OperationSelector::PutCreateIfAbsent,
    ));
    let gated: SharedObjectStore = gate.clone();
    let host = GrepHost::new(&gated).await;
    // The test keeps the session open, so the enable's claim and the step's
    // publication share it.
    let session = host
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open the session");
    host.worker.enable(&session).await.expect("enable");
    let window_ms = 2 * loonfs::GC_GRACE_WINDOW_MS;

    let enabled = manifest_no(&base, &namespace_id).await;
    gate.block_next();
    let (indexed, ()) = tokio::join!(
        async {
            host.worker
                .steps(&session, 0)
                .build_step(one_file_steps())
                .await
        },
        async {
            gate.wait_until_blocked().await;
            let window =
                Some(loonfs::RetentionWindow::new(window_ms).expect("a long enough window"));
            let mut change = std::pin::pin!(session.set_retention_window(window));
            assert_matches!(
                loonfs_test_support::clock::bounded(
                    std::time::Duration::from_millis(200),
                    change.as_mut()
                )
                .await,
                Err(_),
                "the window change waits for the step's put"
            );
            gate.release();
            change.await.expect("the session changes the window");
        }
    );
    assert_matches!(indexed, Ok(GrepBuildOutcome::Indexed { .. }));
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Backfilling {
            cursor_inode_id: Some(_),
            ..
        }),
        "the window change's manifest has the step's progress"
    );
    let current = control::metadata_manifest(&base, &namespace_id).await;
    let step = enabled.successor().expect("the step's manifest");
    assert_eq!(
        current.payload().manifest_no,
        step.successor().expect("the window change's manifest")
    );
    assert_eq!(
        current.payload().retention_window_ms,
        loonfs::RetentionWindow::new(window_ms).ok(),
        "the window change is published over the step's manifest"
    );
    assert_eq!(
        host.worker.publication_stats(),
        GrepPublicationStats {
            published: 2,
            refused: 0,
        },
        "the enable and the step published at their first puts"
    );
    host.enable_grep_index(&namespace_id)
        .await
        .expect("finish the build");
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("query");
    assert_eq!(found.matches.len(), 2);
}

/// Checks that a step whose turn in the session's publication lane comes
/// after the session's own disable, published while the step wrote its
/// segments, publishes nothing and returns `Refused`, and that the next
/// enable builds from the disable's manifest.
#[tokio::test]
async fn a_step_whose_turn_comes_after_the_sessions_disable_publishes_nothing() {
    let directory = tempfile::tempdir().expect("directory");
    let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("lost-step");
    let _writer = seed(&base, &namespace_id, &["/a", "/b"]).await;
    let gate = Arc::new(BlockingStore::new(
        base.clone(),
        KeyPredicate::prefix(extensions_prefix(&namespace_id)),
        OperationSelector::Put,
    ));
    let gated: SharedObjectStore = gate.clone();
    let host = GrepHost::new(&gated).await;
    // The test keeps the session open, so the enable's claim, the step and the
    // disable share it.
    let _session = host
        .writer
        .open_namespace(&namespace_id)
        .await
        .expect("open the session");
    host.enable_of(&namespace_id).await.expect("enable");

    gate.block_next();
    let (lost, ()) = tokio::join!(
        async {
            host.steps_of(&namespace_id, 0)
                .await
                .build_step(one_file_steps())
                .await
        },
        async {
            gate.wait_until_blocked().await;
            assert_matches!(
                host.disable_of(&namespace_id).await,
                Ok(loonfs_grep::GrepDisableOutcome::Disabled)
            );
            gate.release();
        }
    );
    assert_matches!(
        lost,
        Ok(GrepBuildOutcome::Refused(
            loonfs::engine::InstallRefusal::InputsGone
        ))
    );
    assert_eq!(
        host.worker.publication_stats(),
        GrepPublicationStats {
            published: 2,
            refused: 1,
        },
        "the enable and the disable published, and the step's change was refused"
    );
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Disabled {})
    );

    let built = host
        .enable_grep_index(&namespace_id)
        .await
        .expect("build from the winner");
    let winner = control::metadata_manifest(&base, &namespace_id).await;
    assert!(built.status.is_built_through(winner.payload().head_seq));
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("query");
    assert_eq!(found.matches.len(), 2);
}

/// Checks that an enable and a disable whose put loses its response read
/// the number back: they return `Enabled` and `Disabled` when the put was
/// written, and `writer_fenced` when another writer claimed the namespace
/// and published at that number first, which the server sends once more in
/// a new session.
#[tokio::test]
async fn an_enable_or_disable_whose_put_loses_its_response_reads_back_whose_manifest_it_is() {
    for rival in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let base: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let namespace_id = namespace_id("lost-response");
        let writer = seed(&base, &namespace_id, &["/a"]).await;
        writer.shutdown().await.expect("shutdown");
        let manifests = KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id));
        let failing = FailStore::new(
            base.clone(),
            manifests.clone(),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost response".to_owned()),
        );
        // Without a rival, the put is written and its response is lost. With
        // one, the put waits while the rival publishes, and then fails before
        // it reaches the store.
        let failing = if rival {
            failing
        } else {
            failing.apply_then_fail()
        };
        let gate = Arc::new(BlockingStore::new(
            failing,
            manifests,
            OperationSelector::PutCreateIfAbsent,
        ));
        let gated: SharedObjectStore = gate.clone();
        let host = GrepHost::new(&gated).await;
        let rival_store: SharedObjectStore =
            Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let other = GrepHost::new(&rival_store).await;
        // The host's session claims the namespace first, so the injected
        // failures hit the grep publications' puts.
        let held = writer_session(&gated, &namespace_id).await;
        held.put_file("/claim", b"claim")
            .await
            .expect("the session claims the namespace with a commit");
        let arm = || {
            gate.inner().fail_next(1);
            if rival {
                gate.block_next();
            }
        };

        arm();
        let (enabled, ()) = tokio::join!(host.enable_of(&namespace_id), async {
            if rival {
                gate.wait_until_blocked().await;
                assert_matches!(
                    other.enable_of(&namespace_id).await,
                    Ok(GrepEnableOutcome::Enabled { .. })
                );
                gate.release();
            }
        });
        if rival {
            let error = enabled.expect_err("the rival's claim fences the session");
            assert_eq!(error.code(), ErrorCode::WriterFenced, "{error:?}");
            assert_eq!(gate.inner().remaining(), 0);
            continue;
        }
        assert_matches!(enabled, Ok(GrepEnableOutcome::Enabled { .. }));
        arm();
        assert_matches!(
            host.disable_of(&namespace_id).await,
            Ok(GrepDisableOutcome::Disabled)
        );
        assert_eq!(gate.inner().remaining(), 0);
        drop(held);
    }
}

/// Checks that a builder, a runtime other than the namespace's writer,
/// builds a grep step through a read-only handle, writes the step's index
/// segments and nothing else (no WAL object, no manifest), and that the
/// writer installs the step's change, after which a query reads the index.
#[tokio::test]
async fn a_builder_builds_a_grep_step_through_a_reader_and_the_writer_installs_it() {
    let directory = tempfile::tempdir().expect("directory");
    let store: SharedObjectStore = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let namespace_id = namespace_id("builder-step");
    let _writer = seed(&store, &namespace_id, &["/a", "/b"]).await;
    let host = GrepHost::new(&store).await;
    let session = writer_session(&store, &namespace_id).await;
    assert_matches!(
        host.enable_of(&namespace_id).await,
        Ok(GrepEnableOutcome::Enabled { .. })
    );
    let recorded = Arc::new(RecordingStore::new(store.clone(), KeyPredicate::any()));
    let builder_store: SharedObjectStore = recorded.clone();
    let reader = LoonFs::builder_with_store(builder_store.clone(), loonfs::Context::Service)
        .read_only()
        .config(loonfs::RuntimeConfig {
            manifest_revalidation_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("the builder's reader");
    let builder = loonfs_grep::GrepWorker::new(
        builder_store,
        reader,
        loonfs_grep::GrepStepBudget::default(),
    );

    let build = builder
        .build(&namespace_id, GramIndexBuildPolicy::default())
        .await
        .expect("build")
        .expect("the backfill has work");
    let segments = extension_segment_prefix(&namespace_id, &grep_extension_name());
    let writes = loonfs_test_support::stores::write_keys(&recorded.take(), &KeyPredicate::any());
    assert!(!writes.is_empty(), "the step writes index segments");
    assert!(
        writes.iter().all(|key| key.starts_with(&segments)),
        "the builder writes index segments alone: {writes:?}"
    );
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Backfilling { .. }),
        "the build publishes nothing"
    );

    let installed = session.install(build).await.expect("install");
    assert_matches!(installed, loonfs::InstallOutcome::Installed { .. });
    assert_matches!(
        host.worker.lifecycle(&namespace_id).await,
        Ok(GrepIndexStatus::Active { .. })
    );
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("grep reads the installed index");
    assert_eq!(found.matches.len(), 2, "{found:?}");

    // Once the index is active, a builder's step indexes a later commit from
    // the change feed, and the writer installs that step too.
    session
        .put_file("/c", b"needle\n")
        .await
        .expect("a file after the backfill");
    let build = builder
        .build(&namespace_id, GramIndexBuildPolicy::default())
        .await
        .expect("build")
        .expect("the active index has a commit to index");
    let installed = session.install(build).await.expect("install");
    assert_matches!(installed, loonfs::InstallOutcome::Installed { .. });
    let found = host
        .grep(&namespace_id, &needle(), page_request(None, 10))
        .await
        .expect("grep reads the installed index");
    assert_eq!(found.matches.len(), 3, "{found:?}");
    assert_eq!(
        found.built_through_seq, found.head_seq,
        "the index covers the later commit"
    );
}
