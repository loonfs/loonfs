//! Read admission at public runtime calls.

use super::ExecutionBudget;
use crate::metrics::{
    CounterHandle, DefaultMetricsRecorder, GaugeHandle, HistogramHandle, MetricsRecorder,
    UpDownCounterHandle,
};
use crate::{
    InlineContentPolicy, ListOptions, LoonFs, Namespace, ReadFileStreamOptions, ReadRange,
    StreamRange, Writable,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{BlockingStore, KeyPredicate, OperationSelector, RecordingStore};
use loonfs_types::EffectiveLimit;
use std::future::Future;
use std::num::{NonZeroU32, NonZeroUsize};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::{tempdir, TempDir};

#[derive(Default)]
struct ReadRecorder {
    inner: DefaultMetricsRecorder,
    running: Arc<Mutex<Vec<i64>>>,
}

struct ReadGauge {
    inner: Arc<dyn GaugeHandle>,
    values: Arc<Mutex<Vec<i64>>>,
}

impl GaugeHandle for ReadGauge {
    fn set(&self, value: i64) {
        self.inner.set(value);
        self.values.lock().expect("gauge values").push(value);
    }
}

impl MetricsRecorder for ReadRecorder {
    fn register_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn CounterHandle> {
        self.inner.register_counter(name, description, labels)
    }

    fn register_gauge(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn GaugeHandle> {
        let inner = self.inner.register_gauge(name, description, labels);
        if name == "loonfs.execution_budget.reads_running" {
            Arc::new(ReadGauge {
                inner,
                values: self.running.clone(),
            })
        } else {
            inner
        }
    }

    fn register_up_down_counter(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
    ) -> Arc<dyn UpDownCounterHandle> {
        self.inner
            .register_up_down_counter(name, description, labels)
    }

    fn register_histogram(
        &self,
        name: &'static str,
        description: &'static str,
        labels: &[(&'static str, &'static str)],
        boundaries: &'static [f64],
    ) -> Arc<dyn HistogramHandle> {
        self.inner
            .register_histogram(name, description, labels, boundaries)
    }
}

struct Fixture {
    _root: TempDir,
    store: Arc<BlockingStore<RecordingStore<LocalFsStore>>>,
    runtime: LoonFs<Writable>,
    namespace: Namespace<Writable>,
    recorder: Arc<ReadRecorder>,
}

impl Fixture {
    async fn new(keys: KeyPredicate) -> Self {
        Self::with_cache(keys, crate::MetadataCache::default()).await
    }

    /// Creates the fixture with a cache that keeps no heads or WAL tails, and
    /// drops the session's position and the cached head, so every read in the writer's
    /// runtime loads the namespace from the store, and a test can park a read
    /// there.
    async fn without_heads_or_wal_tails() -> Self {
        let fixture = Self::with_cache(
            KeyPredicate::any(),
            crate::MetadataCache::builder()
                .max_head_bytes(0)
                .max_wal_tail_bytes(0)
                .build(),
        )
        .await;
        crate::test_support::drop_namespace_view(&fixture.runtime, fixture.namespace.id()).await;
        fixture
    }

    /// Creates a writer runtime over `metadata_cache` with a namespace of
    /// three files, whose reads the store parks when `keys` selects them.
    ///
    /// The writer's position and its tail serve the metadata, so only
    /// content reads reach the store.
    async fn with_cache(keys: KeyPredicate, metadata_cache: crate::MetadataCache) -> Self {
        let root = tempdir().expect("tempdir");
        let store = Arc::new(BlockingStore::new(
            RecordingStore::new(
                LocalFsStore::new(root.path()).expect("store"),
                KeyPredicate::any(),
            ),
            keys,
            OperationSelector::Read,
        ));
        let recorder = Arc::new(ReadRecorder::default());
        let budget = ExecutionBudget::builder()
            .max_concurrent_reads(NonZeroUsize::MIN)
            .metrics_recorder(recorder.clone())
            .build();
        let runtime = LoonFs::builder_with_store(store.clone(), crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("read-budget"))
            .metadata_cache(metadata_cache)
            .execution_budget(budget)
            .config(crate::RuntimeConfig {
                inline_content: InlineContentPolicy {
                    inline_content_threshold_bytes: 0,
                    ..InlineContentPolicy::default()
                },
                ..crate::RuntimeConfig::default()
            })
            .run_policy(loonfs_core::test_support::one_delta_run_policy())
            .build()
            .await
            .expect("runtime")
            .with_actor(loonfs_test_support::test_actor());
        let namespace_id = namespace_id("reads");
        runtime
            .create_namespace(&namespace_id)
            .await
            .expect("namespace");
        let namespace = runtime
            .open_namespace(&namespace_id)
            .await
            .expect("session");
        for name in ["a", "b", "c"] {
            namespace
                .put_file(&format!("/{name}"), b"body")
                .await
                .expect("file");
        }
        Self {
            _root: root,
            store,
            runtime,
            namespace,
            recorder,
        }
    }

    fn assert_counts(&self, running: usize, waiting: usize) {
        let stats = self.runtime.execution_budget().stats();
        assert_eq!(
            (stats.reads_running, stats.reads_waiting),
            (running, waiting)
        );
        assert_eq!(
            crate::test_support::gauge(
                &self.recorder.inner.snapshot(),
                "loonfs.execution_budget.reads_running",
                &[]
            ),
            i64::try_from(running).expect("small count")
        );
        assert_eq!(
            crate::test_support::gauge(
                &self.recorder.inner.snapshot(),
                "loonfs.execution_budget.reads_waiting",
                &[]
            ),
            i64::try_from(waiting).expect("small count")
        );
    }

    async fn one_read<T>(&self, read: impl Future<Output = crate::Result<T>>) -> T {
        self.recorder.running.lock().expect("gauge values").clear();
        let result = finish(read).await.expect("read");
        assert_eq!(
            *self.recorder.running.lock().expect("gauge values"),
            [0, 1, 0]
        );
        self.assert_counts(0, 0);
        result
    }
}

async fn finish<T>(work: impl Future<Output = T>) -> T {
    loonfs_test_support::clock::bounded(Duration::from_secs(10), work)
        .await
        .expect("operation completes")
}

fn one_entry() -> EffectiveLimit {
    EffectiveLimit::new(NonZeroU32::MIN)
}

/// Checks that a list in the writable runtime and a list in a read-only
/// runtime with the same execution budget share its one read slot. The
/// writer's runtime has no position and keeps no heads or WAL tails, so its
/// list waits in the store with the slot taken.
#[tokio::test]
async fn lists_share_one_slot_across_writable_and_read_only_runtimes() {
    let fixture = Fixture::without_heads_or_wal_tails().await;
    let reader = LoonFs::builder_with_store(fixture.store.clone(), crate::Context::Service)
        .read_only()
        .execution_budget(fixture.runtime.execution_budget().clone())
        .build()
        .await
        .expect("reader");
    fixture.store.block_next();
    let first = tokio::spawn({
        let namespace = fixture.namespace.clone();
        async move { namespace.list("/").collect_up_to(10).await }
    });
    finish(fixture.store.wait_until_blocked()).await;
    fixture.assert_counts(1, 0);
    let before = fixture.store.inner().counts();
    let namespace = reader.namespace(fixture.namespace.id());
    let mut pager = namespace.list("/");
    let mut second = Box::pin(pager.collect_up_to(10));
    assert!(futures::poll!(second.as_mut()).is_pending());
    fixture.assert_counts(1, 1);
    assert_eq!(fixture.store.inner().counts(), before);
    fixture.store.release();
    let first = finish(first).await.expect("join list").expect("first list");
    let second = finish(second).await.expect("second list");
    assert_eq!(first.len(), 3);
    assert_eq!(first, second);
    fixture.assert_counts(0, 0);
    fixture.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn commits_folds_and_snapshot_folds_complete_while_a_read_holds_the_only_slot() {
    let fixture = Fixture::new(KeyPredicate::content_blob()).await;
    fixture.store.block_next();
    let held = tokio::spawn({
        let namespace = fixture.namespace.clone();
        async move { namespace.read_file("/a").await }
    });
    finish(fixture.store.wait_until_blocked()).await;
    fixture.assert_counts(1, 0);
    let maintenance = fixture.runtime.clone();
    finish(fixture.namespace.create_directory("/committed"))
        .await
        .expect("commit");
    finish(
        maintenance
            .open_namespace(fixture.namespace.id())
            .await
            .expect("open namespace")
            .fold_wal(),
    )
    .await
    .expect("fold");
    finish(fixture.namespace.create_directory("/snapshot"))
        .await
        .expect("commit before snapshot");
    finish(
        fixture
            .namespace
            .create_snapshot_with_options(&crate::CreateSnapshotOptions {
                name: Some("snapshot".to_owned()),
                ..crate::CreateSnapshotOptions::default()
            }),
    )
    .await
    .expect("snapshot fold");
    finish(
        maintenance
            .open_namespace(fixture.namespace.id())
            .await
            .expect("open namespace")
            .maintain_metadata(&crate::MaintenanceCancellation::new()),
    )
    .await
    .expect("compaction");
    fixture.assert_counts(1, 0);
    fixture.store.release();
    assert_eq!(
        finish(held).await.expect("join read").expect("read").bytes,
        b"body"
    );
    fixture.assert_counts(0, 0);
    fixture.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn three_page_pagers_release_the_slot_between_pages() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let view = fixture.one_read(fixture.namespace.read_view()).await;
    for pager in [fixture.namespace.list("/"), view.list("/")] {
        let mut pager = pager.page_limit(one_entry());
        for index in 0..3 {
            let response = fixture
                .one_read(async { pager.next().await.expect("another page") })
                .await;
            assert_eq!(response.entries.len(), 1);
            assert_eq!(response.next_cursor.is_none(), index == 2);
        }
    }
    fixture.runtime.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn streams_release_the_slot_before_reading_body_bytes() {
    let fixture = Fixture::new(KeyPredicate::content_blob()).await;
    let view = fixture.one_read(fixture.namespace.read_view()).await;
    let entry = fixture.namespace.stat("/a").await.expect("entry");
    let revision = entry.revision_no().expect("file revision");
    let mut streams = vec![
        fixture
            .one_read(fixture.namespace.read_file_stream("/a"))
            .await,
        fixture
            .one_read(fixture.namespace.read_file_stream_with_options(
                "/a",
                &ReadFileStreamOptions {
                    range: StreamRange::Whole { start_offset: 1 },
                    ..ReadFileStreamOptions::default()
                },
            ))
            .await,
        fixture
            .one_read(fixture.namespace.read_file_stream_with_options(
                "/a",
                &ReadFileStreamOptions {
                    range: StreamRange::Range(ReadRange {
                        start_offset: 0,
                        length: None,
                    }),
                    ..ReadFileStreamOptions::default()
                },
            ))
            .await,
        fixture
            .one_read(
                fixture
                    .namespace
                    .read_file_revision_stream_by_inode(entry.inode_id, revision),
            )
            .await,
        fixture.one_read(view.read_file_stream("/a")).await,
    ];
    streams[1]
        .fold_resumed_prefix(b"b")
        .expect("resumed prefix");
    for stream in &mut streams {
        fixture.store.block_next();
        let mut chunk = Box::pin(stream.next_chunk());
        assert!(futures::poll!(chunk.as_mut()).is_pending());
        finish(fixture.store.wait_until_blocked()).await;
        fixture.assert_counts(0, 0);
        fixture.one_read(fixture.namespace.stat("/b")).await;
        fixture.store.release();
        assert!(finish(chunk).await.expect("chunk").is_some());
    }
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that dropping a read that waits for the slot, and cancelling the
/// read that has it, both clear the read counts. The writer's runtime has no
/// position and keeps no heads or WAL tails, so the running read waits in the
/// store with the slot taken.
#[tokio::test]
async fn dropping_waiting_and_running_reads_clears_the_counts() {
    let fixture = Fixture::without_heads_or_wal_tails().await;
    fixture.store.block_next();
    let held = tokio::spawn({
        let namespace = fixture.namespace.clone();
        async move { namespace.list("/").collect_up_to(10).await }
    });
    finish(fixture.store.wait_until_blocked()).await;
    let before = fixture.store.inner().counts();
    let mut waiting = Box::pin(fixture.namespace.stat("/a"));
    assert!(futures::poll!(waiting.as_mut()).is_pending());
    fixture.assert_counts(1, 1);
    drop(waiting);
    fixture.assert_counts(1, 0);
    assert_eq!(fixture.store.inner().counts(), before);
    held.abort();
    assert!(finish(held)
        .await
        .expect_err("cancelled read")
        .is_cancelled());
    fixture.assert_counts(0, 0);
    fixture.store.release();
    fixture.one_read(fixture.namespace.stat("/a")).await;
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a public capture of a snapshot view takes one slot, and that
/// each read through the view takes one of its own.
#[tokio::test]
async fn a_snapshot_view_takes_one_slot_to_capture_and_one_per_read() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let snapshot = fixture
        .namespace
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ..crate::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    let list = ListOptions::default();
    let view = fixture
        .one_read(
            fixture
                .namespace
                .read_view_at_snapshot(&snapshot.snapshot_id),
        )
        .await;
    let root = fixture.one_read(view.stat("/")).await;
    fixture.one_read(view.stat_by_inode(root.inode_id)).await;
    fixture
        .one_read(
            view.list_with_options("/", &list)
                .page_limit(one_entry())
                .page(),
        )
        .await;
    fixture
        .one_read(
            view.list_by_inode_with_options(root.inode_id, &list)
                .page_limit(one_entry())
                .page(),
        )
        .await;
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that one read of a snapshot through `read_through_view_at_snapshot`, the read
/// that an HTTP snapshot request runs, takes exactly one slot for the
/// capture and the stat or the page.
#[tokio::test]
async fn a_read_at_a_snapshot_takes_exactly_one_slot_per_stat_or_page() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let snapshot = fixture
        .namespace
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ..crate::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    let snapshot_id = &snapshot.snapshot_id;
    let namespace = &fixture.namespace;
    let root = fixture
        .one_read(
            namespace.read_through_view_at_snapshot(snapshot_id, |view| async move {
                view.stat("/").await
            }),
        )
        .await;
    fixture
        .one_read(
            namespace.read_through_view_at_snapshot(snapshot_id, |view| async move {
                view.stat_by_inode(root.inode_id).await
            }),
        )
        .await;
    fixture
        .one_read(
            namespace.read_through_view_at_snapshot(snapshot_id, |view| async move {
                view.list("/").page_limit(one_entry()).page().await
            }),
        )
        .await;
    fixture
        .one_read(
            namespace.read_through_view_at_snapshot(snapshot_id, |view| async move {
                view.list_by_inode(root.inode_id)
                    .page_limit(one_entry())
                    .page()
                    .await
            }),
        )
        .await;
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that one slot admits one running read: inside a `read_through_view_at_snapshot`
/// call, a second read through the call's view waits while the first read
/// is paused in the store, and the budget reports one running read and none
/// waiting until both end.
#[tokio::test]
async fn reads_through_a_shared_slot_run_one_at_a_time() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let snapshot = fixture
        .namespace
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ..crate::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    let fixture = &fixture;
    let (first, second) = finish(fixture.namespace.read_through_view_at_snapshot(
        &snapshot.snapshot_id,
        |view| async move {
            fixture.store.block_next();
            let mut first = std::pin::pin!(view.read_file("/a"));
            tokio::select! {
                _ = first.as_mut() => panic!("the first read waits in the store"),
                () = fixture.store.wait_until_blocked() => {}
            }
            let mut second = std::pin::pin!(view.read_file("/b"));
            assert!(futures::poll!(second.as_mut()).is_pending());
            fixture.assert_counts(1, 0);
            fixture.store.release();
            let (first, second) = futures::future::join(first, second).await;
            Ok((first?, second?))
        },
    ))
    .await
    .expect("both reads");
    assert_eq!(
        (first.bytes, second.bytes),
        (b"body".to_vec(), b"body".to_vec())
    );
    fixture.assert_counts(0, 0);
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a copy of a `read_through_view_at_snapshot` call's view, kept after the
/// call returns, keeps the call's slot, and that reads through the copy and
/// through a copy of the copy still run one at a time.
#[tokio::test]
async fn a_kept_copy_of_a_shared_view_reads_one_at_a_time() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let snapshot = fixture
        .namespace
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ..crate::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    let kept = finish(fixture.namespace.read_through_view_at_snapshot(
        &snapshot.snapshot_id,
        |view| async move {
            view.read_file("/a").await?;
            Ok(view)
        },
    ))
    .await
    .expect("the kept view");
    fixture.assert_counts(1, 0);
    let copy = kept.clone();
    {
        fixture.store.block_next();
        let mut first = std::pin::pin!(kept.read_file("/b"));
        tokio::select! {
            _ = first.as_mut() => panic!("the first read waits in the store"),
            () = fixture.store.wait_until_blocked() => {}
        }
        let mut second = std::pin::pin!(copy.read_file("/c"));
        assert!(futures::poll!(second.as_mut()).is_pending());
        fixture.assert_counts(1, 0);
        fixture.store.release();
        let (first, second) = finish(futures::future::join(first, second)).await;
        first.expect("the first read");
        second.expect("the second read");
    }
    fixture.assert_counts(1, 0);
    drop(copy);
    drop(kept);
    fixture.assert_counts(0, 0);
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that with one read slot, a second read of a snapshot doesn't
/// capture its view between the first read's capture and the first read's
/// stat: the second read waits for the slot before it captures anything, so
/// it captures after the first read ends.
#[tokio::test]
async fn a_second_read_at_a_snapshot_captures_after_the_first_read_ends() {
    let fixture = Fixture::new(KeyPredicate::any()).await;
    let snapshot = fixture
        .namespace
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("snapshot".to_owned()),
            ..crate::CreateSnapshotOptions::default()
        })
        .await
        .expect("snapshot");
    let snapshot_id = &snapshot.snapshot_id;
    let namespace = &fixture.namespace;
    let events = Mutex::new(Vec::new());
    let captured = tokio::sync::Notify::new();
    let release = tokio::sync::Notify::new();
    let first = namespace.read_through_view_at_snapshot(snapshot_id, |view| {
        let (events, captured, release) = (&events, &captured, &release);
        async move {
            events.lock().expect("events").push("first captured");
            captured.notify_one();
            release.notified().await;
            let entry = view.stat("/a").await;
            events.lock().expect("events").push("first read");
            entry
        }
    });
    let second = namespace.read_through_view_at_snapshot(snapshot_id, |view| {
        let events = &events;
        async move {
            events.lock().expect("events").push("second captured");
            view.stat("/a").await
        }
    });
    let mut first = std::pin::pin!(first);
    let mut second = std::pin::pin!(second);
    tokio::select! {
        _ = first.as_mut() => panic!("the first read waits for its release"),
        () = captured.notified() => {}
    }
    assert!(futures::poll!(second.as_mut()).is_pending());
    fixture.assert_counts(1, 1);
    release.notify_one();
    let (first, second) = finish(futures::future::join(first, second)).await;
    first.expect("the first read");
    second.expect("the second read");
    assert_eq!(
        *events.lock().expect("events"),
        ["first captured", "first read", "second captured"]
    );
    fixture.runtime.shutdown().await.expect("shutdown");
}

/// Checks that a snapshot and an explicit fold from a session without a
/// position, which load the position and so read the WAL, take a read permit
/// for that load and release it before they wait for a fold permit. While the
/// test has the runtime's only read permit and every fold permit, the call
/// waits for the read permit and reads no WAL object. Once the test releases
/// the read permit, the call reads the tail and waits for a fold permit
/// without a read permit. It completes once the test releases the fold
/// permits.
#[tokio::test]
async fn a_cold_fold_reads_the_wal_with_a_read_permit_and_releases_it_before_its_fold_permit() {
    for snapshot in [true, false] {
        let fixture = Fixture::with_cache(
            KeyPredicate::content_blob(),
            crate::MetadataCache::builder()
                .max_head_bytes(0)
                .max_wal_tail_bytes(0)
                .build(),
        )
        .await;
        let namespace_id = fixture.namespace.id().clone();
        crate::test_support::drop_namespace_view(&fixture.runtime, &namespace_id).await;
        let budget = fixture.runtime.execution_budget();
        let read = budget.read_permit().await;
        let mut folds = Vec::new();
        for _ in 0..crate::execution_budget::DEFAULT_MAX_CONCURRENT_FOLDS.get() {
            folds.push(budget.fold_permit().await);
        }
        fixture.store.inner().reset();
        let wal = loonfs_objectstore::keys::wal_prefix(&namespace_id);
        let reads_the_wal = || {
            fixture
                .store
                .inner()
                .snapshot()
                .iter()
                .any(|operation| operation.key().starts_with(&wal))
        };
        let call = tokio::spawn({
            let namespace = fixture.namespace.clone();
            async move {
                if snapshot {
                    namespace.create_snapshot().await.map(drop)
                } else {
                    namespace.fold_wal().await.map(drop)
                }
            }
        });
        finish(async {
            while budget.stats().reads_waiting == 0
                && budget.stats().folds_waiting == 0
                && !reads_the_wal()
            {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(
            !reads_the_wal(),
            "snapshot={snapshot}: no WAL object is read before a read permit"
        );
        assert_eq!(budget.stats().reads_waiting, 1, "snapshot={snapshot}");
        drop(read);
        finish(async {
            while budget.stats().folds_waiting == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await;
        assert!(reads_the_wal(), "snapshot={snapshot}: the tail is read");
        assert_eq!(
            budget.stats().reads_running,
            0,
            "snapshot={snapshot}: the read permit is released before the wait for a fold permit"
        );
        drop(folds);
        finish(call)
            .await
            .expect("join the call")
            .unwrap_or_else(|error| panic!("snapshot={snapshot}: {error:?}"));
        fixture.runtime.shutdown().await.expect("shutdown");
    }
}
