//! Shared fixtures for the crate's integration tests.

use loonfs::publish::{CommitCandidate, CommitIntent};
use loonfs::test_support::OffsetWallClock;
use loonfs::{
    AdvanceRetentionFloorOptions, AdvanceRetentionResponse, Commit, CommitSeq, CompleteUploadBody,
    DeleteOptions, DirectoryPageCursor, Error, ErrorCode, FileBytes, FileRevisionsPager,
    FoldWalResponse, InodeChildrenPager, ListChangesResponse, LoonFs, LoonFsBuilder,
    MaintainMetadataOptions, Maintenance, MetadataMaintenanceResponse, Namespace,
    NamespaceDiagnostics, NamespaceId, PathEntriesPager, PathEntry, PutFileOptions, ReadOnly,
    SharedObjectStore, Snapshot, UploadId, UploadSession, Writable,
};
use loonfs_objectstore::local_fs_store::LocalFsStore;
pub(crate) use loonfs_test_support::block_on::block_on;
use loonfs_test_support::stores::{
    FailStore, InjectedError, KeyPredicate, OperationSelector, RecordedOperation, RecordingStore,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

/// Returns the object key of the WAL object at `wal_no`.
#[expect(
    clippy::disallowed_methods,
    reason = "a test names the WAL object that it reads or replaces"
)]
pub(crate) fn wal_key(namespace_id: &NamespaceId, wal_no: loonfs_types::WalNo) -> String {
    loonfs_objectstore::keys::wal_object(namespace_id, &wal_no)
}

/// Returns whether `operation` is a HEAD of one of the namespace's manifests,
/// which is the request that the writer session's check of its position
/// sends.
pub(crate) fn is_manifest_head(
    operation: &loonfs_test_support::stores::RecordedOperation,
    namespace_id: &NamespaceId,
) -> bool {
    let manifests = loonfs_objectstore::keys::metadata_manifest_prefix(namespace_id);
    matches!(
        operation,
        loonfs_test_support::stores::RecordedOperation::Head { key } if key.starts_with(&manifests)
    )
}

pub(crate) fn data_wal_put_for(
    namespace_id: &NamespaceId,
) -> impl Fn(&loonfs_test_support::stores::OperationContext<'_>) -> bool + Send + Sync + 'static {
    let prefix = loonfs_objectstore::keys::wal_prefix(namespace_id);
    move |operation| match operation.kind() {
        loonfs_test_support::stores::OperationKind::Put {
            bytes,
            mode: loonfs_objectstore::PutMode::CreateIfAbsent,
        } if operation.key().starts_with(&prefix) => {
            loonfs_types::format::wal::decode_wal_object_envelope_zstd(bytes).is_ok_and(
                |envelope| {
                    matches!(
                        envelope.payload().body,
                        loonfs_types::format::wal::WalObjectBody::Commits(_)
                    )
                },
            )
        }
        _ => false,
    }
}

pub(crate) fn folded_manifest_put(
    operation: &loonfs_test_support::stores::OperationContext<'_>,
) -> bool {
    match operation.kind() {
        loonfs_test_support::stores::OperationKind::Put {
            bytes,
            mode: loonfs_objectstore::PutMode::CreateIfAbsent,
        } if operation.key().contains("/manifests/") => {
            loonfs_types::format::manifest::decode_namespace_manifest_json(bytes).is_ok_and(
                |envelope| {
                    envelope.payload().folded_wal_no > loonfs_types::WalNo(0)
                        && !envelope.payload().status.is_deleted()
                },
            )
        }
        _ => false,
    }
}

/// Waits until `recording` has recorded an operation that `matches`, and
/// fails the test if none arrives within ten seconds.
pub(crate) async fn wait_for_operation<S>(
    recording: &RecordingStore<S>,
    matches: impl Fn(&RecordedOperation) -> bool,
) {
    let sent = loonfs_test_support::clock::bounded(std::time::Duration::from_secs(10), async {
        while !recording.snapshot().iter().any(&matches) {
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        sent.is_ok(),
        "the operation isn't sent: {:?}",
        recording.snapshot()
    );
}

pub(crate) fn store(root: &Path) -> SharedObjectStore {
    Arc::new(LocalFsStore::new(root).expect("create local-fs store"))
}

pub(crate) async fn writer_epoch(store: &SharedObjectStore, namespace_id: &NamespaceId) -> u64 {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_read_state()
        .await
        .expect("load namespace head")
        .writer_epoch
        .0
}

pub(crate) fn expect_code<T: std::fmt::Debug>(result: loonfs::Result<T>, code: ErrorCode) {
    let error = result.expect_err("operation must fail");
    assert_eq!(error.code(), code, "unexpected error: {error:?}");
}

pub(crate) async fn collect_path_entries(
    reader: &LoonFs<ReadOnly>,
    namespace_id: &NamespaceId,
    absolute_path: &str,
) -> loonfs::Result<loonfs::ListPathEntriesResponse> {
    let namespace = reader.namespace(namespace_id);
    let mut pager = namespace.list(absolute_path);
    let mut response = pager.next().await.expect("first page")?;
    while let Some(page) = pager.next().await {
        let page = page?;
        response.head_seq = page.head_seq;
        response.entries.extend(page.entries);
        response.next_cursor = page.next_cursor;
    }
    Ok(response)
}

pub(crate) async fn collect_snapshot_records(
    maintenance: &Maintenance,
    namespace_id: &NamespaceId,
) -> loonfs::Result<loonfs::ListSnapshotRecordsResponse> {
    let mut pager = maintenance.list_snapshot_records(namespace_id);
    let mut response = pager.next().await.expect("first page")?;
    while let Some(page) = pager.next().await {
        let page = page?;
        response.snapshots.extend(page.snapshots);
        response.next_cursor = page.next_cursor;
    }
    Ok(response)
}

/// Metadata maintenance options with an explicit fold threshold.
pub(crate) fn metadata_options(max_wal_tail_objects: u64) -> MaintainMetadataOptions {
    MaintainMetadataOptions {
        max_wal_tail_objects: std::num::NonZeroU64::new(max_wal_tail_objects)
            .expect("a fold threshold should be nonzero"),
    }
}

/// Runs compaction units of `namespace` until no family group is due, after
/// a fold of the tail when one is due. Under
/// a run policy whose delta run limit is one, such as the writer of
/// [`open_compacting_runtime_with_async`] has, every group ends in one base
/// run and the retention floor's rules have been applied.
pub(crate) async fn compact_until_done(namespace: &Namespace<Writable>) {
    for _ in 0..2 {
        let report = namespace
            .maintain_metadata_while_due(&loonfs::MaintenanceCancellation::new())
            .await
            .expect("compact metadata");
        // A tail below the fold thresholds leaves the outcome `due_at` the
        // time at which the tail reaches its fold age, when no unit is due.
        if matches!(
            report.outcome,
            loonfs::MetadataMaintenanceOutcome::CaughtUp
                | loonfs::MetadataMaintenanceOutcome::DueAt { .. }
        ) {
            return;
        }
    }
    panic!("compaction did not finish within 32 units");
}

/// One handle set per test fixture: a writer, its derived reader, and its
/// maintenance handle, exercised through the blocking helpers below. Every
/// maintenance call that publishes runs on the writer's sessions.
pub(crate) struct TestRuntime {
    pub(crate) writer: LoonFs<Writable>,
    pub(crate) reader: LoonFs<ReadOnly>,
    pub(crate) maintenance: Maintenance,
    /// The writer's wall clock, which a retention advance moves past the
    /// grace window of every commit that the fixture made.
    clock: Arc<OffsetWallClock>,
    /// The fixture holds one handle per namespace it writes, as a host
    /// would, so its helpers keep publishing through one session.
    namespaces: Mutex<HashMap<NamespaceId, Namespace<Writable>>>,
}

/// Creates the `demo` namespace on `runtime` and returns its id.
pub(crate) async fn namespace(runtime: &TestRuntime) -> NamespaceId {
    let namespace_id = loonfs_test_support::ids::namespace_id("demo");
    runtime
        .create_namespace(&namespace_id)
        .await
        .expect("create namespace");
    namespace_id
}

pub(crate) fn runtime(root: &Path, writer_id: &str) -> TestRuntime {
    open_runtime(store(root), writer_id)
}

pub(crate) fn open_runtime(store: SharedObjectStore, writer_id: &str) -> TestRuntime {
    open_runtime_with(store, writer_id, |builder| builder)
}

pub(crate) fn open_runtime_with(
    store: SharedObjectStore,
    writer_id: &str,
    configure: impl FnOnce(LoonFsBuilder<Writable>) -> LoonFsBuilder<Writable>,
) -> TestRuntime {
    block_on(open_runtime_with_async(store, writer_id, configure))
}

/// Async-test variant: opens the fixture inside the test's own runtime.
pub(crate) async fn open_runtime_async(store: SharedObjectStore, writer_id: &str) -> TestRuntime {
    open_runtime_with_async(store, writer_id, |builder| builder).await
}

pub(crate) async fn open_runtime_with_async(
    store: SharedObjectStore,
    writer_id: &str,
    configure: impl FnOnce(LoonFsBuilder<Writable>) -> LoonFsBuilder<Writable>,
) -> TestRuntime {
    open_fixture(store, writer_id, configure, |builder| builder).await
}

/// Opens the fixture like [`open_runtime_with_async`], with a writer whose
/// run policy has a delta run limit of one, so that [`compact_until_done`]
/// leaves one base run in each family group.
pub(crate) async fn open_compacting_runtime_with_async(
    store: SharedObjectStore,
    writer_id: &str,
    configure: impl FnOnce(LoonFsBuilder<Writable>) -> LoonFsBuilder<Writable>,
) -> TestRuntime {
    open_fixture(store, writer_id, configure, |builder| {
        builder.run_policy(loonfs_core::test_support::one_delta_run_policy())
    })
    .await
}

async fn open_fixture(
    store: SharedObjectStore,
    writer_id: &str,
    configure: impl FnOnce(LoonFsBuilder<Writable>) -> LoonFsBuilder<Writable>,
    configure_run_policy: impl FnOnce(LoonFsBuilder<Writable>) -> LoonFsBuilder<Writable>,
) -> TestRuntime {
    let clock = Arc::new(OffsetWallClock::default());
    let writer = configure(configure_run_policy(
        LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(writer_id))
            .wall_clock(Arc::clone(&clock) as Arc<dyn loonfs::WallClock>),
    ))
    .build()
    .await
    .expect("build writer")
    .with_actor(loonfs_test_support::test_actor());
    let reader = writer.read_only();
    let maintenance = writer.maintenance();
    TestRuntime {
        writer,
        reader,
        maintenance,
        clock,
        namespaces: Mutex::default(),
    }
}

impl TestRuntime {
    /// Advances the namespace's retention floor to the head through the
    /// fixture's writer session, with the writer's clock past the grace
    /// window, so the advance can pass every commit this fixture made.
    pub(crate) async fn advance_retention_floor(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<AdvanceRetentionResponse> {
        self.advance_retention_floor_with_options(
            namespace_id,
            &AdvanceRetentionFloorOptions::default(),
        )
        .await
    }

    /// Advances the namespace's retention floor toward `options.target`
    /// through the fixture's writer session, with the writer's clock past
    /// the grace window. An advance that moves the floor folds the
    /// namespace and publishes the floor in the manifest of its fold of what
    /// arrived.
    pub(crate) async fn advance_retention_floor_with_options(
        &self,
        namespace_id: &NamespaceId,
        options: &AdvanceRetentionFloorOptions,
    ) -> loonfs::Result<AdvanceRetentionResponse> {
        let namespace = self.namespace_writer(namespace_id).await?;
        self.clock
            .past_the_grace_window(namespace.advance_retention_floor_with_options(options))
            .await
    }

    /// Returns the handle this fixture holds for `namespace_id`, opening it
    /// on first use.
    pub(crate) async fn namespace_writer(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Namespace<Writable>> {
        let held = self
            .namespaces
            .lock()
            .expect("namespace writer map lock")
            .get(namespace_id)
            .cloned();
        if let Some(namespace) = held {
            return Ok(namespace);
        }
        let namespace = self.writer.open_namespace(namespace_id).await?;
        Ok(self
            .namespaces
            .lock()
            .expect("namespace writer map lock")
            .entry(namespace_id.clone())
            .or_insert(namespace)
            .clone())
    }

    /// Opens `namespace_id` again and holds the new handle in place of the
    /// one this fixture held, as a host does after the session ended. The
    /// open starts a new session when no live handle keeps one.
    pub(crate) async fn reopen_namespace_writer(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Namespace<Writable>> {
        self.namespaces
            .lock()
            .expect("namespace writer map lock")
            .remove(namespace_id);
        self.namespace_writer(namespace_id).await
    }

    pub(crate) async fn create_namespace(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<loonfs_types::NamespaceMetadata> {
        self.writer.create_namespace(namespace_id).await
    }

    pub(crate) async fn put_file(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
        bytes: &[u8],
    ) -> loonfs::Result<Commit> {
        let namespace = self.namespace_writer(namespace_id).await?;
        namespace.put_file(absolute_path, bytes).await
    }

    pub(crate) async fn put_file_with_options(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
        bytes: &[u8],
        options: &PutFileOptions,
    ) -> loonfs::Result<Commit> {
        let namespace = self.namespace_writer(namespace_id).await?;
        namespace
            .put_file_with_options(absolute_path, bytes, options)
            .await
    }

    /// Stats `absolute_path` with the entry's attributes.
    pub(crate) async fn stat(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<PathEntry> {
        let namespace = self.reader.namespace(namespace_id);
        namespace
            .stat_with_options(
                absolute_path,
                &loonfs::StatOptions {
                    include_attributes: loonfs_types::options::AttributeInclusion::Include,
                },
            )
            .await
    }

    pub(crate) async fn list_path(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<Vec<PathEntry>> {
        Ok(
            collect_path_entries(&self.reader, namespace_id, absolute_path)
                .await?
                .entries,
        )
    }

    pub(crate) async fn list_path_entries(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<loonfs::ListPathEntriesResponse> {
        collect_path_entries(&self.reader, namespace_id, absolute_path).await
    }

    pub(crate) fn list(&self, namespace_id: &NamespaceId, absolute_path: &str) -> PathEntriesPager {
        self.reader.namespace(namespace_id).list(absolute_path)
    }

    pub(crate) fn list_by_inode(
        &self,
        namespace_id: &NamespaceId,
        inode_id: loonfs::InodeId,
    ) -> InodeChildrenPager {
        self.reader.namespace(namespace_id).list_by_inode(inode_id)
    }

    pub(crate) fn list_file_revisions(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> FileRevisionsPager {
        self.reader
            .namespace(namespace_id)
            .list_file_revisions(absolute_path)
    }

    pub(crate) async fn create_snapshot(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Snapshot> {
        self.namespace_writer(namespace_id)
            .await?
            .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
                name: Some("test-snapshot".to_owned()),
                ..loonfs::CreateSnapshotOptions::default()
            })
            .await
    }

    pub(crate) async fn create_direct_put_upload_target(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<loonfs::uploads::DirectPutUploadTarget> {
        let namespace = self.namespace_writer(namespace_id).await?;
        namespace.create_direct_put_upload_target().await
    }

    pub(crate) async fn complete_direct_put(
        &self,
        namespace_id: &NamespaceId,
        upload_id: &UploadId,
        content: loonfs::UploadContentClaim,
    ) -> loonfs::Result<UploadSession> {
        let namespace = self.namespace_writer(namespace_id).await?;
        namespace
            .complete_upload(upload_id, CompleteUploadBody::DirectPut { content })
            .await
            .map(|completed| completed.response)
    }

    pub(crate) fn metadata_cache_stats(&self) -> loonfs::MetadataCacheStats {
        self.writer.metadata_cache().stats()
    }

    pub(crate) fn create_namespace_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<loonfs_types::NamespaceMetadata> {
        block_on(self.create_namespace(namespace_id))
    }

    pub(crate) fn fork_namespace_blocking(
        &self,
        source: &NamespaceId,
        target: &NamespaceId,
    ) -> loonfs::Result<loonfs_types::NamespaceMetadata> {
        block_on(self.writer.fork_namespace(source, target))
    }

    pub(crate) fn namespace_diagnostics_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<NamespaceDiagnostics> {
        block_on(self.maintenance.diagnostics(namespace_id))
    }

    pub(crate) fn maintain_metadata_blocking(
        &self,
        namespace_id: &NamespaceId,
        options: MaintainMetadataOptions,
    ) -> loonfs::Result<MetadataMaintenanceResponse> {
        block_on(
            block_on(self.namespace_writer(namespace_id))?
                .maintain_metadata_while_due_with_options(
                    &loonfs::MaintenanceCancellation::new(),
                    &options,
                ),
        )
    }

    pub(crate) fn fold_wal_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<FoldWalResponse> {
        block_on(block_on(self.namespace_writer(namespace_id))?.fold_wal())
    }

    pub(crate) fn stat_path_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<PathEntry> {
        block_on(self.stat(namespace_id, absolute_path))
    }

    pub(crate) fn list_path_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<Vec<PathEntry>> {
        block_on(self.list_path(namespace_id, absolute_path))
    }

    pub(crate) fn read_file_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<FileBytes> {
        let namespace = self.reader.namespace(namespace_id);
        block_on(namespace.read_file(absolute_path))
    }

    pub(crate) fn put_file_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
        bytes: &[u8],
    ) -> loonfs::Result<Commit> {
        block_on(self.put_file(namespace_id, absolute_path, bytes))
    }

    pub(crate) fn put_file_with_options_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
        bytes: &[u8],
        options: &PutFileOptions,
    ) -> loonfs::Result<Commit> {
        block_on(self.put_file_with_options(namespace_id, absolute_path, bytes, options))
    }

    pub(crate) fn create_directory_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.create_directory(absolute_path))
    }

    pub(crate) fn delete_path_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.delete_path(absolute_path))
    }

    pub(crate) fn delete_path_with_options_blocking(
        &self,
        namespace_id: &NamespaceId,
        absolute_path: &str,
        options: &DeleteOptions,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.delete_path_with_options(absolute_path, options))
    }

    pub(crate) fn move_path_blocking(
        &self,
        namespace_id: &NamespaceId,
        source_path: &str,
        destination_path: &str,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.move_path(source_path, destination_path))
    }

    pub(crate) fn copy_path_blocking(
        &self,
        namespace_id: &NamespaceId,
        source_path: &str,
        destination_path: &str,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.copy_path(source_path, destination_path))
    }

    pub(crate) fn begin_upload_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<UploadSession> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.create_upload())
    }

    pub(crate) fn upload_content_blocking(
        &self,
        namespace_id: &NamespaceId,
        upload_id: &UploadId,
        bytes: &[u8],
    ) -> loonfs::Result<UploadSession> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.put_upload_content(upload_id, bytes))
    }

    pub(crate) fn complete_upload_blocking(
        &self,
        namespace_id: &NamespaceId,
        upload_id: &UploadId,
    ) -> loonfs::Result<UploadSession> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.complete_upload(upload_id, CompleteUploadBody::ServiceProxied {}))
            .map(|completed| completed.response)
    }

    pub(crate) fn mutate_blocking(
        &self,
        namespace_id: &NamespaceId,
        request: CommitIntent,
    ) -> loonfs::Result<Commit> {
        let namespace = block_on(self.namespace_writer(namespace_id))?;
        block_on(namespace.commit(request))
    }

    pub(crate) fn mutate_batch_blocking(
        &self,
        namespace_id: &NamespaceId,
        requests: Vec<CommitIntent>,
    ) -> Vec<loonfs::Result<Commit>> {
        let namespace = match block_on(self.namespace_writer(namespace_id)) {
            Ok(namespace) => namespace,
            Err(error) => return requests.iter().map(|_| Err(error.clone())).collect(),
        };
        block_on(async move {
            // Admitted in one pass, before the publisher's worker can take
            // any of them, so the requests coalesce into one publication.
            let submissions = requests
                .into_iter()
                .map(|request| namespace.commit_candidate(CommitCandidate::new(request)));
            futures::future::join_all(submissions).await
        })
    }

    pub(crate) fn list_changes_blocking(
        &self,
        namespace_id: &NamespaceId,
        after_seq: CommitSeq,
    ) -> loonfs::Result<ListChangesResponse> {
        let namespace = self.reader.namespace(namespace_id);
        block_on(namespace.list_changes(after_seq).page())
    }

    pub(crate) fn create_snapshot_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<Snapshot> {
        block_on(self.create_snapshot(namespace_id))
    }

    pub(crate) fn advance_retention_floor_blocking(
        &self,
        namespace_id: &NamespaceId,
    ) -> loonfs::Result<AdvanceRetentionResponse> {
        block_on(self.advance_retention_floor(namespace_id))
    }
}

pub(crate) fn decode_directory_page_cursor(value: &str) -> DirectoryPageCursor {
    loonfs_types::decode_cursor(value).expect("decode directory cursor")
}

pub(crate) fn assert_core_error_kind<T>(result: loonfs::Result<T>, expected: ErrorCode) {
    match result {
        Err(Error::Core(error)) => assert_eq!(error.code(), expected),
        Err(error) => panic!("expected core error {expected:?}, got {error:?}"),
        Ok(_) => panic!("expected core error {expected:?}"),
    }
}

#[derive(Debug)]
pub(crate) struct RuntimeStoreProbe {
    pub(crate) store: SharedObjectStore,
    pub(crate) fail_wal_publish: Arc<FailStore<SharedObjectStore>>,
    pub(crate) wal_gets: Arc<RecordingStore<SharedObjectStore>>,
    pub(crate) manifest_gets: Arc<RecordingStore<SharedObjectStore>>,
}

impl RuntimeStoreProbe {
    pub(crate) fn new(root: &Path, namespace_id: &NamespaceId) -> Self {
        let inner: SharedObjectStore =
            Arc::new(LocalFsStore::new(root).expect("create local-fs store"));
        let wal_gets = Arc::new(RecordingStore::new(
            inner,
            KeyPredicate::prefix(loonfs_objectstore::keys::wal_prefix(namespace_id)),
        ));
        let manifest_gets = Arc::new(RecordingStore::new(
            wal_gets.clone() as SharedObjectStore,
            KeyPredicate::manifest(namespace_id),
        ));
        let fail_wal_publish = Arc::new(FailStore::new(
            manifest_gets.clone() as SharedObjectStore,
            KeyPredicate::prefix(loonfs_objectstore::keys::wal_prefix(namespace_id)),
            OperationSelector::PutCreateIfAbsent,
            InjectedError::Transport("lost WAL put".to_owned()),
        ));
        Self {
            store: fail_wal_publish.clone(),
            fail_wal_publish,
            wal_gets,
            manifest_gets,
        }
    }

    pub(crate) fn store(&self) -> SharedObjectStore {
        self.store.clone()
    }

    pub(crate) fn fail_wal_publish(&self) {
        self.fail_wal_publish.fail_all();
    }

    pub(crate) fn allow_wal_publish(&self) {
        self.fail_wal_publish.clear();
    }

    pub(crate) fn reset_wal_get_count(&self) {
        self.wal_gets.reset();
    }

    pub(crate) fn reset_control_get_counts(&self) {
        self.manifest_gets.reset();
        self.reset_wal_get_count();
    }

    pub(crate) fn wal_get_count(&self) -> usize {
        self.wal_gets.count(OperationSelector::Read)
    }

    pub(crate) fn manifest_get_count(&self) -> usize {
        self.manifest_gets.count(OperationSelector::Read)
    }
}

/// Restore options that restore the entry at `path`.
pub(crate) fn restore_deleted_at(path: &str) -> loonfs::RestoreDeletedOptions {
    loonfs::RestoreDeletedOptions {
        destination: loonfs::RestoreDeletedDestination::Path(
            loonfs::AbsolutePath::parse(path).expect("valid restore destination"),
        ),
        ..Default::default()
    }
}
