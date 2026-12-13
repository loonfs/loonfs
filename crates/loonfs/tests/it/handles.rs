//! Purpose-specific handle coverage: builder contracts, the background-work
//! policy, background-shutdown semantics, and cross-handle reads. Each test drives every
//! handle from one runtime fixture, matching the runtime-ownership contract
//! the handles document.

use crate::common::collect_path_entries;
use loonfs::publish::{parse_mutation_path, CommitIntent, FilesystemOperation};
use loonfs::{
    CommitId, CreateDirectoryOptions, Error, ErrorCode, FoldWalOutcome, FoldWalResponse, LoonFs,
    MaintainMetadataOptions, ManifestNo, NamespaceId, PutFileOptions, SharedObjectStore,
    StoreConfig, Writable,
};
use loonfs_core::test_support::WriterAt;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::local_fs_store::LocalFsStoreConfig;
use loonfs_objectstore::ObjectStore;
use loonfs_test_support::block_on::block_on;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    BlockingStore, FailStore, InjectedError, KeyPredicate, OperationSelector,
};
use std::assert_matches;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;

fn store_config(root: &Path) -> StoreConfig {
    StoreConfig::LocalFs(LocalFsStoreConfig {
        root: root.to_string_lossy().into_owned(),
        key_prefix: None,
    })
}

fn wal_tail_object_threshold() -> u64 {
    MaintainMetadataOptions::default()
        .max_wal_tail_objects
        .get()
}

fn wal_tail_object_count_past_threshold() -> u64 {
    wal_tail_object_threshold() + 1
}

fn writes_past_wal_tail_threshold() -> u32 {
    u32::try_from(wal_tail_object_count_past_threshold())
        .expect("WAL tail threshold plus one should fit in u32")
}

async fn writer(root: &Path) -> LoonFs<Writable> {
    LoonFs::builder(store_config(root), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("handle-test-writer"))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor())
}

/// Leaves the tail exactly at the write-stop bound: every write here is
/// admitted, and the next one is not.
async fn fill_wal_tail_to_write_stop<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) {
    let current = loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_read_state()
        .await
        .expect("tail state");
    loonfs_core::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("wal-tail-test-writer").expect("writer id"),
            now_ms: 1_000,
        },
    )
    .append_wal_objects(
        loonfs_core::limits::MAX_UNFOLDED_WAL_OBJECTS
            - (current.wal_no.0 - current.folded_wal_no.0)
            - 1,
    )
    .await
    .expect("fill WAL tail to write-stop bound");
}

#[test]
fn writer_reader_and_maintenance_share_a_namespace_through_store_config() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace
            .put_file("/docs/hello.txt", b"hello")
            .await
            .expect("put file");

        // A reader derived from the writer shares its caches.
        let derived = writer.read_only();
        let derived_namespace = derived.namespace(&namespace_id);
        let read = derived_namespace
            .read_file("/docs/hello.txt")
            .await
            .expect("read through derived reader");
        assert_eq!(read.bytes, b"hello");

        // A standalone reader opens its own store client from config and
        // still observes the write.
        let standalone = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("build standalone reader");
        let standalone_namespace = standalone.namespace(&namespace_id);
        let read = standalone_namespace
            .read_file("/docs/hello.txt")
            .await
            .expect("read through standalone reader");
        assert_eq!(read.bytes, b"hello");
        let entries = collect_path_entries(&standalone, &namespace_id, "/docs")
            .await
            .expect("list through standalone reader")
            .entries;
        assert_eq!(entries.len(), 1);

        // Maintenance inspects the same namespace through its own handle.
        let maintenance = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(
                "handle-test-maintenance",
            ))
            .build()
            .await
            .expect("build maintenance")
            .with_actor(loonfs_test_support::test_actor());
        let status = maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("namespace status");
        assert_eq!(status.namespace_id, namespace_id);
        assert_eq!(status.wal_tail_objects, 2);

        writer.shutdown().await.expect("shut down writer");
    });
}

#[test]
fn standalone_reader_builds_without_writer_identity() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace_writer = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace_writer
            .put_file("/docs/hello.txt", b"hello")
            .await
            .expect("put file");

        let reader = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("build standalone reader");
        let namespace = reader.namespace(&namespace_id);
        // The reader serves the full read surface without an identity.
        let stat = namespace
            .stat("/docs/hello.txt")
            .await
            .expect("stat through standalone reader");
        assert_eq!(stat.size_bytes(), Some(5));
        let entries = collect_path_entries(&reader, &namespace_id, "/docs")
            .await
            .expect("list through standalone reader")
            .entries;
        assert_eq!(entries.len(), 1);

        // The only identity on the current manifest is the writer's own
        // label, because a read records no identity.
        let store = LocalFsStore::new(temp_dir.path()).expect("open store for inspection");
        let manifest = loonfs_core::test_support::namespace_store(&store, &namespace_id)
            .load_current_manifest()
            .await
            .expect("load the current manifest");
        let writer_block = manifest
            .payload()
            .writer
            .clone()
            .expect("the manifest records the writer that published");
        assert_eq!(writer_block.writer_id.as_str(), "handle-test-writer");
        assert_ne!(
            writer_block.acquired_at_ms, 0,
            "the acquisition stamp is what tells two runs of one writer apart"
        );
    });
}

#[test]
fn maintenance_invalidates_the_runtimes_shared_read_caches() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        let maintenance = writer.clone();
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace_writer = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let reader = writer.read_only();
        let namespace = reader.namespace(&namespace_id);
        for round in 0..writes_past_wal_tail_threshold() {
            namespace_writer
                .put_file(&format!("/docs/file-{round}.txt"), b"body")
                .await
                .expect("put file");
        }
        namespace_writer
            .wait_for_fold()
            .await
            .expect("writer fold settles");
        namespace_writer
            .put_file("/docs/unfolded.txt", b"body")
            .await
            .expect("leave a tail below the threshold");
        let folded = maintenance
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold what the writer left");
        assert_matches!(
            folded,
            FoldWalResponse {
                outcome: FoldWalOutcome::Published,
                ..
            },
            "{folded:?}"
        );

        // Reads and writes on the writer's own runtime see the state the
        // step left behind, with no stale-cache error in between.
        namespace
            .stat("/docs/file-0.txt")
            .await
            .expect("read after maintenance is served from revalidated caches");
        namespace_writer
            .put_file("/docs/after-maintenance.txt", b"body")
            .await
            .expect("writes continue against the post-maintenance head");
        namespace
            .stat("/docs/after-maintenance.txt")
            .await
            .expect("read after write on the shared core");

        writer.shutdown().await.expect("shut down writer");
    });
}

#[test]
fn put_file_and_prepare_then_put_commit_equivalent_state() {
    let temp_dir = tempdir().expect("tempdir");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        let simple_namespace = NamespaceId::parse("simple-put").expect("valid simple namespace id");
        let prepared_namespace =
            NamespaceId::parse("prepared-put").expect("valid prepared namespace id");
        for namespace_id in [&simple_namespace, &prepared_namespace] {
            writer
                .create_namespace(namespace_id)
                .await
                .expect("create namespace");
        }
        let bytes = b"equivalent content";
        let prepared_namespace_writer = writer
            .open_namespace(&prepared_namespace)
            .await
            .expect("open namespace");
        let simple_namespace_writer = writer
            .open_namespace(&simple_namespace)
            .await
            .expect("open namespace");
        let commit_id = CommitId::parse("equivalent-put").expect("valid commit id");
        let options = PutFileOptions {
            commit: loonfs_types::options::CommitOptions {
                preconditions: Vec::new(),
                commit_id: Some(commit_id.clone()),
                message: None,
            },
            ..Default::default()
        };

        let simple = simple_namespace_writer
            .put_file_with_options("/file.txt", bytes, &options)
            .await
            .expect("put file bytes");
        let prepared = prepared_namespace_writer
            .prepare_content(bytes)
            .await
            .expect("prepare file bytes");
        let composed = prepared_namespace_writer
            .put_file_prepared_with_options("/file.txt", prepared, &options)
            .await
            .expect("put prepared file");

        assert_eq!(simple.commit_id, commit_id);
        assert_eq!(composed.commit_id, commit_id);
        assert_eq!(simple.committed_seq, composed.committed_seq);

        let reader = writer.read_only();
        let simple_namespace_reader = reader.namespace(&simple_namespace);
        let prepared_namespace_reader = reader.namespace(&prepared_namespace);
        let simple_stat = simple_namespace_reader
            .stat("/file.txt")
            .await
            .expect("stat simple put");
        let prepared_stat = prepared_namespace_reader
            .stat("/file.txt")
            .await
            .expect("stat prepared put");
        assert_eq!(simple_stat.revision_no(), prepared_stat.revision_no());
        assert_eq!(simple_stat.size_bytes(), prepared_stat.size_bytes());
        // The two paths staged their own content objects, so their
        // references name different objects and carry identical evidence.
        let simple_ref = simple_stat.content_ref().expect("simple put content ref");
        let prepared_ref = prepared_stat
            .content_ref()
            .expect("prepared put content ref");
        assert_ne!(simple_ref.content_id, prepared_ref.content_id);
        assert_eq!(simple_ref.size_bytes, prepared_ref.size_bytes);
        assert_eq!(simple_ref.checksum, prepared_ref.checksum);

        let simple_read = simple_namespace_reader
            .read_file("/file.txt")
            .await
            .expect("read simple put");
        let prepared_read = prepared_namespace_reader
            .read_file("/file.txt")
            .await
            .expect("read prepared put");
        assert_eq!(simple_read.bytes, bytes);
        assert_eq!(prepared_read.bytes, bytes);
    });
}

#[test]
fn an_ordinary_writer_folds_on_its_own_without_scheduled_maintenance() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        for round in 0..=(wal_tail_object_threshold() * 2) {
            namespace
                .put_file(&format!("/docs/file-{round}.txt"), b"body")
                .await
                .expect("put file");
        }
        namespace
            .wait_for_fold()
            .await
            .expect("settle the writer's fold");

        let maintenance = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(
                "handle-test-maintenance",
            ))
            .build()
            .await
            .expect("build maintenance")
            .with_actor(loonfs_test_support::test_actor());
        let status = maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("status after writes");
        assert_eq!(
            status.current_manifest_no,
            Some(ManifestNo(5)),
            "the writer should have folded twice on its own: {status:?}"
        );
        assert!(
            status.wal_tail_objects < wal_tail_object_threshold(),
            "the writer must keep its own tail below the fold threshold: {status:?}"
        );
    });
}

/// Checks that a new session's replay of a retained commit returns the
/// original commit at a preexisting write-stopped tail and starts a fold, and
/// that a new commit at that tail waits for the fold and is committed without
/// a retry.
#[test]
fn a_commit_at_a_preexisting_write_stopped_tail_waits_for_the_fold_and_is_committed() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let stalled = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(
                "handle-test-stalled-writer",
            ))
            .build()
            .await
            .expect("build the writer that leaves the debt")
            .with_actor(loonfs_test_support::test_actor());
        stalled
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let stalled_namespace_writer = stalled
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let mut replay_options = CreateDirectoryOptions::default();
        replay_options.commit.commit_id =
            Some(CommitId::parse("before-write-stop").expect("commit id"));
        let original = stalled_namespace_writer
            .create_directory_with_options("/before-write-stop", &replay_options)
            .await
            .expect("make the commit before the ceiling");
        let tail_store = LocalFsStore::new(temp_dir.path()).expect("open tail store");
        fill_wal_tail_to_write_stop(&tail_store, &namespace_id).await;
        stalled
            .shutdown()
            .await
            .expect("shut down the first writer");

        let blocking = Arc::new(BlockingStore::matching(
            tail_store,
            crate::common::folded_manifest_put,
        ));
        let writer = LoonFs::builder_with_store(blocking.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("handle-test-writer"))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        blocking.block_next();
        let replay = namespace
            .create_directory_with_options("/before-write-stop", &replay_options)
            .await
            .expect("replay succeeds while the tail remains at the bound");
        assert_eq!(replay, original);
        blocking.wait_until_blocked().await;
        let mut put = tokio::spawn({
            let namespace = namespace.clone();
            async move {
                namespace
                    .put_file("/write-stop/recovered.txt", b"body")
                    .await
            }
        });
        loonfs_test_support::clock::bounded(Duration::from_millis(200), &mut put)
            .await
            .expect_err("the commit waits for the parked fold");
        blocking.release();
        put.await
            .expect("join the commit")
            .expect("the commit is committed after the fold, without a retry");
        let maintenance = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(
                "handle-test-maintenance",
            ))
            .build()
            .await
            .expect("build maintenance")
            .with_actor(loonfs_test_support::test_actor());
        let status = maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("status after the folding publish");
        assert_eq!(status.wal_tail_objects, 1, "{status:?}");
        assert!(status.current_manifest_no.is_some(), "{status:?}");
        writer
            .shutdown()
            .await
            .expect("shut down writer background work");
    });
}

/// Checks that while every fold fails, a commit at the write stop waits for
/// the whole write-stop wait and returns `maintenance_required`, and that
/// once the store recovers, a commit at the write stop waits for a fold that
/// succeeds and is committed.
#[test]
fn a_failed_fold_preserves_the_write_stop_until_the_store_recovers() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let failing = Arc::new(FailStore::matching(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            crate::common::folded_manifest_put,
            InjectedError::PermissionDenied("manifest writes disabled".to_owned()),
        ));
        let store: SharedObjectStore = failing.clone();
        let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("fold-failure-writer"))
            .config(loonfs::RuntimeConfig {
                inline_content: loonfs::InlineContentPolicy {
                    inline_content_threshold_bytes: 0,
                    ..Default::default()
                },
                publication: loonfs::PublicationPolicy {
                    write_stop_wait_budget_ms: 2_000,
                    ..Default::default()
                },
                ..loonfs::RuntimeConfig::default()
            })
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        // The seed leaves room for a few commits below the write stop. The
        // first of them starts the session's fold, which fails, and the rest
        // check that commits continue after a failed fold.
        let rounds = 4;
        let seed_wal_objects = loonfs_core::limits::MAX_UNFOLDED_WAL_OBJECTS - rounds - 2;
        loonfs_core::test_support::NamespaceFixture::new(
            failing.as_ref(),
            &namespace_id,
            &WriterAt {
                writer_id: loonfs_types::WriterId::parse("fold-failure-seed").expect("writer id"),
                now_ms: 1_000,
            },
        )
        .append_wal_objects(seed_wal_objects)
        .await
        .expect("seed WAL tail over the fold trigger and below the write stop");
        // The open claims after the seed's writer, so the seed doesn't fence
        // the session.
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");

        failing.fail_all();
        for round in 0..rounds {
            namespace
                .put_file(&format!("/failed-fold/file-{round}.txt"), b"body")
                .await
                .expect("publishes below the write-stop bound continue after a failed fold");
        }
        let error = namespace
            .put_file("/failed-fold/refused.txt", b"body")
            .await
            .expect_err("the commit at the write stop waits for the whole write-stop wait");
        assert_eq!(error.code(), ErrorCode::MaintenanceRequired);

        failing.clear();
        namespace
            .put_file("/failed-fold/recovered.txt", b"body")
            .await
            .expect("the commit at the write stop is committed after the recovered fold");
        let maintenance =
            LoonFs::builder_with_store(failing as SharedObjectStore, loonfs::Context::Service)
                .writer_id(loonfs_test_support::ids::writer_id(
                    "handle-test-maintenance",
                ))
                .build()
                .await
                .expect("build maintenance")
                .with_actor(loonfs_test_support::test_actor())
                .maintenance();
        let status = maintenance
            .diagnostics(&namespace_id)
            .await
            .expect("status after fold recovery");
        assert_matches!(
            status.wal_tail_objects,
            1 | 2,
            "the fold in flight at recovery may have begun one commit early: {status:?}"
        );
    });
}

/// Checks that a new commit over the operation limit at the write stop
/// returns `invalid_request` at once: with the fold parked, a commit that
/// waited at the write stop would wait for the whole write-stop wait.
#[test]
fn an_over_limit_commit_at_the_write_stop_is_refused_without_waiting_for_a_fold() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let blocking = Arc::new(BlockingStore::matching(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            crate::common::folded_manifest_put,
        ));
        let writer = LoonFs::builder_with_store(blocking.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("handle-test-writer"))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        fill_wal_tail_to_write_stop(blocking.as_ref(), &namespace_id).await;
        blocking.arm();
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let request = CommitIntent {
            commit_id: CommitId::parse("over-limit").expect("commit id"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            preconditions: Vec::new(),
            operations: (0..=loonfs::publish::MAX_COMMIT_OPERATIONS)
                .map(|index| FilesystemOperation::CreateDirectory {
                    path: parse_mutation_path(&format!("/over-limit-{index}")).expect("path"),
                    parents: false,
                })
                .collect(),
        };
        let error =
            loonfs_test_support::clock::bounded(Duration::from_secs(5), namespace.commit(request))
                .await
                .expect("the commit returns before the write-stop wait of 30 s")
                .expect_err("the commit is over the operation limit");
        assert_eq!(error.code(), ErrorCode::InvalidRequest, "{error}");
        blocking.release();
        writer
            .shutdown()
            .await
            .expect("shut down writer background work");
    });
}

/// Checks that a new commit of inline content in a checksum algorithm other
/// than the store's returns `invalid_request` at once at the write stop, not
/// `maintenance_required` after the write-stop wait, because no fold can
/// make the request valid.
#[test]
fn a_commit_in_another_checksum_algorithm_at_the_write_stop_is_refused_without_waiting_for_a_fold()
{
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let blocking = Arc::new(BlockingStore::matching(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            crate::common::folded_manifest_put,
        ));
        assert_eq!(
            blocking.checksum_algorithm(),
            loonfs::ChecksumAlgorithm::Crc64nvme
        );
        let writer = LoonFs::builder_with_store(blocking.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("handle-test-writer"))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        fill_wal_tail_to_write_stop(blocking.as_ref(), &namespace_id).await;
        blocking.arm();
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        let value = loonfs::publish::PreparedContent::inline(
            bytes::Bytes::from_static(b"inline bytes"),
            loonfs::ChecksumAlgorithm::Crc32c,
        );
        let error = loonfs_test_support::clock::bounded(
            Duration::from_secs(5),
            namespace.put_file_prepared("/p", value),
        )
        .await
        .expect("the commit returns before the write-stop wait of 30 s")
        .expect_err("the commit uses another checksum algorithm");
        assert_eq!(error.code(), ErrorCode::InvalidRequest, "{error}");
        blocking.release();
        writer
            .shutdown()
            .await
            .expect("shut down writer background work");
    });
}

/// Checks that a commit whose WAL object crosses the fold threshold returns
/// while the fold it starts is parked at its manifest put, and that the
/// released fold publishes a manifest.
#[test]
fn a_threshold_crossing_publish_returns_before_its_fold_completes() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let blocking = Arc::new(BlockingStore::matching(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            crate::common::folded_manifest_put,
        ));
        let writer = LoonFs::builder_with_store(blocking.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("parked-fold-writer"))
            .build()
            .await
            .expect("build writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        loonfs_core::test_support::NamespaceFixture::new(
            blocking.inner(),
            &namespace_id,
            &WriterAt {
                writer_id: loonfs_types::WriterId::parse("parked-fold-seed").expect("writer id"),
                now_ms: 1_000,
            },
        )
        .append_wal_objects(wal_tail_object_threshold() - 1)
        .await
        .expect("seed the WAL tail below the fold threshold");
        // The open claims after the seed's writer, so the seed doesn't fence
        // the session.
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");

        blocking.block_next();
        let put = tokio::spawn({
            let namespace = namespace.clone();
            async move { namespace.put_file("/crossing.txt", b"body").await }
        });
        blocking.wait_until_blocked().await;
        let published = match loonfs_test_support::clock::bounded(Duration::from_secs(1), put).await
        {
            Ok(published) => published,
            Err(error) => {
                blocking.release();
                panic!("the publish waited for its parked fold: {error}");
            }
        };
        published
            .expect("join the crossing publish")
            .expect("the crossing publish succeeds");

        blocking.release();
        namespace
            .wait_for_fold()
            .await
            .expect("settle the released fold");
        let maintenance = writer.clone();
        let status = maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("inspect the folded namespace");
        assert!(status.current_manifest_no.is_some(), "{status:?}");
        writer.shutdown().await.expect("shut down writer");
    });
}

#[test]
fn a_shut_down_writer_refuses_mutations_and_keeps_reading() {
    // Shutdown is terminal for the write path only. Mutations are refused,
    // so nothing can cross the WAL threshold and start a fold after the
    // drain, while reads (which own no background work) read from
    // durable state exactly as before.
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        let namespace = writer.namespace(&namespace_id);
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace_writer = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace_writer
            .put_file("/docs/hello.txt", b"hello")
            .await
            .expect("put file before the shutdown");

        assert!(!writer.is_shutting_down());
        writer.shutdown().await.expect("shut down the writer");
        assert!(writer.is_shutting_down());
        // The shutdown's close folded the tail into manifest 4.
        let tail_at_shutdown =
            LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
                .writer_id(loonfs_test_support::ids::writer_id(
                    "handle-test-maintenance",
                ))
                .build()
                .await
                .expect("build maintenance")
                .with_actor(loonfs_test_support::test_actor())
                .maintenance()
                .diagnostics(&namespace_id)
                .await
                .expect("status after the shutdown")
                .wal_tail_objects;
        assert_eq!(tail_at_shutdown, 0, "the shutdown folded the tail");

        let refused = namespace_writer
            .put_file("/docs/after.txt", b"body")
            .await
            .expect_err("a mutation after shutdown must be refused");
        assert_eq!(refused.code(), ErrorCode::ShuttingDown);
        let read = namespace
            .read_file("/docs/hello.txt")
            .await
            .expect("reads survive the writer's shutdown");
        assert_eq!(read.bytes, b"hello");

        let maintenance = LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(
                "handle-test-maintenance",
            ))
            .build()
            .await
            .expect("build maintenance")
            .with_actor(loonfs_test_support::test_actor());
        let status = maintenance
            .maintenance()
            .diagnostics(&namespace_id)
            .await
            .expect("status after the shutdown");
        assert_eq!(
            status.current_manifest_no,
            Some(ManifestNo(4)),
            "a shut-down writer must not schedule folds: {status:?}"
        );
        assert_eq!(
            status.wal_tail_objects, tail_at_shutdown,
            "a refused mutation must leave the tail exactly as it was: {status:?}"
        );
    });
}

#[test]
fn builders_require_identity_and_a_runtime() {
    let temp_dir = tempdir().expect("tempdir");
    match block_on(LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service).build())
    {
        Err(Error::Config(_)) => {}
        Err(other) => panic!("expected config error for missing writer_id, got {other:?}"),
        Ok(_) => panic!("writer_id must be required"),
    }
    let error = loonfs_types::WriterId::parse("   ").expect_err("a blank writer_id");
    assert_eq!(error.reason(), "must not be blank");

    // Polling build() outside a Tokio runtime is a config error, not a panic.
    let outside_runtime = futures::executor::block_on(
        LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("handle-test-writer"))
            .build(),
    );
    match outside_runtime {
        Err(Error::Config(_)) => {}
        Err(other) => panic!("expected config error outside a runtime, got {other:?}"),
        Ok(_) => panic!("build must require an owning runtime"),
    }
}

/// Checks that a manifest check interval or a maximum staleness above the
/// revalidation bound fails both builds with a config error that
/// identifies the setting, and that both builds accept the bound itself.
#[test]
fn builders_reject_a_read_interval_above_the_revalidation_bound() {
    let temp_dir = tempdir().expect("tempdir");
    let bound = loonfs::READ_REVALIDATION_BOUND_MS;
    let builder = || {
        LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("interval-test"))
    };
    let assert_rejected = |result: loonfs::Result<()>, setting: &str| match result {
        Err(error @ Error::Config(_)) => assert_eq!(
            error.to_string(),
            format!(
                "invalid runtime config: `{setting}` must not exceed {bound}, the revalidation \
                 bound"
            )
        ),
        Err(other) => panic!("expected a config error for `{setting}`, got {other:?}"),
        Ok(()) => panic!("`{setting}` above the revalidation bound must fail the build"),
    };
    block_on(async {
        assert_rejected(
            builder()
                .config(loonfs::RuntimeConfig {
                    manifest_revalidation_interval_ms: bound + 1,
                    ..loonfs::RuntimeConfig::default()
                })
                .build()
                .await
                .map(drop),
            "manifest_revalidation_interval_ms",
        );
        assert_rejected(
            builder()
                .config(loonfs::RuntimeConfig {
                    max_staleness_ms: bound + 1,
                    ..loonfs::RuntimeConfig::default()
                })
                .build()
                .await
                .map(drop),
            "max_staleness_ms",
        );
        assert_rejected(
            builder()
                .read_only()
                .config(loonfs::RuntimeConfig {
                    manifest_revalidation_interval_ms: bound + 1,
                    ..loonfs::RuntimeConfig::default()
                })
                .build()
                .await
                .map(drop),
            "manifest_revalidation_interval_ms",
        );
        assert_rejected(
            builder()
                .read_only()
                .config(loonfs::RuntimeConfig {
                    max_staleness_ms: bound + 1,
                    ..loonfs::RuntimeConfig::default()
                })
                .build()
                .await
                .map(drop),
            "max_staleness_ms",
        );
        let writer = builder()
            .config(loonfs::RuntimeConfig {
                manifest_revalidation_interval_ms: bound,
                max_staleness_ms: bound,
                ..loonfs::RuntimeConfig::default()
            })
            .build()
            .await
            .expect("the bound itself is accepted");
        writer.shutdown().await.expect("shutdown");
        builder()
            .read_only()
            .config(loonfs::RuntimeConfig {
                manifest_revalidation_interval_ms: bound,
                max_staleness_ms: bound,
                ..loonfs::RuntimeConfig::default()
            })
            .build()
            .await
            .expect("the bound itself is accepted");
    });
}

/// Checks that a fold age at `MAX_TAIL_COMMIT_AGE_MS` fails the build with a
/// config error that identifies the setting, and that the build accepts a
/// fold age just below it.
#[test]
fn a_builder_rejects_a_fold_age_at_the_tail_commit_age_bound() {
    let temp_dir = tempdir().expect("tempdir");
    let bound = loonfs::MAX_TAIL_COMMIT_AGE_MS;
    let build = |fold_age_ms: u64| {
        LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("fold-age-test"))
            .config(loonfs::RuntimeConfig {
                fold_age_ms: std::num::NonZeroU64::new(fold_age_ms).expect("a nonzero fold age"),
                ..loonfs::RuntimeConfig::default()
            })
            .build()
    };
    block_on(async {
        match build(bound).await {
            Err(error @ Error::Config(_)) => assert_eq!(
                error.to_string(),
                format!(
                    "invalid runtime config: `fold_age_ms` must be less than {bound}, the \
                     maximum age of a commit in a WAL tail"
                )
            ),
            Err(other) => panic!("expected a config error for `fold_age_ms`, got {other:?}"),
            Ok(_) => panic!("a fold age at the bound must fail the build"),
        }
        build(bound - 1)
            .await
            .expect("a fold age below the bound is accepted")
            .shutdown()
            .await
            .expect("shutdown");
    });
}

#[test]
fn maintenance_snapshot_and_retention_are_explicit_one_shot_calls() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = namespace_id("demo");
    block_on(async {
        let writer = writer(temp_dir.path()).await;
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace
            .put_file("/docs/hello.txt", b"hello")
            .await
            .expect("put file");

        // A retention advance passes a commit once it's a grace window old,
        // so this runtime's clock is that far ahead of the writer's.
        let clock = Arc::new(ManualClock::at_system_time());
        clock.advance_ms(loonfs::GC_GRACE_WINDOW_MS);
        let maintenance_runtime =
            LoonFs::builder(store_config(temp_dir.path()), loonfs::Context::Service)
                .writer_id(loonfs_test_support::ids::writer_id(
                    "handle-test-maintenance",
                ))
                .wall_clock(clock)
                .build()
                .await
                .expect("build maintenance")
                .with_actor(loonfs_test_support::test_actor());
        let maintenance = maintenance_runtime.clone();
        let snapshot = maintenance_runtime
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .create_snapshot_with_options(&loonfs::CreateSnapshotOptions {
                name: Some("handle-snapshot".to_owned()),
                ..loonfs::CreateSnapshotOptions::default()
            })
            .await
            .expect("create snapshot");
        assert!(snapshot.snapshot_id.manifest_no() > ManifestNo(0));
        let retention = maintenance
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .advance_retention_floor()
            .await
            .expect("advance retention");
        assert_eq!(retention.retention_floor_seq, snapshot.captured_seq);
    });
}

#[tokio::test]
async fn namespace_deletion_drops_cached_reads_even_when_its_answer_is_lost() {
    for lost_answer in [false, true] {
        let directory = tempdir().expect("directory");
        let namespace_id = namespace_id("delete-lost-answer");
        let store = Arc::new(
            FailStore::new(
                LocalFsStore::new(directory.path()).expect("store"),
                KeyPredicate::manifest(&namespace_id),
                OperationSelector::PutCreateIfAbsent,
                InjectedError::Transport("lost acknowledgement".to_owned()),
            )
            .apply_then_fail(),
        );
        let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("delete-lost-answer"))
            .config(loonfs::RuntimeConfig {
                manifest_revalidation_interval_ms: loonfs::READ_REVALIDATION_BOUND_MS,
                ..loonfs::RuntimeConfig::default()
            })
            .build()
            .await
            .expect("writer")
            .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("namespace");
        let namespace_writer = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");
        namespace_writer
            .put_file("/file", b"data")
            .await
            .expect("put");
        writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the tail so the tombstone is the only manifest put");
        let reader = writer.read_only();
        let namespace = reader.namespace(&namespace_id);
        namespace.stat("/file").await.expect("warm read");
        if lost_answer {
            store.fail_next(1);
        }
        let deleted = namespace_writer.delete().await;
        assert_eq!(store.remaining(), 0);
        if lost_answer {
            let error = deleted.expect_err("the tombstone put's answer is lost");
            assert_eq!(error.code(), ErrorCode::OutcomeUnknown, "{error:?}");
        } else {
            deleted.expect("the deletion");
        }
        assert_eq!(
            namespace
                .stat("/file")
                .await
                .expect_err("the cached view is dropped")
                .code(),
            ErrorCode::NamespaceDeleted
        );
        writer.shutdown().await.expect("shutdown");
    }
}
