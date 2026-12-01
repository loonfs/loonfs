//! A write, a merge, or a replay planned on a manifest that a newer manifest
//! replaced, whose segments a collection removed, is planned again on the
//! current manifest.

use crate::common::{compact_until_done, expect_code};
use loonfs::{
    AttributeChanges, Commit, DestinationBehavior, ErrorCode, LoonFs, Namespace, NamespaceId,
    PutFileOptions, Writable,
};
use loonfs_objectstore::keys::{metadata_manifest_prefix, metadata_segment_prefix};
use loonfs_objectstore::layout::{parse_object_key, DurableObjectFamily};
use loonfs_objectstore::{local_fs_store::LocalFsStore, ObjectStore, ObjectStoreExtension};
use loonfs_test_support::ids::{attribute_key, attribute_text, writer_id};
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, MetadataMapStore, OperationSelector,
};
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use tempfile::tempdir;

type AgedBlockingStore = BlockingStore<MetadataMapStore<LocalFsStore>>;

/// The file that each namespace has before its forks and folds. The first
/// fold annotates it, and the plan under test applies a change to it, so
/// the plan reads the attributes row that the first fold wrote.
const SHARED_FILE: &str = "/a";

/// The content that a fork writes to [`SHARED_FILE`], which a merge or a
/// replay applies.
const FORKED_CONTENT: &[u8] = b"/a from the fork";

/// The files that the two folds write, one per fold.
const FOLDED_FILES: [&str; 2] = ["/e", "/g"];

/// The metadata segments that `namespace` has now.
async fn segment_keys(store: &impl ObjectStore, namespace: &NamespaceId) -> BTreeSet<String> {
    store
        .list_prefix(&metadata_segment_prefix(namespace))
        .await
        .expect("list metadata")
        .into_iter()
        .filter(|key| {
            parse_object_key(key)
                .is_some_and(|parsed| parsed.family() == DurableObjectFamily::MetadataSegment)
        })
        .collect()
}

/// Creates `namespace` with [`SHARED_FILE`] in it.
async fn create_namespace_with_shared_file(seed: &LoonFs<Writable>, namespace: &NamespaceId) {
    seed.create_namespace(namespace).await.expect("namespace");
    seed.open_namespace(namespace)
        .await
        .expect("open namespace")
        .put_file(SHARED_FILE, SHARED_FILE.as_bytes())
        .await
        .expect("the shared file");
}

/// Replaces [`SHARED_FILE`]'s content with [`FORKED_CONTENT`] in `fork`.
async fn change_shared_file(seed: &LoonFs<Writable>, fork: &NamespaceId) {
    seed.open_namespace(fork)
        .await
        .expect("open the fork")
        .put_file_with_options(
            SHARED_FILE,
            FORKED_CONTENT,
            &PutFileOptions {
                behavior: DestinationBehavior::Replace,
                ..Default::default()
            },
        )
        .await
        .expect("a commit in the fork");
}

/// Sets the attribute `key` to `value` on [`SHARED_FILE`].
async fn annotate_shared_file(
    namespace: &Namespace<Writable>,
    key: &str,
    value: &str,
) -> loonfs::Result<Commit> {
    namespace
        .update_attributes(
            SHARED_FILE,
            AttributeChanges {
                set: BTreeMap::from([(attribute_key(key), attribute_text(value))]),
                ..Default::default()
            },
        )
        .await
}

/// Folds `namespace` once per file of [`FOLDED_FILES`], so the compaction
/// below rewrites both folds' segments. The first fold also annotates
/// [`SHARED_FILE`], so its newest attributes row is in a segment that the
/// collection removes.
async fn fold_twice(seed: &LoonFs<Writable>, namespace: &NamespaceId) {
    let seed_namespace = seed
        .open_namespace(namespace)
        .await
        .expect("open namespace");
    let seed_maintenance = seed.clone();
    annotate_shared_file(&seed_namespace, "folded", "yes")
        .await
        .expect("annotate the shared file");
    for path in FOLDED_FILES {
        seed_namespace
            .put_file(path, path.as_bytes())
            .await
            .expect("file");
        seed_maintenance
            .open_namespace(namespace)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the file");
    }
}

/// Returns a store that blocks the next metadata segment read, and the set
/// of segment keys that, with every manifest of `namespace`, report an
/// ancient age, so a collection removes a replaced manifest's segments at
/// once.
fn aged_blocking_store(
    directory: &Path,
    namespace: &NamespaceId,
) -> (Arc<AgedBlockingStore>, Arc<Mutex<BTreeSet<String>>>) {
    let old_segments = Arc::new(Mutex::new(BTreeSet::<String>::new()));
    let selected = old_segments.clone();
    let manifest_prefix = metadata_manifest_prefix(namespace);
    let store = Arc::new(BlockingStore::new(
        MetadataMapStore::aged(
            LocalFsStore::new(directory).expect("store"),
            KeyPredicate::new(move |key| {
                key.starts_with(&manifest_prefix)
                    || selected.lock().expect("old segments").contains(key)
            }),
        ),
        KeyPredicate::metadata_segment(),
        OperationSelector::Get,
    ));
    (store, old_segments)
}

/// Selects every metadata segment that `namespace` has now, so a collection
/// removes the ones that a compaction replaces.
async fn select_old_segments(
    store: &impl ObjectStore,
    namespace: &NamespaceId,
    old_segments: &Mutex<BTreeSet<String>>,
) {
    let keys = segment_keys(store, namespace).await;
    old_segments.lock().expect("old segments").extend(keys);
}

/// Claims `namespace` for its session with a commit that reads no segment,
/// so the session has its writer epoch and a position, and its compaction
/// below plans from the position while the commit under test plans. A cold
/// writer's first commit loads, claims and plans with the session's engine
/// locked, so the session's compaction couldn't run while that commit's plan
/// waits.
async fn claim(namespace: &Namespace<Writable>) {
    namespace
        .create_directory("/claimed")
        .await
        .expect("the session claims the namespace");
}

/// Opens the runtime that seeds the namespace on `store`, with the default
/// compaction policy, so the seed's own compaction leaves the delta runs
/// that the cold writer's compaction replaces.
async fn seed_runtime(store: Arc<AgedBlockingStore>) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("seed"))
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor())
}

/// Opens a runtime on `store` under `name`, which caches no segment of the
/// namespace it reads, and whose sessions compact every family group that
/// has a delta run.
async fn cold_runtime(store: Arc<AgedBlockingStore>, name: &str) -> LoonFs<Writable> {
    LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id(name))
        .run_policy(loonfs_core::test_support::one_delta_run_policy())
        .build()
        .await
        .expect("runtime")
        .with_actor(loonfs_test_support::test_actor())
}

/// Waits until the plan's segment read is blocked, replaces the manifest of
/// `namespace`'s session with the session's own compaction, removes the
/// replaced manifest's segments with a collection, and lets the read go on.
async fn replace_and_collect(
    store: &AgedBlockingStore,
    writer: &LoonFs<Writable>,
    namespace: &Namespace<Writable>,
) {
    loonfs_test_support::clock::bounded(
        std::time::Duration::from_secs(10),
        store.wait_until_blocked(),
    )
    .await
    .expect("the plan reached an uncached segment");
    compact_until_done(namespace).await;
    let gc = writer.maintenance().gc(namespace.id()).await.expect("GC");
    assert!(
        gc.deleted.metadata_segments > 0,
        "the collection removed the replaced manifest's segments"
    );
    store.release();
}

/// Checks through a fresh reader that `namespace` has the folded files,
/// that [`SHARED_FILE`] contains `content`, and that its attributes have each
/// of `attributes`.
async fn assert_shared_file(
    store: Arc<AgedBlockingStore>,
    namespace: &NamespaceId,
    content: &[u8],
    attributes: &[(&str, &str)],
) {
    let reader = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .build()
        .await
        .expect("fresh reader");
    let read_namespace = reader.namespace(namespace);
    for path in FOLDED_FILES {
        let file = read_namespace.read_file(path).await.expect("read the file");
        assert_eq!(file.bytes, path.as_bytes(), "{path}");
    }
    let file = read_namespace
        .read_file(SHARED_FILE)
        .await
        .expect("read the shared file");
    assert_eq!(file.bytes, content);
    let entry = read_namespace
        .stat_with_options(
            SHARED_FILE,
            &loonfs::StatOptions {
                include_attributes: loonfs_types::options::AttributeInclusion::Include,
            },
        )
        .await
        .expect("stat the shared file");
    let projection = entry.attributes.expect("the shared file's attributes");
    for (key, value) in attributes {
        assert_eq!(
            projection.attributes.get(&attribute_key(key)),
            Some(&attribute_text(value)),
            "{key}"
        );
    }
}

/// Checks that a writer whose session planned a commit on a manifest that
/// the session's own compaction replaced, and whose segments a collection
/// then removed, plans the commit again on the current manifest and commits
/// it, instead of reporting the namespace corrupt.
#[tokio::test]
async fn a_write_planned_on_a_replaced_manifest_commits_on_the_current_one() {
    let directory = tempdir().expect("tempdir");
    let namespace = NamespaceId::parse("writer-gc-probe").expect("namespace");
    let (store, old_segments) = aged_blocking_store(directory.path(), &namespace);
    let seed = seed_runtime(store.clone()).await;
    create_namespace_with_shared_file(&seed, &namespace).await;
    fold_twice(&seed, &namespace).await;
    seed.shutdown().await.expect("end the seed writer");
    select_old_segments(store.as_ref(), &namespace, &old_segments).await;

    let writer = cold_runtime(store.clone(), "cold-writer").await;
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    claim(&namespace_writer).await;
    store.block_next();
    let write = annotate_shared_file(&namespace_writer, "written", "cold");
    let (committed, ()) = tokio::join!(
        write,
        replace_and_collect(&store, &writer, &namespace_writer)
    );
    committed.expect("the write commits on the current manifest");

    assert_shared_file(
        store,
        &namespace,
        SHARED_FILE.as_bytes(),
        &[("folded", "yes"), ("written", "cold")],
    )
    .await;
    writer.shutdown().await.expect("shut down the writer");
}

/// Checks that a merge whose plan read this namespace on a manifest that the
/// session's own compaction replaced, and whose segments a collection then
/// removed, plans again on the current manifest and commits, instead of
/// reporting the namespace corrupt.
#[tokio::test]
async fn a_merge_planned_on_a_replaced_manifest_commits_on_the_current_one() {
    let directory = tempdir().expect("tempdir");
    let namespace = NamespaceId::parse("merge-gc-probe").expect("namespace");
    let fork = NamespaceId::parse("merge-gc-probe-fork").expect("fork");
    let (store, old_segments) = aged_blocking_store(directory.path(), &namespace);
    let seed = seed_runtime(store.clone()).await;
    create_namespace_with_shared_file(&seed, &namespace).await;
    // The fork keeps the manifest before the folds below, so the collection
    // can remove the folds' segments once a compaction replaces them.
    seed.fork_namespace(&namespace, &fork).await.expect("fork");
    change_shared_file(&seed, &fork).await;
    fold_twice(&seed, &namespace).await;
    seed.shutdown().await.expect("end the seed writer");
    select_old_segments(store.as_ref(), &namespace, &old_segments).await;

    let writer = cold_runtime(store.clone(), "cold-writer").await;
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    claim(&namespace_writer).await;
    store.block_next();
    let merge = namespace_writer.merge_fork(&fork);
    let (merged, ()) = tokio::join!(
        merge,
        replace_and_collect(&store, &writer, &namespace_writer)
    );
    merged.expect("the merge commits on the current manifest");

    assert_shared_file(store, &namespace, FORKED_CONTENT, &[("folded", "yes")]).await;
    writer.shutdown().await.expect("shut down the writer");
}

/// Checks that a replay commit whose plan read the rebase's new fork on a
/// manifest that the session's own compaction replaced, and whose segments
/// a collection then removed, plans again on the current manifest and
/// commits, instead of reporting the new fork corrupt.
#[tokio::test]
async fn a_replay_planned_on_a_replaced_manifest_commits_on_the_current_one() {
    let directory = tempdir().expect("tempdir");
    let main = NamespaceId::parse("replay-gc-probe").expect("namespace");
    let fork = NamespaceId::parse("replay-gc-probe-fork").expect("fork");
    let rebase = NamespaceId::parse("replay-gc-probe-rebase").expect("new fork");
    let (store, old_segments) = aged_blocking_store(directory.path(), &rebase);
    let seed = seed_runtime(store.clone()).await;
    create_namespace_with_shared_file(&seed, &main).await;
    seed.fork_namespace(&main, &fork).await.expect("fork");
    change_shared_file(&seed, &fork).await;
    seed.fork_namespace_for_rebase(&main, &fork, &rebase)
        .await
        .expect("the rebase's new fork");
    fold_twice(&seed, &rebase).await;
    seed.shutdown().await.expect("end the seed writer");
    select_old_segments(store.as_ref(), &rebase, &old_segments).await;

    let writer = cold_runtime(store.clone(), "cold-writer").await;
    let rebase_writer = writer
        .open_namespace(&rebase)
        .await
        .expect("open the new fork");
    claim(&rebase_writer).await;
    store.block_next();
    let replay = rebase_writer.replay_fork(&fork);
    let (replayed, ()) = tokio::join!(replay, replace_and_collect(&store, &writer, &rebase_writer));
    let replayed = replayed.expect("the replay commits on the current manifest");
    assert_eq!(replayed.conflicts, Vec::new());

    assert_shared_file(store, &rebase, FORKED_CONTENT, &[("folded", "yes")]).await;
    writer.shutdown().await.expect("shut down the writer");
}

/// Checks that a merge whose plan finds a segment of this namespace's
/// current manifest missing, with no newer manifest, reports the namespace
/// corrupt.
#[tokio::test]
async fn a_merge_plan_that_finds_a_segment_missing_under_the_current_manifest_reports_corruption() {
    let directory = tempdir().expect("tempdir");
    let namespace = NamespaceId::parse("merge-corrupt-probe").expect("namespace");
    let fork = NamespaceId::parse("merge-corrupt-probe-fork").expect("fork");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let seed = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("seed"))
        .build()
        .await
        .expect("seed writer")
        .with_actor(loonfs_test_support::test_actor());
    create_namespace_with_shared_file(&seed, &namespace).await;
    seed.fork_namespace(&namespace, &fork).await.expect("fork");
    change_shared_file(&seed, &fork).await;
    let inherited = segment_keys(store.as_ref(), &namespace).await;
    fold_twice(&seed, &namespace).await;
    seed.shutdown().await.expect("end the seed writer");
    // The segments that only this namespace's current manifest lists go
    // missing, and the fork keeps reading the ones it inherited.
    let own = segment_keys(store.as_ref(), &namespace).await;
    assert!(own.len() > inherited.len());
    for key in own.difference(&inherited) {
        store.delete(key).await.expect("remove the segment");
    }

    let writer = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("cold-writer"))
        .build()
        .await
        .expect("cold writer")
        .with_actor(loonfs_test_support::test_actor());
    let namespace_writer = writer
        .open_namespace(&namespace)
        .await
        .expect("open namespace");
    expect_code(
        namespace_writer.merge_fork(&fork).await,
        ErrorCode::NamespaceCorrupt,
    );
    writer.shutdown().await.expect("shut down the writer");
}

/// Checks that a fork of a namespace whose WAL tail appends to a folded file
/// returns `namespace_corrupt` when the source's segment that has the file's
/// layout row is listed by the source's current manifest but deleted from
/// the store. The fork folds the source's tail into its manifest 2 and reads
/// the layout row through its manifest 1, which lists the source's runs. The
/// fork runs in a runtime that caches none of the source's segments. The test
/// checks the final `namespace_corrupt` and nothing more.
#[tokio::test]
async fn a_fork_whose_sources_layout_segment_is_missing_reports_corruption() {
    use loonfs_types::format::manifest::MetadataRowFamily;
    let directory = tempdir().expect("tempdir");
    let source = NamespaceId::parse("fork-corrupt-source").expect("namespace");
    let fork = NamespaceId::parse("fork-corrupt-fork").expect("fork");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let seed = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(writer_id("seed"))
        .build()
        .await
        .expect("seed writer")
        .with_actor(loonfs_test_support::test_actor());
    seed.create_namespace(&source).await.expect("namespace");
    seed.open_namespace(&source)
        .await
        .expect("open the source")
        .put_file(SHARED_FILE, &[b's'; 1024])
        .await
        .expect("the shared file");
    seed.open_namespace(&source)
        .await
        .expect("open namespace")
        .fold_wal()
        .await
        .expect("fold the shared file");
    seed.open_namespace(&source)
        .await
        .expect("open the source")
        .append_file(SHARED_FILE, b" and more")
        .await
        .expect("append to the shared file");
    let current = loonfs_core::test_support::namespace_store(store.clone(), &source)
        .load_current_manifest()
        .await
        .expect("the source's manifest");
    for segment in current
        .payload()
        .runs
        .iter()
        .flat_map(|run| run.segments.iter())
        .filter(|segment| segment.family == MetadataRowFamily::ContentLayouts)
    {
        store
            .delete(&loonfs_objectstore::keys::metadata_segment_object_key(
                segment,
            ))
            .await
            .expect("remove the layout segment");
    }
    seed.shutdown().await.expect("shut down the seed writer");
    // A runtime that caches none of the source's segments forks it.
    let forker = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id("forker"))
        .build()
        .await
        .expect("forking runtime")
        .with_actor(loonfs_test_support::test_actor());
    expect_code(
        forker.fork_namespace(&source, &fork).await,
        ErrorCode::NamespaceCorrupt,
    );
    forker
        .shutdown()
        .await
        .expect("shut down the forking runtime");
}
