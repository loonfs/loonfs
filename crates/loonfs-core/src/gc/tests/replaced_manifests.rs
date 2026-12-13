//! Replaced manifests: a manifest that is neither current nor kept by a snapshot, and the
//! segments only it lists, go by age alone.

use super::*;
use crate::authorize::{Authorizer, ReadAccess};
use crate::compaction::CompactionUnitOutcome;
use crate::manifest::tests::{dropped_segments, segment_keys};
use crate::namespace::control::LoadedManifest;
use loonfs_types::MetadataFamilyGroup;

/// A time strictly past the grace window for every object that reports an
/// ancient age.
const NOW_MS: u64 = GC_GRACE_WINDOW_MS + 1;

/// Writes and folds two files over `store`, whose objects all report an
/// ancient age, then collects every manifest before the current one, and
/// returns the fixture that wrote them, whose run policy has a delta run
/// limit of one, and the current manifest.
async fn seed_segments<S: ObjectStore + Clone>(
    store: S,
    namespace_id: &NamespaceId,
) -> (crate::test_support::NamespaceFixture<S>, LoadedManifest) {
    let fixture =
        crate::test_support::NamespaceFixture::new(store.clone(), namespace_id, &context(1_000))
            .with_run_policy(crate::test_support::one_delta_run_policy());
    fixture.create().await.expect("bootstrap");
    for name in ["one", "two"] {
        fixture
            .write_file_bytes(&format!("/docs/{name}"), b"body\n", None)
            .await
            .expect("write a file");
        fixture.folded_manifest().await.expect("fold");
    }
    assert!(store
        .list_prefix(&snapshot_prefix(namespace_id))
        .await
        .expect("list snapshots")
        .is_empty());
    let namespace = crate::test_support::namespace_store(&store, namespace_id);
    namespace
        .gc(&context(NOW_MS).clock())
        .await
        .expect("collect the earlier manifests");
    let previous = namespace
        .load_current_manifest()
        .await
        .expect("previous manifest");
    assert_eq!(
        store
            .list_prefix(&metadata_manifest_prefix(namespace_id))
            .await
            .expect("list manifests"),
        std::slice::from_ref(&previous.object_key)
    );
    (fixture, previous)
}

/// Compacts the bindings group through `fixture`'s writer session, and
/// returns the manifest that the unit published.
async fn compact_bindings<S: ObjectStore + Clone>(
    fixture: &crate::test_support::NamespaceFixture<S>,
) -> LoadedManifest {
    let outcome = fixture
        .compact_from_current()
        .await
        .expect("compact bindings");
    assert_matches!(
        outcome,
        CompactionUnitOutcome::Published {
            group: MetadataFamilyGroup::Bindings,
            ..
        }
    );
    fixture
        .namespace()
        .load_current_manifest()
        .await
        .expect("compacted manifest")
}

async fn assert_objects_exist<S: ObjectStore>(store: &S, keys: &BTreeSet<String>, exists: bool) {
    for key in keys {
        assert_eq!(
            store.head(key).await.expect("head object").is_some(),
            exists,
            "{key}"
        );
    }
}

async fn exists<S: ObjectStore>(store: &S, key: &str) -> bool {
    store.head(key).await.expect("head object").is_some()
}

/// Checks that the first collection after a bindings compaction deletes the
/// replaced manifest and every segment that only it lists, once both are
/// older than their grace windows, and keeps the current manifest and its
/// segments, so a lazy read through a view on the replaced manifest finds a
/// segment missing and returns `manifest_replaced`.
#[tokio::test]
async fn a_replaced_manifest_and_its_own_segments_go_at_the_first_pass_once_old_enough() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (fixture, previous) = seed_segments(&store, &namespace_id).await;
    // Load without shared caches and leave path reads until after the
    // collection, so resolving /docs/one needs the bindings that the
    // compaction drops.
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let view = namespace
        .load_current_metadata_view()
        .await
        .expect("retain the previous view");
    let current = compact_bindings(&fixture).await;
    assert_eq!(
        current.manifest().manifest_no.0,
        previous.manifest().manifest_no.0 + 1
    );
    let current_segments = segment_keys(&current);
    let dropped = dropped_segments(&previous, &current);

    // The current manifest is seconds old, and every other object reports
    // an ancient age.
    let recent = MetadataMapStore::new(
        &store,
        KeyPredicate::exact(&current.object_key),
        |mut metadata| {
            metadata.last_modified_at_ms = Some(NOW_MS - 1_000);
            metadata
        },
    );
    let report = crate::test_support::namespace_store(&recent, &namespace_id)
        .gc(&context(NOW_MS).clock())
        .await
        .expect("collection");
    assert!(!exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &dropped, false).await;
    assert!(exists(&store, &current.object_key).await);
    assert_objects_exist(&store, &current_segments, true).await;
    assert_eq!(report.deleted.manifests, 1);
    assert_eq!(report.deleted.metadata_segments, dropped.len() as u64);

    let error = view
        .read_file_bytes("/docs/one", None, &ReadAccess::live(Authorizer::Service))
        .await
        .expect_err("the replaced view's bindings are gone");
    assert_matches!(error, CoreError::ManifestReplaced { .. }, "{error:?}");
}

/// Checks that a batch of a displaced writer that wrote nothing returns
/// `manifest_replaced` for every request when one of them finds a segment of
/// its view missing, because the new writer compacted the bindings and a
/// collection deleted the replaced segments, and not a head refusal that
/// the replaced view computed for another request. The new writer's view
/// still reads, and publishing the batch again, as the runtime does after
/// `manifest_replaced`, returns `writer_fenced` for both requests.
#[tokio::test]
async fn a_batch_without_a_put_on_a_collected_view_plans_every_request_again() {
    use crate::test_support::create_directory_request;
    use loonfs_types::{CommitPrecondition, CommitSeq};

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (old_writer, previous) = seed_segments(&store, &namespace_id).await;
    let head = crate::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("head")
        .seq;

    // A new writer claims the namespace and compacts the bindings group.
    // Every manifest is seconds old, so the old writer's manifest stays, and
    // a collection deletes the segments that only that manifest lists, which
    // report an ancient age.
    let new_writer = crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &writer_at("new-writer", 1_000),
    )
    .with_run_policy(crate::test_support::one_delta_run_policy());
    let current = compact_bindings(&new_writer).await;
    let dropped = dropped_segments(&previous, &current);
    let recent = MetadataMapStore::new(
        &store,
        KeyPredicate::manifest(&namespace_id),
        |mut metadata| {
            metadata.last_modified_at_ms = Some(NOW_MS - 1_000);
            metadata
        },
    );
    crate::test_support::namespace_store(&recent, &namespace_id)
        .gc(&context(NOW_MS).clock())
        .await
        .expect("collection");
    assert!(exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &dropped, false).await;
    crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_metadata_view()
        .await
        .expect("the new writer's view")
        .read_file_bytes("/docs/one", None, &ReadAccess::live(Authorizer::Service))
        .await
        .expect("the new writer's view reads");

    // The first request needs a binding lookup, and the second only the
    // head, which it expects one commit past the old writer's.
    let mut head_checked = create_directory_request("head-checked", "head-checked");
    head_checked.preconditions = vec![CommitPrecondition::NamespaceHead {
        expected_head_seq: CommitSeq(head.0 + 1),
    }];
    let candidates = vec![
        CommitCandidate::new(create_directory_request("lookup", "docs/one")),
        CommitCandidate::new(head_checked),
    ];
    let clock = context(NOW_MS).clock();
    let mut session = old_writer.session().await;
    let results = session.publish_batch(&candidates, &clock).await.results;
    assert_matches!(
        results.as_slice(),
        [
            Err(CoreError::ManifestReplaced { .. }),
            Err(CoreError::ManifestReplaced { .. }),
        ]
    );
    let results = session.publish_batch(&candidates, &clock).await.results;
    assert_matches!(
        results.as_slice(),
        [
            Err(CoreError::WriterFenced(_)),
            Err(CoreError::WriterFenced(_))
        ]
    );
}

/// Checks that a batch whose WAL put succeeds reports the sequence it
/// published when another of its requests finds a segment of its view
/// missing, because the same writer installed a compaction during the batch
/// and a collection deleted the replaced segments. The published request
/// keeps its commit, and only the other request returns `manifest_replaced`.
#[tokio::test]
async fn a_batch_with_a_put_on_a_collected_view_reports_its_published_sequence() {
    use crate::test_support::create_directory_request;
    use loonfs_objectstore::keys::metadata_segment_prefix;
    use loonfs_test_support::stores::{BlockingStore, OperationSelector};

    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced").expect("namespace");
    let store = BlockingStore::new(
        MetadataMapStore::aged(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ),
        KeyPredicate::prefix(metadata_segment_prefix(&namespace_id)),
        OperationSelector::Read,
    );
    let (fixture, _previous) = seed_segments(&store, &namespace_id).await;
    let mut session = fixture.session().await;
    let position = session.writer_position().expect("the session's position");
    let lane = session.publication_lane();

    // The first request's path sorts before every binding, so it reads no
    // segment, and the second request needs the bindings that the
    // compaction drops.
    let candidates = vec![
        CommitCandidate::new(create_directory_request("fresh", "a-fresh")),
        CommitCandidate::new(create_directory_request("lookup", "docs/one")),
    ];
    let clock = context(NOW_MS).clock();
    store.block_next();
    let batch = session.publish_batch_alone(&candidates, &clock);
    // The same writer installs a compaction through its lane while the batch
    // reads a binding segment, and a collection then deletes the segments
    // that only the replaced manifest lists.
    let install_and_collect = async {
        store.wait_until_blocked().await;
        let outcome = fixture
            .engine()
            .compact_in_lane(&position, &lane)
            .await
            .expect("compact bindings");
        assert_matches!(outcome, CompactionUnitOutcome::Published { .. });
        let recent = MetadataMapStore::new(
            &store,
            KeyPredicate::manifest(&namespace_id),
            |mut metadata| {
                metadata.last_modified_at_ms = Some(NOW_MS - 1_000);
                metadata
            },
        );
        crate::test_support::namespace_store(&recent, &namespace_id)
            .gc(&context(NOW_MS).clock())
            .await
            .expect("collection");
        store.release();
    };
    let (published, ()) = tokio::join!(batch, install_and_collect);

    let [Ok(commit), Err(CoreError::ManifestReplaced { .. })] = published.results.as_slice() else {
        panic!("one commit and one replaced view: {:?}", published.results);
    };
    assert_eq!(published.published_seq, Some(commit.commit().committed_seq));
}

/// Checks that a collection keeps a replaced manifest, and the segments that
/// only it lists, while they are younger than the grace window, and that they
/// go at the first collection once they are at least as old as the grace
/// window.
#[tokio::test]
async fn a_replaced_manifest_and_its_segments_stay_within_their_grace_windows() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced-grace").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (fixture, previous) = seed_segments(&store, &namespace_id).await;
    let current = compact_bindings(&fixture).await;
    let dropped = dropped_segments(&previous, &current);

    // The replaced manifest and its dropped segments report the time of
    // the compaction, and every other object reports an ancient age.
    let replaced_at_ms = NOW_MS;
    let young_keys = dropped
        .iter()
        .cloned()
        .chain([previous.object_key.clone()])
        .collect::<BTreeSet<_>>();
    let young = MetadataMapStore::new(
        &store,
        KeyPredicate::new(move |key| young_keys.contains(key)),
        move |mut metadata| {
            metadata.last_modified_at_ms = Some(replaced_at_ms);
            metadata
        },
    );
    let collect = async |at_ms| {
        crate::test_support::namespace_store(&young, &namespace_id)
            .gc(&context(at_ms).clock())
            .await
            .expect("collection")
    };

    let report = collect(replaced_at_ms + GC_GRACE_WINDOW_MS - 1).await;
    assert!(exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &dropped, true).await;
    assert_eq!(report.deleted.manifests, 0);
    assert_eq!(report.deleted.metadata_segments, 0);
    assert_eq!(
        report.retained.within_grace_window,
        1 + dropped.len() as u64
    );
    assert_eq!(
        report.next_reclamation_at_ms,
        Some(replaced_at_ms + GC_GRACE_WINDOW_MS)
    );

    // The manifest and its segments go at the grace window, the time that
    // the earlier collection reported, and nothing that the collection keeps
    // after them has a time.
    let report = collect(replaced_at_ms + GC_GRACE_WINDOW_MS).await;
    assert!(!exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &dropped, false).await;
    assert_eq!(report.deleted.manifests, 1);
    assert_eq!(report.deleted.metadata_segments, dropped.len() as u64);
    assert_eq!(report.retained.within_grace_window, 0);
    assert_eq!(report.next_reclamation_at_ms, None);
    assert!(exists(&store, &current.object_key).await);
    assert_objects_exist(&store, &segment_keys(&current), true).await;
}

/// Checks that a user snapshot on a replaced manifest keeps the manifest and
/// every segment it lists however old they are, and that the first
/// collection after the snapshot is deleted removes the manifest and the segments
/// that only it listed.
#[tokio::test]
async fn a_replaced_manifest_kept_by_a_snapshot_keeps_its_segments_until_the_snapshot_is_released()
{
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced-snapshot").expect("namespace");
    let store = MetadataMapStore::aged(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::any(),
    );
    let (fixture, previous) = seed_segments(&store, &namespace_id).await;
    let snapshot = create_snapshot(&fixture)
        .await
        .expect("take a snapshot of the previous manifest");
    let current = compact_bindings(&fixture).await;
    let dropped = dropped_segments(&previous, &current);

    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(NOW_MS).clock())
        .await
        .expect("collection with the snapshot");
    assert!(exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &segment_keys(&previous), true).await;
    assert_eq!(report.deleted.manifests, 0);
    assert_eq!(report.deleted.metadata_segments, 0);

    crate::test_support::namespace_store(&store, &namespace_id)
        .delete_snapshot_record(&snapshot.snapshot_id)
        .await
        .expect("release the snapshot");
    let report = crate::test_support::namespace_store(&store, &namespace_id)
        .gc(&context(NOW_MS).clock())
        .await
        .expect("collection after the release");
    assert!(!exists(&store, &previous.object_key).await);
    assert_objects_exist(&store, &dropped, false).await;
    assert_eq!(report.deleted.manifests, 1);
    assert_eq!(report.deleted.metadata_segments, dropped.len() as u64);
    assert!(exists(&store, &current.object_key).await);
    assert_objects_exist(&store, &segment_keys(&current), true).await;
}

/// Checks that a collection reads the current manifest and no replaced
/// manifest, however many young replaced manifests the namespace has, and
/// deletes none of them.
#[tokio::test]
async fn a_pass_reads_no_replaced_manifest() {
    const REPLACED: u64 = 6;
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("replaced-reads").expect("namespace");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store"));
    let setup = context(1_000);
    let fixture = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &setup);
    fixture.create().await.expect("bootstrap");
    write_test_file(&fixture, "/docs/one", "one").await;
    fixture.folded_manifest().await.expect("fold");
    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let first = namespace
        .load_current_manifest()
        .await
        .expect("first manifest")
        .manifest()
        .manifest_no;
    // Each writer claim publishes a manifest.
    for index in 0..REPLACED {
        namespace
            .acquire_writer_epoch(&writer_at(&format!("writer-{index}"), 1_000).writer_id)
            .await
            .expect("claim the writer epoch");
    }
    let current = namespace
        .load_current_manifest()
        .await
        .expect("current manifest");
    assert_eq!(current.manifest().manifest_no.0, first.0 + REPLACED);
    let manifests = store
        .list_prefix(&metadata_manifest_prefix(&namespace_id))
        .await
        .expect("list manifests");

    let recorded = RecordingStore::new(
        Arc::clone(&store),
        KeyPredicate::prefix(metadata_manifest_prefix(&namespace_id)),
    );
    // Every manifest is younger than the grace.
    let now_ms = now_after_newest_object(&store, &namespace_id, 1).await;
    let report = crate::test_support::namespace_store(&recorded, &namespace_id)
        .gc(&context(now_ms).clock())
        .await
        .expect("collection");
    let read: BTreeSet<_> = recorded
        .take_get_keys()
        .into_iter()
        .filter(|key| {
            loonfs_objectstore::layout::manifest_no_of(key)
                .is_some_and(|number| number <= current.manifest().manifest_no)
        })
        .collect();
    assert_eq!(read, BTreeSet::from([current.object_key.clone()]));
    assert_eq!(report.deleted.manifests, 0);
    for key in &manifests {
        assert!(exists(&store, key).await, "{key}");
    }
}
