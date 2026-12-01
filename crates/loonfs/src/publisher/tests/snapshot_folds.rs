//! Snapshot and fork creation fold a WAL tail under the fold permits of the
//! runtime's execution budget.

use super::*;

async fn seed_unfolded_tail<S: ObjectStore + ?Sized>(store: &S, namespace_id: &NamespaceId) {
    loonfs_core::test_support::NamespaceFixture::new(
        store,
        namespace_id,
        &WriterAt {
            writer_id: loonfs_types::WriterId::parse("tail-seed").expect("valid writer id"),
            // A current time, so a fork of the namespace doesn't find a commit
            // older than the max tail age and fold the namespace first.
            now_ms: loonfs_test_support::clock::ManualClock::at_system_time().now_ms(),
        },
    )
    .append_wal_objects(2)
    .await
    .expect("seed an unfolded WAL tail");
}

async fn wal_tail_objects<S: ObjectStore + ?Sized>(store: &S, namespace_id: &NamespaceId) -> u64 {
    loonfs_core::test_support::namespace_store(store, namespace_id)
        .load_wal_tail_usage()
        .await
        .expect("load namespace diagnostics")
        .wal_tail_objects
}

async fn writer_over(
    store: SharedStore,
    execution_budget: ExecutionBudget,
    namespaces: &[&NamespaceId],
) -> crate::LoonFs<crate::Writable> {
    let writer = crate::LoonFs::builder_with_store(store, crate::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("writer-a"))
        .execution_budget(execution_budget)
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
    for namespace_id in namespaces {
        writer
            .create_namespace(namespace_id)
            .await
            .expect("create namespace");
    }
    writer
}

/// Starts a snapshot and a fork of the current head of `namespace_id`, each
/// on its own task, in that order.
fn start_creations(
    writer: &crate::LoonFs<crate::Writable>,
    namespace_id: &NamespaceId,
) -> Vec<JoinHandle<crate::Result<()>>> {
    let namespace = writer.open_namespace(namespace_id).expect("open namespace");
    let fork_writer = writer.clone();
    let source = namespace_id.clone();
    let target = NamespaceId::parse(format!("{namespace_id}-fork")).expect("fork namespace id");
    vec![
        tokio::spawn(async move {
            namespace
                .create_snapshot_with_options(&crate::CreateSnapshotOptions {
                    name: Some("snapshot".to_owned()),
                    ..crate::CreateSnapshotOptions::default()
                })
                .await
                .map(|_| ())
        }),
        tokio::spawn(async move {
            fork_writer
                .fork_namespace(&source, &target)
                .await
                .map(|_| ())
        }),
    ]
}

async fn finish(creations: Vec<JoinHandle<crate::Result<()>>>) {
    for creation in creations {
        bounded(Duration::from_secs(10), creation)
            .await
            .expect("the creation finishes")
            .expect("join the creation")
            .expect("create");
    }
}

#[tokio::test]
async fn creations_wait_for_a_fold_permit_when_they_fold() {
    let temp_dir = tempdir().expect("tempdir");
    let store: SharedStore = Arc::new(LocalFsStore::new(temp_dir.path()).expect("store"));
    let unfolded = NamespaceId::parse("unfolded").expect("namespace id");
    let folded = NamespaceId::parse("folded").expect("namespace id");
    let writer = writer_over(
        store.clone(),
        ExecutionBudget::default(),
        &[&unfolded, &folded],
    )
    .await;
    seed_unfolded_tail(store.as_ref(), &unfolded).await;
    let snapshot = writer
        .open_namespace(&folded)
        .expect("open namespace")
        .create_snapshot_with_options(&crate::CreateSnapshotOptions {
            name: Some("fork-basis".to_owned()),
            ttl_ms: std::num::NonZeroU64::new(60_000),
        })
        .await
        .expect("create the snapshot a fork starts from");
    let unfolded_tail = wal_tail_objects(store.as_ref(), &unfolded).await;
    assert!(unfolded_tail > 0);
    assert_eq!(wal_tail_objects(store.as_ref(), &folded).await, 0);

    let permits = hold_every_fold_permit(&writer).await;
    let mut creations = start_creations(&writer, &unfolded);
    creations.extend(start_creations(&writer, &folded));
    // A snapshot of a tail with a commit folds under its namespace's fold
    // lock, and a fork folds the source's tail into itself without that
    // lock, so the snapshot and the fork of the unfolded namespace both wait
    // for a permit. A snapshot of the folded namespace, whose session has no
    // position, has nothing to fold, so it writes its record on the current
    // manifest without a permit, and only the fork of that namespace waits.
    wait_for_fold_waiters(&writer, 3).await;
    bounded(
        Duration::from_secs(10),
        writer.fork_namespace_with_options(
            &folded,
            &NamespaceId::parse("snapshot-fork").expect("namespace id"),
            &crate::ForkNamespaceOptions {
                snapshot_id: Some(snapshot.snapshot_id),
            },
        ),
    )
    .await
    .expect("a fork of a snapshot never folds, so it takes no fold permit")
    .expect("fork the snapshot");
    assert_eq!(
        wal_tail_objects(store.as_ref(), &unfolded).await,
        unfolded_tail,
        "nothing folds while every fold permit is held"
    );

    drop(permits);
    finish(creations).await;
    assert_eq!(wal_tail_objects(store.as_ref(), &unfolded).await, 0);
    assert_eq!(writer.execution_budget().stats().folds_waiting, 0);
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn creations_started_together_fold_one_at_a_time_at_a_limit_of_one() {
    let temp_dir = tempdir().expect("tempdir");
    let store = Arc::new(segment_write_watch(temp_dir.path()));
    let namespaces = (0..3)
        .map(|index| NamespaceId::parse(format!("snapshot-fold-{index}")).expect("namespace id"))
        .collect::<Vec<_>>();
    let writer = writer_over(
        store.clone(),
        one_fold_at_a_time(),
        &namespaces.iter().collect::<Vec<_>>(),
    )
    .await;
    for namespace_id in &namespaces {
        seed_unfolded_tail(store.inner(), namespace_id).await;
    }

    store.reset_peak();
    let creations = namespaces
        .iter()
        .flat_map(|namespace_id| start_creations(&writer, namespace_id))
        .collect::<Vec<_>>();
    finish(creations).await;

    assert_eq!(
        store.peak_namespaces(),
        1,
        "one fold at a time, across every creation"
    );
    for namespace_id in &namespaces {
        assert_eq!(wal_tail_objects(store.inner(), namespace_id).await, 0);
    }
    writer.shutdown().await.expect("shut down writer");
}

#[tokio::test]
async fn dropped_creations_return_their_fold_permits() {
    let temp_dir = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("dropped").expect("namespace id");
    let store = Arc::new(blocking_fold_store(
        LocalFsStore::new(temp_dir.path()).expect("store"),
        metadata_manifest_prefix(&namespace_id),
    ));
    let writer = writer_over(store.clone(), one_fold_at_a_time(), &[&namespace_id]).await;
    seed_unfolded_tail(store.as_ref(), &namespace_id).await;

    // The snapshot takes the namespace's fold lock and the permit, and parks
    // at its manifest put (its session's claim), and then the fork waits for
    // the permit.
    store.block_next();
    let namespace = writer
        .open_namespace(&namespace_id)
        .expect("open namespace");
    let snapshot = tokio::spawn(async move { namespace.create_snapshot().await.map(|_| ()) });
    store.wait_until_blocked().await;
    assert_eq!(writer.execution_budget().stats().folds_running, 1);
    let fork_writer = writer.clone();
    let source = namespace_id.clone();
    let fork = tokio::spawn(async move {
        fork_writer
            .fork_namespace(
                &source,
                &NamespaceId::parse("dropped-fork").expect("fork namespace id"),
            )
            .await
            .map(|_| ())
    });
    wait_for_fold_waiters(&writer, 1).await;
    let creations = vec![snapshot, fork];

    for creation in &creations {
        creation.abort();
    }
    for creation in creations {
        assert!(creation
            .await
            .expect_err("the creation was aborted")
            .is_cancelled());
    }
    assert_eq!(
        writer.execution_budget().stats(),
        crate::ExecutionBudgetStats::default()
    );
    store.release();
    writer.shutdown().await.expect("shut down writer");
}

/// Checks that a writer session's snapshot checks the subject's rights at
/// the manifest that it captures. A subject passes the check before the
/// fold, a commit then replaces the subject as administrator, and the
/// snapshot's fold covers that commit, so the snapshot is refused and writes
/// no record.
#[tokio::test]
async fn a_snapshot_checks_the_subjects_rights_at_the_manifest_it_captures() {
    use loonfs_types::{AccessGrants, AccessRight, PrincipalId, PrincipalSet, Subject};
    use std::collections::{BTreeMap, BTreeSet};

    let directory = tempdir().expect("tempdir");
    let namespace_id = NamespaceId::parse("snapshot-rights").expect("namespace id");
    let store = Arc::new(LocalFsStore::new(directory.path()).expect("store")) as SharedStore;
    let writer = writer_over(store, ExecutionBudget::default(), &[&namespace_id]).await;
    let principal = |name: &str| PrincipalId::parse(name).expect("principal");
    let subject = |name: &str| Subject {
        principals: PrincipalSet::new(BTreeSet::from([principal(name)])).expect("principals"),
    };
    let administrator = |name: &str| {
        CommitIntent::single(
            CommitId::generate(),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::UpdateAccess {
                path: AbsolutePath::root(),
                boundary: false,
                grants: AccessGrants::new(BTreeMap::from([(
                    principal(name),
                    AccessRight::Admin.into(),
                )]))
                .expect("grants"),
                expected_inode_id: None,
                expected_access_revision_no: None,
            },
        )
    };
    let service = writer
        .open_namespace(&namespace_id)
        .expect("open namespace");
    service
        .commit(administrator("prn_root"))
        .await
        .expect("make prn_root the administrator");
    let root = writer
        .with_context(subject("prn_root").into())
        .open_namespace(&namespace_id)
        .expect("open as the administrator");

    let publisher = service.session().publisher.clone();
    let fold_lock = publisher.turns.fold.lock().await;
    let snapshot = tokio::spawn(async move { root.create_snapshot().await });
    // The snapshot passes its check before the fold and waits for the fold
    // lock.
    super::deletion::let_the_worker_run().await;
    service
        .commit(administrator("prn_new_root").with_subject(subject("prn_root")))
        .await
        .expect("replace the administrator");
    drop(fold_lock);

    let refused = snapshot
        .await
        .expect("join the snapshot")
        .expect_err("the fold's manifest has the new administrator");
    assert_eq!(refused.code(), ErrorCode::Forbidden);
    let listed = writer
        .namespace(&namespace_id)
        .list_snapshots()
        .next()
        .await
        .expect("a page")
        .expect("list the snapshots");
    assert!(listed.snapshots.is_empty(), "no record was written");
}
