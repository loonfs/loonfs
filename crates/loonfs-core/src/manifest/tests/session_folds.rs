//! A writer session's fold: the requests that it sends, and where it
//! leaves the session's position.

use super::*;
use crate::commit::publish_view::WriterPosition;
use crate::namespace::control::LoadedManifest;
use crate::namespace::Held;
use crate::publish::InlineContent;
use crate::FoldWalOutcome;
use loonfs_types::{ContentId, WalNo, WriterId};

pub(super) struct Writer {
    _directory: tempfile::TempDir,
    pub(super) store: Arc<RecordingStore<LocalFsStore>>,
    pub(super) engine: NamespaceCommitEngine<Arc<RecordingStore<LocalFsStore>>>,
    pub(super) context: WriterAt,
    pub(super) namespace_id: NamespaceId,
}

impl Writer {
    async fn open() -> Self {
        Self::open_namespace("fold-race").await
    }

    /// Creates the namespace `namespace` in a new store, and returns a
    /// writer session of it that hasn't claimed yet.
    pub(super) async fn open_namespace(namespace: &str) -> Self {
        let directory = tempdir().expect("directory");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::any(),
        ));
        let namespace_id = NamespaceId::parse(namespace).expect("namespace");
        let context = test_context();
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .create()
            .await
            .expect("create");
        Self {
            engine: NamespaceCommitEngine::new(
                crate::test_support::namespace_store(Arc::clone(&store), &namespace_id),
                context.writer_id.clone(),
            ),
            _directory: directory,
            store,
            context,
            namespace_id,
        }
    }

    /// Commits `operations`, then one inline file at each of `files`.
    pub(super) async fn commit(
        &mut self,
        commit_id: &str,
        mut operations: Vec<FilesystemOperation>,
        files: &[&str],
    ) {
        let mut values = Vec::new();
        for path in files {
            let value = InlineContent::new(
                ContentId::generate(),
                Bytes::copy_from_slice(path.as_bytes()),
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            );
            operations.push(FilesystemOperation::PutFile {
                path: AbsolutePath::parse(*path).expect("path"),
                content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            });
            values.push(value);
        }
        let candidate = CommitCandidate::with_inline_content(
            CommitIntent {
                commit_id: CommitId::parse(commit_id).expect("commit id"),
                actor_id: loonfs_test_support::test_actor(),
                subject: None,
                message: None,
                preconditions: Vec::new(),
                operations,
            },
            Vec::new(),
            values,
        );
        self.engine
            .publish_batch_alone([candidate], &self.context.clock())
            .await
            .results
            .pop()
            .expect("one result")
            .expect("commit");
    }
}

pub(super) fn deadline() -> OperationClock {
    OperationClock::start(0, Arc::new(StdMonotonicTimer::default()))
}

/// Checks that a fold from a session's position whose manifest is in the
/// segment cache publishes on the position's manifest with its put and no
/// request for the manifest, the manifest boundary or the manifest's
/// successor before the put, and reads the boundary once after the put.
#[tokio::test]
async fn a_fold_from_a_fresh_position_puts_on_its_basis_with_no_request_first() {
    let mut writer = Writer::open().await;
    writer.commit("first", Vec::new(), &["/a"]).await;
    let input = writer.engine.writer_position().expect("tail");
    let next = input
        .read_basis()
        .basis
        .manifest_no()
        .successor()
        .expect("next manifest number");
    let namespace = crate::test_support::namespace_store_with_segment_cache(
        &*writer.store,
        &writer.namespace_id,
    );
    crate::manifest::load_referenced_manifest(
        &*writer.store,
        Some(&namespace.segment_cache),
        input.read_basis().basis.manifest(),
    )
    .await
    .expect("the session's manifest");
    writer.store.reset();
    let folded = namespace
        .fold_wal_tail_in_lane(&input, &writer.engine.publication_lane(), &deadline())
        .await
        .expect("fold");
    assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
    assert_eq!(
        control_requests(&writer.namespace_id, &writer.store.take()),
        vec![
            ("put", metadata_manifest_object(&writer.namespace_id, &next)),
            ("get", boundary(&writer.namespace_id)),
        ]
    );
}

/// Checks the requests of a session's fold in a namespace with a segment
/// cache, as a runtime's namespace has one. The session that made the commit
/// folds from the position it has: the new run's segment puts, including a
/// segment of the file's inline extent, the manifest put, and one read of the
/// manifest boundary. A new session of the same
/// writer, with nothing cached, first claims the namespace (the discovery of
/// the head, the claim manifest's put, the read of the tail's WAL objects,
/// the fence's put and the check after it), and then folds from the claim's
/// position, whose manifest the claim left in the cache.
#[tokio::test]
async fn a_session_fold_sends_these_requests_in_order() {
    for new_session in [false, true] {
        let mut writer = Writer::open().await;
        let (store, namespace_id) = (Arc::clone(&writer.store), writer.namespace_id.clone());
        let namespace = || {
            crate::test_support::namespace_store_with_segment_cache(
                Arc::clone(&store),
                &namespace_id,
            )
        };
        writer.engine = NamespaceCommitEngine::new(namespace(), writer.context.writer_id.clone());
        writer.commit("first", Vec::new(), &["/a"]).await;
        let mut session = NamespaceCommitEngine::new(namespace(), writer.context.writer_id.clone());
        writer.store.reset();
        let folded = if new_session {
            session.fold().await
        } else {
            writer.engine.fold().await
        }
        .expect("fold");
        assert_eq!(folded.response.outcome, FoldWalOutcome::Published);
        let mut lines = loonfs_test_support::stores::request_lines(&writer.store.take());
        let load = if new_session {
            // The WAL reads of the load run concurrently, so they're
            // compared in key order.
            lines[6..9].sort();
            vec![
                "get fold-race Boundary".to_owned(),
                "list namespaces/fold-race/manifests/".to_owned(),
                "get fold-race MetadataManifest 00000000000000000003".to_owned(),
                "get fold-race Boundary".to_owned(),
                "put fold-race MetadataManifest 00000000000000000004".to_owned(),
                "get fold-race Boundary".to_owned(),
                "get fold-race WalObject 00000000000000000001".to_owned(),
                "get fold-race WalObject 00000000000000000002".to_owned(),
                "get fold-race WalObject 00000000000000000003".to_owned(),
                "put fold-race WalObject 00000000000000000003".to_owned(),
                "head fold-race MetadataManifest 00000000000000000005".to_owned(),
                "get fold-race Boundary".to_owned(),
            ]
        } else {
            Vec::new()
        };
        // The fold writes the new run's segments, whose layout row holds the
        // tail's inline file in its inline extent, so it sends no content request,
        // and puts the next manifest, which is 4, or 5 after a new session's
        // claim.
        let next = if new_session { "5" } else { "4" };
        let fold = [
            vec!["put fold-race MetadataSegment".to_owned(); 7],
            vec![
                format!("put fold-race MetadataManifest 0000000000000000000{next}"),
                "get fold-race Boundary".to_owned(),
            ],
        ]
        .concat();
        assert_eq!(
            lines,
            [load, fold].concat(),
            "a fold in a new session: {new_session}"
        );
    }
}

/// Checks the moves that `WriterPosition::move_to` refuses or skips, on a
/// position from a real commit and a manifest given to it directly: a
/// manifest at the position's own number leaves it where it is, and a
/// tombstone, another writer's claim, a manifest that folds no WAL number
/// above the position's folded one, one that folds past the position's
/// tip, and one whose head isn't the end of a commit in the position's tail
/// each drop it.
///
/// The session's own lane publishes the tombstone (its own deletion), and
/// another writer's claim publishes the manifest of another epoch, but the
/// session status's `follow` never moves a position onto either one,
/// because the session records no tombstone and `follow` drops a position
/// of another epoch. No publication of the session matches the other three, which the
/// test plants in the store, so their refusals protect against a fault in
/// the process.
#[tokio::test]
async fn a_position_moves_only_onto_a_later_fold_of_its_own_head_and_epoch() {
    /// Returns a writer that committed once, its position, and the
    /// manifest that the position plans on.
    async fn committed(namespace: &str) -> (Writer, WriterPosition, Held<LoadedManifest>) {
        let mut writer = Writer::open_namespace(namespace).await;
        writer.commit("first", vec![directory("/a")], &[]).await;
        let position = writer
            .engine
            .writer_position()
            .expect("the session's position");
        let manifest = crate::test_support::namespace_store(&*writer.store, &writer.namespace_id)
            .load_current_basis(crate::test_support::observed_now())
            .await
            .expect("the position's manifest");
        assert_eq!(
            manifest.manifest_no(),
            position.read_basis().basis.manifest_no()
        );
        (writer, position, manifest)
    }
    fn directory(path: &str) -> FilesystemOperation {
        FilesystemOperation::CreateDirectory {
            path: loonfs_types::AbsolutePath::parse(path).expect("path"),
            parents: false,
        }
    }
    fn moved(position: &WriterPosition, manifest: &Held<LoadedManifest>) -> bool {
        position.clone().move_to(manifest)
    }

    // The position's own manifest leaves it where it is.
    let (_writer, position, own) = committed("own-manifest").await;
    let mut unchanged = position.clone();
    assert!(
        unchanged.move_to(&own),
        "a manifest at the position's number"
    );
    assert_eq!(
        unchanged.read_basis().basis.manifest_no(),
        position.read_basis().basis.manifest_no()
    );
    assert_eq!(unchanged.tail, position.tail);

    // The session's own deletion publishes a tombstone.
    let (writer, position, _) = committed("tombstone").await;
    let namespace = crate::test_support::namespace_store(&*writer.store, &writer.namespace_id);
    crate::NamespaceWriterEngine::writer(namespace.clone(), writer.context.writer_id.clone())
        .delete_namespace(
            &crate::test_support::administrator_of(&*writer.store, &writer.namespace_id),
            Default::default(),
        )
        .await
        .expect("delete the namespace");
    let tombstone_no = namespace
        .find_newest_manifest(crate::test_support::observed_now())
        .await
        .expect("find the tombstone");
    let crate::namespace::control::NewestManifest::Manifest(tombstone) = tombstone_no else {
        panic!("the namespace has a tombstone");
    };
    assert!(tombstone.manifest().payload().status.is_deleted());
    assert!(!moved(&position, &tombstone), "a tombstone");

    // Another writer's session claims the namespace.
    let (writer, position, _) = committed("claim").await;
    let mut other = NamespaceCommitEngine::new(
        crate::test_support::namespace_store(&*writer.store, &writer.namespace_id),
        WriterId::parse("other-writer").expect("writer"),
    );
    other
        .load_position_alone()
        .await
        .expect("the other writer claims");
    let claim = crate::test_support::namespace_store(&*writer.store, &writer.namespace_id)
        .load_current_basis(crate::test_support::observed_now())
        .await
        .expect("the claim's manifest");
    assert!(claim.manifest().payload().writer_epoch > position.read_basis().head.writer_epoch);
    assert!(!moved(&position, &claim), "another writer's claim");

    // Manifests of the position's own epoch that only a store that the
    // format didn't write has.
    let (writer, position, _) = committed("no-fold").await;
    let head = position.read_basis().head.clone();
    let planted = crate::test_support::plant_a_fold_of_the_newest_epoch(
        writer._directory.path(),
        &*writer.store,
        &writer.namespace_id,
        head.folded_wal_no,
    )
    .await;
    assert!(
        !moved(&position, &planted),
        "a manifest that folds no WAL number above the position's"
    );

    let (writer, position, _) = committed("past-the-tip").await;
    let head = position.read_basis().head.clone();
    let planted = crate::test_support::plant_a_fold_of_the_newest_epoch(
        writer._directory.path(),
        &*writer.store,
        &writer.namespace_id,
        WalNo(head.wal_no.0 + 1),
    )
    .await;
    assert!(
        !moved(&position, &planted),
        "a manifest that folds past the position's tip"
    );

    let (mut writer, position, _) = committed("past-the-head").await;
    let head = position.read_basis().head.clone();
    writer.commit("second", vec![directory("/b")], &[]).await;
    let planted = crate::test_support::plant_a_fold_of_the_newest_epoch(
        writer._directory.path(),
        &*writer.store,
        &writer.namespace_id,
        head.wal_no,
    )
    .await;
    assert!(planted.manifest().payload().head_seq > head.seq);
    assert!(
        !moved(&position, &planted),
        "a manifest whose head isn't the end of a commit in the position's tail"
    );
}

/// Checks that the session's own position, which a read or the next unit
/// gets, moves onto the manifest of a fold in the session's lane, both when
/// the fold publishes that manifest and when a second fold from the moved
/// position finds it current.
#[tokio::test]
async fn a_fold_in_the_sessions_lane_moves_its_position_onto_the_folds_manifest() {
    let mut writer = Writer::open().await;
    writer.commit("first", Vec::new(), &["/a"]).await;
    let namespace = crate::test_support::namespace_store(&*writer.store, &writer.namespace_id);
    let lane = writer.engine.publication_lane();
    let mut folded_manifest = None;
    for expected in [FoldWalOutcome::Published, FoldWalOutcome::AlreadyCurrent] {
        let input = writer
            .engine
            .writer_position()
            .expect("the session's position");
        let folded = namespace
            .fold_wal_tail_in_lane(&input, &lane, &deadline())
            .await
            .expect("fold");
        assert_eq!(folded.response.outcome, expected);
        let manifest = folded_manifest.get_or_insert_with(|| folded.current.clone());
        assert_eq!(folded.current.manifest_no(), manifest.manifest_no());
        assert_eq!(
            writer
                .engine
                .writer_position()
                .map(|position| position.read_basis().basis.manifest_no()),
            Some(manifest.manifest_no()),
            "{expected:?}"
        );
    }
}
