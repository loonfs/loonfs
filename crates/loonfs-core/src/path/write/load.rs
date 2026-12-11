//! The load of a commit request's rows, which the request's caller makes
//! before the request is queued.

use super::intent::{ChainHeadPreload, NamedTarget};
use super::publish_path_planning::Target;
use crate::commit::engine::CommitCandidate;
use crate::error::Result;
use crate::in_flight::STORE_READS_IN_FLIGHT;
use crate::metadata::{LeafRevisionPreload, MetadataView, RevisionRecord, VisiblePathWalk};
use crate::path::read::resolve_visible_inode;
use futures::StreamExt as _;
use loonfs_objectstore::ObjectStore;
use std::collections::HashMap;

/// Resolves each path and inode that `candidate`'s preconditions and
/// operations name through `view`, a view at the writer's position, and
/// keeps the answers that the resolutions find in the manifest's segments in
/// the candidate's loaded rows (see [`crate::metadata::LoadedRows`]).
///
/// A path resolves as a stat resolves it, with its inode's newest revision,
/// and an inode resolves up to the root, with its newest revision. Those are
/// the lookups that the request's plan makes first, so its plan finds their
/// answers in the rows. For the target of an append, the load also looks up
/// the head of the chain that the newest revision refers to, which the
/// append's plan reads. The load makes no receipt lookup, reads no content
/// and writes nothing, and it determines nothing: the plan composes the WAL
/// tail and the batch's earlier commits on top of each answer, and reads
/// every answer that the rows don't have.
///
/// The targets resolve at once, at most [`STORE_READS_IN_FLIGHT`] at a time.
/// A resolution that fails stops only itself, and the others run on. Every
/// answer found stays, because each one is complete, so the load returns
/// nothing.
pub(crate) async fn load_commit_rows<S: ObjectStore + ?Sized>(
    view: MetadataView<'_, '_, S>,
    candidate: &CommitCandidate,
) {
    let view = view.with_rows_to_load(candidate.loaded_rows());
    let targets = candidate.intent().named_targets();
    // The closure takes an index, not a `NamedTarget`, because the compiler
    // can't prove that the caller's boxed load is `Send` when the closure's
    // argument has a lifetime.
    let mut resolutions = futures::stream::iter(0..targets.len())
        .map(|index| resolve(view, &targets[index]))
        .buffer_unordered(STORE_READS_IN_FLIGHT);
    while resolutions.next().await.is_some() {}
}

/// Resolves one target through `view`, and looks up the head of the chain
/// that the target's newest revision refers to when the target's
/// `chain_head` is `ChainHeadPreload::Preload`.
async fn resolve<S: ObjectStore + ?Sized>(
    view: MetadataView<'_, '_, S>,
    target: &NamedTarget<'_>,
) -> Result<()> {
    let revision = match target.target {
        Target::Path { path, .. } => {
            let mut session = view.session();
            let walk = session
                .walk_visible_path(path, LeafRevisionPreload::Preload)
                .await?;
            match walk {
                // The walk preloaded the leaf's newest revision, so the
                // session returns it without another lookup.
                VisiblePathWalk::Found(resolved) => {
                    session
                        .latest_revision_head_of_visible(resolved.inode_id)
                        .await?
                }
                VisiblePathWalk::Missing(_) => None,
            }
        }
        Target::Inode(inode_id) => {
            let mut session = view.session();
            let mut ancestor_paths = HashMap::new();
            let (_, revision) = futures::try_join!(
                resolve_visible_inode(&mut session, &mut ancestor_paths, inode_id),
                view.latest_revision_record(inode_id),
            )?;
            revision
        }
    };
    if let (ChainHeadPreload::Preload, Some(RevisionRecord { content_ref, .. })) =
        (target.chain_head, revision)
    {
        view.content_head(&content_ref.content_id).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::intent::{CommitIntent, FilesystemOperation};
    use super::super::session::PublishPlanningSession;
    use super::load_commit_rows;
    use crate::authorize::Authorizer;
    use crate::commit::engine::CommitCandidate;
    use crate::limits::MAX_LOADED_ROWS_BYTES;
    use crate::namespace::store::NamespaceStore;
    use crate::storage::content_admission::PreparedContent;
    use crate::storage::tail_content::ContentWrites;
    use crate::test_support::{namespace_store_with_segment_cache, writer_at, NamespaceFixture};
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_test_support::stores::RecordingStore;
    use loonfs_types::format::manifest::MetadataRowFamily;
    use loonfs_types::{
        AbsolutePath, CommitId, ContentRef, DeleteDirectoryBehavior, DestinationBehavior,
        NamespaceId, RevisionNo,
    };
    use std::collections::BTreeSet;

    type Store = RecordingStore<LocalFsStore>;

    /// A namespace with `/docs/a.txt` folded into its manifest, over a store
    /// that records its segment reads.
    async fn folded_namespace() -> (tempfile::TempDir, Store, NamespaceId) {
        let directory = tempfile::tempdir().expect("tempdir");
        let store =
            RecordingStore::metadata_segments(LocalFsStore::new(directory.path()).expect("store"));
        let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
        let fixture = NamespaceFixture::new(&store, &namespace_id, &writer_at("writer", 1));
        fixture.create().await.expect("bootstrap");
        fixture
            .write_file_bytes("/docs/a.txt", b"one", None)
            .await
            .expect("write file");
        fixture.folded_manifest().await.expect("fold the tail");
        (directory, store, namespace_id)
    }

    fn fixture<'a>(store: &'a Store, namespace_id: &NamespaceId) -> NamespaceFixture<&'a Store> {
        NamespaceFixture::new(store, namespace_id, &writer_at("writer", 1))
    }

    /// A namespace store with a cold block cache.
    fn cold<'a>(store: &'a Store, namespace_id: &NamespaceId) -> NamespaceStore<&'a Store> {
        namespace_store_with_segment_cache(store, namespace_id)
    }

    /// Returns the keys of the current manifest's segments of the families
    /// that resolution reads.
    async fn resolution_segments(store: &Store, namespace_id: &NamespaceId) -> BTreeSet<String> {
        segments_of(store, namespace_id, |family| {
            matches!(
                family,
                MetadataRowFamily::Inodes
                    | MetadataRowFamily::DirentryBindings
                    | MetadataRowFamily::DirentryBindingsByChild
                    | MetadataRowFamily::FileRevisions
                    | MetadataRowFamily::Tombstones
            )
        })
        .await
    }

    /// Returns the keys of the current manifest's segments of the layouts
    /// family.
    async fn layout_segments(store: &Store, namespace_id: &NamespaceId) -> BTreeSet<String> {
        segments_of(store, namespace_id, |family| {
            family == MetadataRowFamily::ContentLayouts
        })
        .await
    }

    async fn segments_of(
        store: &Store,
        namespace_id: &NamespaceId,
        of_family: fn(MetadataRowFamily) -> bool,
    ) -> BTreeSet<String> {
        cold(store, namespace_id)
            .load_current_manifest()
            .await
            .expect("manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .filter(|segment| of_family(segment.family))
            .map(loonfs_objectstore::keys::metadata_segment_object_key)
            .collect()
    }

    async fn staged(store: &Store, namespace_id: &NamespaceId) -> ContentRef {
        cold(store, namespace_id)
            .store_bytes_as_content(b"two")
            .await
            .expect("stage")
            .content_ref()
            .clone()
    }

    fn put(
        commit_id: &str,
        path: &str,
        content_ref: &ContentRef,
        behavior: DestinationBehavior,
        expected_revision_no: Option<RevisionNo>,
    ) -> CommitCandidate {
        CommitCandidate::prepared(
            CommitIntent::single(
                CommitId::parse(commit_id).expect("valid commit id"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::PutFile {
                    path: AbsolutePath::parse(path).expect("path"),
                    content: loonfs_types::FileContent::Ref(content_ref.clone()),
                    behavior,
                    expected_inode_id: None,
                    expected_revision_no,
                },
            ),
            vec![PreparedContent::for_durable_content_write(
                NamespaceId::parse("demo").expect("valid namespace id"),
                content_ref.clone(),
            )],
        )
    }

    /// Loads `candidate`'s rows at the namespace's current head, on a cold
    /// block cache.
    async fn load(store: &Store, namespace_id: &NamespaceId, candidate: &CommitCandidate) {
        let namespace = cold(store, namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");
        load_commit_rows(view.metadata_view(), candidate).await;
    }

    /// Plans `candidate` at the namespace's current head on a cold block
    /// cache, and returns the plan's result, with an error as its message,
    /// and the segment keys that the plan read.
    async fn plan(
        store: &Store,
        namespace_id: &NamespaceId,
        candidate: &CommitCandidate,
    ) -> (
        std::result::Result<crate::commit::CommitPlan, String>,
        Vec<String>,
    ) {
        let namespace = cold(store, namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");
        let content_writes = crate::test_support::content_writes();
        let session = PublishPlanningSession::new(
            view.head(),
            view.wal_tail(),
            view.metadata_view(),
            ContentWrites::new(&namespace.store, &content_writes, view.head()),
            namespace.inline_content_threshold_bytes,
            1,
        );
        store.reset();
        let result = session
            .prepare_commit(
                candidate,
                Authorizer::Service,
                loonfs_test_support::ids::commit_fingerprint("test"),
            )
            .await
            .map_err(|error| error.to_string());
        (result, store.take_get_keys())
    }

    fn reads_in(reads: &[String], segments: &BTreeSet<String>) -> usize {
        reads.iter().filter(|key| segments.contains(*key)).count()
    }

    /// A loaded replace plans from its rows and reads no segment of the
    /// families that resolution reads, and the same request without a load
    /// reads them.
    #[tokio::test]
    async fn a_loaded_replace_plans_without_reading_resolution_segments() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let segments = resolution_segments(&store, &namespace_id).await;
        let content_ref = staged(&store, &namespace_id).await;
        let replace = || {
            put(
                "replace",
                "/docs/a.txt",
                &content_ref,
                DestinationBehavior::Replace,
                None,
            )
        };
        let loaded = replace();
        load(&store, &namespace_id, &loaded).await;

        let (with_rows, reads) = plan(&store, &namespace_id, &loaded).await;
        assert_eq!(reads_in(&reads, &segments), 0, "{reads:?}");
        let (without_rows, reads) = plan(&store, &namespace_id, &replace()).await;
        assert!(reads_in(&reads, &segments) > 0, "{reads:?}");
        assert_eq!(with_rows, without_rows);
        assert!(with_rows.is_ok());
    }

    /// A load of a request whose targets are in different directories, each
    /// folded into a run of its own, keeps reads of several targets in
    /// flight at once.
    #[tokio::test]
    async fn a_load_resolves_its_targets_at_once() {
        use loonfs_test_support::stores::{ConcurrencyWatchStore, KeyPredicate};
        const TARGETS: usize = 4;

        let (directory, store, namespace_id) = folded_namespace().await;
        let fixture = fixture(&store, &namespace_id);
        for index in 0..TARGETS {
            fixture
                .write_file_bytes(&format!("/d{index}/f.txt"), b"one", None)
                .await
                .expect("write file");
            fixture.folded_manifest().await.expect("fold the tail");
        }
        let content_ref = staged(&store, &namespace_id).await;
        let operations = (0..TARGETS)
            .map(|index| FilesystemOperation::PutFile {
                path: AbsolutePath::parse(format!("/d{index}/f.txt")).expect("path"),
                content: loonfs_types::FileContent::Ref(content_ref.clone()),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            })
            .collect();
        let candidate = CommitCandidate::new(CommitIntent {
            operations,
            ..CommitIntent::single(
                CommitId::parse("replaces").expect("valid commit id"),
                loonfs_test_support::test_actor(),
                None,
                FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse("/unused").expect("path"),
                    parents: false,
                },
            )
        });
        let watch = ConcurrencyWatchStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::metadata_segment(),
        );
        let namespace = namespace_store_with_segment_cache(&watch, &namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");

        load_commit_rows(view.metadata_view(), &candidate).await;
        let reads = watch.reads();
        assert!(reads.peak_in_flight >= TARGETS, "{reads:?}");
    }

    /// Rows loaded at one manifest answer nothing after a fold publishes
    /// the next, so the plan reads the new manifest's segments and plans as
    /// it would without the rows, and the plan leaves the rows as the load
    /// kept them.
    #[tokio::test]
    async fn rows_of_a_replaced_manifest_answer_nothing() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let content_ref = staged(&store, &namespace_id).await;
        let replace = || {
            put(
                "replace",
                "/docs/a.txt",
                &content_ref,
                DestinationBehavior::Replace,
                None,
            )
        };
        let loaded = replace();
        load(&store, &namespace_id, &loaded).await;
        let kept = loaded.loaded_rows().clone();
        let fixture = fixture(&store, &namespace_id);
        fixture
            .write_file_bytes("/docs/b.txt", b"b", None)
            .await
            .expect("write file");
        fixture.folded_manifest().await.expect("fold the tail");
        let segments = resolution_segments(&store, &namespace_id).await;

        let (with_rows, reads) = plan(&store, &namespace_id, &loaded).await;
        assert!(reads_in(&reads, &segments) > 0, "{reads:?}");
        let (without_rows, _) = plan(&store, &namespace_id, &replace()).await;
        assert_eq!(with_rows, without_rows);
        assert!(with_rows.is_ok());
        assert_eq!(*loaded.loaded_rows(), kept);
    }

    /// A plan keeps none of the answers that it reads, so a request planned
    /// without a load still has no rows after its plan.
    #[tokio::test]
    async fn a_plan_keeps_no_rows() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let segments = resolution_segments(&store, &namespace_id).await;
        let content_ref = staged(&store, &namespace_id).await;
        let unloaded = put(
            "replace",
            "/docs/a.txt",
            &content_ref,
            DestinationBehavior::Replace,
            None,
        );

        let (planned, reads) = plan(&store, &namespace_id, &unloaded).await;
        assert!(planned.is_ok(), "{planned:?}");
        assert!(reads_in(&reads, &segments) > 0, "{reads:?}");
        assert_eq!(unloaded.loaded_rows().bytes(), 0);
    }

    /// A commit in the WAL tail after the load is composed on top of the
    /// loaded rows, so a replace that expects the revision that the load saw
    /// is refused, as it is without a load.
    #[tokio::test]
    async fn the_tail_after_a_load_composes_on_top_of_its_rows() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let content_ref = staged(&store, &namespace_id).await;
        let replace = || {
            put(
                "replace",
                "/docs/a.txt",
                &content_ref,
                DestinationBehavior::Replace,
                Some(RevisionNo(1)),
            )
        };
        let loaded = replace();
        load(&store, &namespace_id, &loaded).await;
        fixture(&store, &namespace_id)
            .write_file_bytes("/docs/a.txt", b"newer", None)
            .await
            .expect("replace in the tail");

        let (with_rows, _) = plan(&store, &namespace_id, &loaded).await;
        let (without_rows, _) = plan(&store, &namespace_id, &replace()).await;
        assert!(with_rows.is_err());
        assert_eq!(with_rows, without_rows);
    }

    /// A load that finds no row keeps that absence as its answer, and a
    /// create of the path in the tail after the load is composed on top of
    /// it, so the loaded create is refused, as it is without a load.
    #[tokio::test]
    async fn an_absence_is_an_answer_that_the_tail_composes_on() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let content_ref = staged(&store, &namespace_id).await;
        let create = || {
            put(
                "create",
                "/docs/new.txt",
                &content_ref,
                DestinationBehavior::NoReplace,
                None,
            )
        };
        let loaded = create();
        load(&store, &namespace_id, &loaded).await;
        assert!(loaded.loaded_rows().bytes() > 0);
        fixture(&store, &namespace_id)
            .write_file_bytes("/docs/new.txt", b"first", None)
            .await
            .expect("create in the tail");

        let (with_rows, _) = plan(&store, &namespace_id, &loaded).await;
        let (without_rows, _) = plan(&store, &namespace_id, &create()).await;
        assert!(with_rows.is_err());
        assert_eq!(with_rows, without_rows);
    }

    /// The answer for a slot with more binding edges than the bound allows
    /// isn't kept, and the plan reads it from the segments and succeeds.
    #[tokio::test]
    async fn an_answer_past_the_bound_is_not_kept() {
        let (_directory, store, namespace_id) = folded_namespace().await;
        let path = AbsolutePath::parse("/docs/d").expect("path");
        let mut operations = Vec::new();
        for _ in 0..400 {
            operations.push(FilesystemOperation::CreateDirectory {
                path: path.clone(),
                parents: false,
            });
            operations.push(FilesystemOperation::DeletePath {
                path: path.clone(),
                behavior: DeleteDirectoryBehavior::NonRecursive,
                expected_inode_id: None,
            });
        }
        operations.push(FilesystemOperation::CreateDirectory {
            path: path.clone(),
            parents: false,
        });
        let fixture = fixture(&store, &namespace_id);
        let mut results = fixture
            .publish_candidates(vec![CommitCandidate::new(CommitIntent {
                operations,
                ..CommitIntent::single(
                    CommitId::parse("edges").expect("valid commit id"),
                    loonfs_test_support::test_actor(),
                    None,
                    FilesystemOperation::CreateDirectory {
                        path: path.clone(),
                        parents: false,
                    },
                )
            })])
            .await;
        results.pop().expect("one result").expect("many edges");
        fixture.folded_manifest().await.expect("fold the tail");
        let content_ref = staged(&store, &namespace_id).await;
        let loaded = put(
            "create",
            "/docs/d/x.txt",
            &content_ref,
            DestinationBehavior::NoReplace,
            None,
        );
        load(&store, &namespace_id, &loaded).await;
        let bytes = loaded.loaded_rows().bytes();
        assert!(0 < bytes && bytes < MAX_LOADED_ROWS_BYTES / 4, "{bytes}");

        let segments = resolution_segments(&store, &namespace_id).await;
        let (planned, reads) = plan(&store, &namespace_id, &loaded).await;
        assert!(planned.is_ok(), "{planned:?}");
        assert!(reads_in(&reads, &segments) > 0, "{reads:?}");
    }

    fn append(commit_id: &str, path: &str, bytes: &[u8]) -> CommitCandidate {
        CommitCandidate::new(CommitIntent::single(
            CommitId::parse(commit_id).expect("valid commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::AppendFile {
                path: AbsolutePath::parse(path).expect("path"),
                inline_content: bytes.to_vec(),
                expected_inode_id: None,
                expected_revision_no: None,
            },
        ))
    }

    /// Appends `bytes` to the file at `path` in a commit of its own.
    async fn append_in_tail(store: &Store, namespace_id: &NamespaceId, path: &str, bytes: &[u8]) {
        let commit_id = CommitId::generate();
        let mut results = fixture(store, namespace_id)
            .publish_candidates(vec![append(commit_id.as_str(), path, bytes)])
            .await;
        results.pop().expect("one result").expect("append");
    }

    /// A namespace with `/docs/a.txt` folded into its manifest and then
    /// appended to and folded again, so that its chain's layout row in the
    /// manifest has an inline extent.
    async fn appended_namespace() -> (tempfile::TempDir, Store, NamespaceId) {
        let (directory, store, namespace_id) = folded_namespace().await;
        append_in_tail(&store, &namespace_id, "/docs/a.txt", b"two").await;
        fixture(&store, &namespace_id)
            .folded_manifest()
            .await
            .expect("fold the tail");
        (directory, store, namespace_id)
    }

    /// Returns the content ID of the newest revision of the file at `path`,
    /// and the chain's greatest layout row, through `view`.
    async fn chain_of(
        view: crate::metadata::MetadataView<'_, '_, &Store>,
        path: &str,
    ) -> (
        loonfs_types::ContentId,
        crate::metadata::ContentLayoutRecord,
    ) {
        let resolved = view
            .resolve_visible_path(&AbsolutePath::parse(path).expect("path"))
            .await
            .expect("resolve");
        let content_id = view
            .latest_revision_record(resolved.inode_id)
            .await
            .expect("revision")
            .expect("a file has a revision")
            .content_ref
            .content_id;
        let layout = view
            .content_layout(&content_id)
            .await
            .expect("layout")
            .expect("the chain has a layout row");
        (content_id, layout)
    }

    /// A loaded append plans from its rows and reads no segment of the
    /// layouts family for the head of the chain that it extends, and the
    /// same request without a load reads one.
    #[tokio::test]
    async fn a_loaded_append_plans_without_reading_layout_segments() {
        let (_directory, store, namespace_id) = appended_namespace().await;
        let layouts = layout_segments(&store, &namespace_id).await;
        assert!(!layouts.is_empty());
        let loaded = append("append", "/docs/a.txt", b"three");
        load(&store, &namespace_id, &loaded).await;

        let (with_rows, reads) = plan(&store, &namespace_id, &loaded).await;
        assert_eq!(reads_in(&reads, &layouts), 0, "{reads:?}");
        let (without_rows, reads) = plan(
            &store,
            &namespace_id,
            &append("append", "/docs/a.txt", b"three"),
        )
        .await;
        assert!(reads_in(&reads, &layouts) > 0, "{reads:?}");
        assert_eq!(with_rows, without_rows);
        assert!(with_rows.is_ok(), "{with_rows:?}");
    }

    /// The head of a chain is the same with the answer that an append's load
    /// kept as through the view, and the view with the answer reads no
    /// segment of the layouts family. The test covers a chain whose layout
    /// row has an inline extent, a chain whose bytes are all in objects, and
    /// a chain that the WAL tail appended to after the manifest.
    #[tokio::test]
    async fn a_loaded_chain_head_is_the_head_that_the_view_reads() {
        let (_directory, store, namespace_id) = appended_namespace().await;
        let fixture = fixture(&store, &namespace_id);
        fixture
            .write_file_bytes("/docs/objects.txt", b"in an object", None)
            .await
            .expect("write file");
        fixture
            .write_file_bytes("/docs/tail.txt", b"one", None)
            .await
            .expect("write file");
        fixture.folded_manifest().await.expect("fold the tail");
        append_in_tail(&store, &namespace_id, "/docs/tail.txt", b"two").await;
        let layouts = layout_segments(&store, &namespace_id).await;

        for (path, inline_extent) in [
            ("/docs/a.txt", true),
            ("/docs/objects.txt", false),
            ("/docs/tail.txt", false),
        ] {
            let loaded = append("append", path, b"more");
            load(&store, &namespace_id, &loaded).await;
            let namespace = cold(&store, &namespace_id);
            let view = namespace
                .load_current_metadata_view()
                .await
                .expect("load metadata view");
            let view = view.metadata_view();
            let (content_id, layout) = chain_of(view, path).await;
            assert_eq!(
                layout.layout.inline_extent_bytes != 0,
                inline_extent,
                "{path}"
            );

            store.reset();
            let with_answer = view
                .with_loaded_rows(loaded.loaded_rows())
                .content_head(&content_id)
                .await
                .expect("content head");
            let reads = store.take_get_keys();
            assert_eq!(reads_in(&reads, &layouts), 0, "{path}: {reads:?}");
            let through_view = view.content_head(&content_id).await.expect("content head");
            assert_eq!(with_answer, through_view, "{path}");
            assert!(with_answer.is_some(), "{path}");
        }
    }

    /// An append whose rows were loaded at one manifest reads the chain's
    /// head through the view after a fold publishes the next manifest, and
    /// plans as it would without the rows.
    #[tokio::test]
    async fn a_chain_head_loaded_at_a_replaced_manifest_is_read_again() {
        let (_directory, store, namespace_id) = appended_namespace().await;
        let loaded = append("append", "/docs/a.txt", b"three");
        load(&store, &namespace_id, &loaded).await;
        let fixture = fixture(&store, &namespace_id);
        fixture
            .write_file_bytes("/docs/b.txt", b"b", None)
            .await
            .expect("write file");
        fixture.folded_manifest().await.expect("fold the tail");
        let layouts = layout_segments(&store, &namespace_id).await;

        let (with_rows, reads) = plan(&store, &namespace_id, &loaded).await;
        assert!(reads_in(&reads, &layouts) > 0, "{reads:?}");
        let (without_rows, _) = plan(
            &store,
            &namespace_id,
            &append("append", "/docs/a.txt", b"three"),
        )
        .await;
        assert_eq!(with_rows, without_rows);
        assert!(with_rows.is_ok(), "{with_rows:?}");
    }

    /// The answer that an append's load keeps for a chain's head adds less
    /// than 256 bytes to the request's loaded rows, not the size of the
    /// chain's layout row, whose inline extent here is at least 60 KiB.
    #[tokio::test]
    async fn a_loaded_chain_head_is_charged_its_own_size() {
        const INLINE_EXTENT_BYTES: usize = 60 * 1024;
        let (_directory, store, namespace_id) = folded_namespace().await;
        append_in_tail(
            &store,
            &namespace_id,
            "/docs/a.txt",
            &[7; INLINE_EXTENT_BYTES],
        )
        .await;
        fixture(&store, &namespace_id)
            .folded_manifest()
            .await
            .expect("fold the tail");
        let namespace = cold(&store, &namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");
        let (_, layout) = chain_of(view.metadata_view(), "/docs/a.txt").await;
        assert!(layout.layout.inline_extent_bytes >= INLINE_EXTENT_BYTES as u64);
        let content_ref = staged(&store, &namespace_id).await;
        let replace = put(
            "replace",
            "/docs/a.txt",
            &content_ref,
            DestinationBehavior::Replace,
            None,
        );
        load(&store, &namespace_id, &replace).await;
        let appended = append("append", "/docs/a.txt", b"more");
        load(&store, &namespace_id, &appended).await;

        let resolution = replace.loaded_rows().bytes();
        let with_head = appended.loaded_rows().bytes();
        assert!(
            resolution < with_head && with_head - resolution < 256,
            "{resolution} and {with_head}"
        );
        assert!(with_head < MAX_LOADED_ROWS_BYTES / 16, "{with_head}");
    }
}
