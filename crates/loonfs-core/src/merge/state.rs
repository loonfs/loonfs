//! One inode's state at one sequence, as a merge compares it, and the reads
//! that build it.

use super::memory::PlanningMemory;
use crate::error::Result;
use crate::heap_bytes::HeapBytes;
use crate::limits::MAX_INODES_PER_LOAD;
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, InodeRowFamily, MetadataView,
    MetadataViewSession, RevisionRecord,
};
use crate::path::read::{resolve_visible_inode, AncestorPaths};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::DeltaPosition;
use loonfs_types::{
    AbsolutePath, AccessGrants, Attributes, InodeId, InodeKind, MergeConflictRevision,
    MergeConflictVersion,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::mem::size_of;
use std::pin::Pin;
use std::sync::Arc;

/// The estimated bytes of one path cache entry beyond its path's heap bytes.
///
/// The estimate is the entry's slot in the hash table, twice over, because
/// a hash table that just grew has about twice as many slots as entries.
const PATH_ENTRY_BYTES: usize = 2 * size_of::<(InodeId, AbsolutePath)>();

/// One inode's rows at one sequence: its own binding row, its path when it's
/// visible, and its newest revision, attribute, and access rows.
#[derive(Debug, Clone)]
pub(super) struct InodeState {
    pub(super) kind: InodeKind,
    /// The inode's own binding row: its parent, its name there, and the
    /// row's position. The root has none, and neither does an inode whose
    /// own delete unbound its row.
    pub(super) edge: Option<Edge>,
    /// The inode's path, when the inode is visible: no tombstone on it or
    /// on an ancestor hides it.
    pub(super) path: Option<AbsolutePath>,
    /// A file's newest revision. A directory has none.
    pub(super) revision: Option<RevisionRecord>,
    pub(super) attributes: Option<AttributesRevisionRecord>,
    pub(super) access: Option<AccessRevisionRecord>,
}

/// An inode's parent, its name there, and the position of the binding row
/// that bound it.
#[derive(Debug, Clone)]
pub(super) struct Edge {
    pub(super) parent_inode_id: InodeId,
    pub(super) display_name: String,
    pub(super) binding: DeltaPosition,
}

impl InodeState {
    /// Returns the inode's own binding row, or `None` for the root and for
    /// an inode whose own delete unbound the row.
    pub(super) fn edge(&self) -> Option<&Edge> {
        self.edge.as_ref()
    }

    /// Returns whether the inode is visible.
    pub(super) fn is_visible(&self) -> bool {
        self.path.is_some()
    }

    /// Returns whether the inode's own binding row has the same parent and
    /// name in both states, or is unbound in both. A name that changes only
    /// its case changes the edge.
    pub(super) fn same_binding(&self, other: &Self) -> bool {
        match (&self.edge, &other.edge) {
            (Some(left), Some(right)) => {
                left.parent_inode_id == right.parent_inode_id
                    && left.display_name == right.display_name
            }
            (None, None) => true,
            _ => false,
        }
    }

    /// Returns whether the file has the same content in both states.
    pub(super) fn same_content(&self, other: &Self) -> bool {
        self.revision.as_ref().map(|row| &row.content_ref)
            == other.revision.as_ref().map(|row| &row.content_ref)
    }

    /// Returns the inode's attributes, which are empty without a row.
    pub(super) fn attributes(&self) -> Attributes {
        self.attributes
            .as_ref()
            .map(|row| row.attributes.clone())
            .unwrap_or_default()
    }

    /// Returns whether the inode has the same attributes in both states.
    pub(super) fn same_attributes(&self, other: &Self) -> bool {
        self.attributes() == other.attributes()
    }

    /// Returns the inode's boundary flag and direct grants, which are off
    /// and empty without a row.
    pub(super) fn access(&self) -> (bool, AccessGrants) {
        self.access.as_ref().map_or_else(
            || (false, AccessGrants::default()),
            |row| (row.boundary, row.grants.clone()),
        )
    }

    /// Returns whether the inode has the same access in both states.
    pub(super) fn same_access(&self, other: &Self) -> bool {
        self.access() == other.access()
    }

    /// Returns this state as a version of a merge conflict, or `None` when
    /// the inode is hidden.
    pub(super) fn conflict_version(&self) -> Option<MergeConflictVersion> {
        Some(MergeConflictVersion {
            path: self.path.clone()?,
            revision: self.revision.as_ref().map(|row| MergeConflictRevision {
                revision_no: row.revision_no,
                content_ref: row.content_ref.clone(),
            }),
        })
    }
}

/// Reads inode states at one sequence, and keeps the paths it resolved so
/// that each directory's walk to the root runs once.
pub(super) struct StateReader<'a, 'store, S: ObjectStore + ?Sized> {
    view: MetadataView<'a, 'store, S>,
    session: MetadataViewSession<'a, 'store, S>,
    /// The paths resolved so far, which their descendants' paths start
    /// from. It grows with the inodes that a merge reads, which
    /// [`MAX_MERGED_INODES`](crate::commit::wal_size::MAX_MERGED_INODES)
    /// bounds, and with their ancestors.
    paths: MeasuredPaths,
}

/// The sorted list of inodes whose states a walk reads, split into steps,
/// with the blocks of each step's rows, and of their ancestors' rows, loaded
/// before the walk reads them.
///
/// If each lookup of a walk fetched its own block when it ran, the walk
/// would wait for one GET after another. Before the walk reads the next
/// inodes' states, [`Self::next`] loads the blocks of the rows that
/// [`StateReader::state`] reads by inode ID for those inodes (see
/// [`MetadataView::load_inode_rows`]). It then loads the rows of their
/// ancestors, one level at a time, and returns the inodes that the first
/// load covered.
///
/// Neither the loads nor the ancestor pass go through a read's segment
/// keeper or a read's session, so they can't change what the walk's lookups
/// return or what their errors turn into. The loads send store requests and
/// insert the blocks that they fetch into the block cache. The pass sends
/// none: it finds each level's parents in the WAL tail and in the blocks,
/// filters and indexes that the block cache already has, through cache-only
/// views of its own (see [`MetadataView::cache_only`]), whose lookups keep
/// no answers. (A lookup through such a view can still insert a segment's
/// filter into the block cache when the manifest holds the filter inline,
/// because that needs no request.) A parent that the pass can't find
/// without a store request ends that chain, and the walk's own lookups read
/// the rest.
///
/// In each view, the pass follows the current parent bindings up from the
/// listed inodes, one lookup for each inode. A view's chain stops at the
/// root, at an inode without a current binding, at a parent that the view
/// already looked up, at an inode that a load of the walk covered (in this
/// step or an earlier one, whose pass looked up its parent), and at a miss
/// in the cache. A chain that went above a deletion in the trash, where
/// `state`'s walk stops, would only load a few more blocks, inside the cap,
/// and a delete unbinds the deleted inode, so it stops there too. Each view
/// keeps the ancestors whose parents it looked up, so it looks each one up
/// once in the walk, and the walk keeps one set of the ancestors that it
/// loaded, so the passes load each ancestor once, in every view, and never
/// load one of the walk's own inodes. (A later step that lists an ancestor
/// that a pass loaded loads it again, and finds its blocks in the cache.) A
/// step's pass looks up the parents of at most [`MAX_INODES_PER_LOAD`]
/// ancestors.
///
/// With a load limit of zero (see [`MetadataView::key_load_limit`]), a walk
/// makes no pass and sends the requests that it would without one.
///
/// The rule for which walks load: a walk over a known, sorted list of inode
/// IDs that calls [`StateReader::state`] on those inodes loads first. A walk
/// that reads its inodes only through lookups that a session memoized in an
/// earlier walk, or that rereads the state of an inode that an earlier walk
/// loaded, as a conflict does, doesn't load.
pub(super) struct LoadedSteps {
    inode_ids: Vec<InodeId>,
    start: usize,
    /// The ancestors that the walk loaded, in every view.
    loaded: HashSet<InodeId>,
    /// For each view, the ancestors whose parent the pass looked up.
    looked_up: Vec<HashSet<InodeId>>,
}

impl LoadedSteps {
    /// Returns the steps of `inode_ids`, which are sorted.
    pub(super) fn new(inode_ids: Vec<InodeId>) -> Self {
        Self {
            inode_ids,
            start: 0,
            loaded: HashSet::new(),
            looked_up: Vec::new(),
        }
    }

    /// Loads the blocks of the rows of the next inodes and of their
    /// ancestors in `views`, the views of the readers that the walk may read
    /// those inodes' states in, and returns the inodes that the load
    /// covered, or `None` after the last inode. A walk passes the same views
    /// to each call.
    pub(super) async fn next<S: ObjectStore + ?Sized>(
        &mut self,
        views: &[MetadataView<'_, '_, S>],
    ) -> Option<&[InodeId]> {
        let rest = &self.inode_ids[self.start..];
        if rest.is_empty() {
            return None;
        }
        let covered = MetadataView::load_inode_rows(views, rest, &InodeRowFamily::ALL).await;
        let step = self.start..self.start + covered;
        self.start = step.end;
        if MetadataView::key_load_limit(views) > 0 {
            self.looked_up.resize_with(views.len(), HashSet::new);
            load_ancestors(
                views,
                &self.inode_ids[step.clone()],
                &self.inode_ids[..step.end],
                &mut self.loaded,
                &mut self.looked_up,
                MAX_INODES_PER_LOAD,
            )
            .await;
        }
        Some(&self.inode_ids[step])
    }
}

/// Loads the rows of the ancestors of `step`, the inodes that a load just
/// covered, one level at a time, through `views`, and adds them to `loaded`,
/// the ancestors that the walk loaded. `walked` has the inodes that the
/// walk's loads covered, sorted, the step's included.
///
/// Each view looks up the parents of its own frontier, through a cache-only
/// view of its own: first the step's inodes, then the parents that it found
/// and hasn't looked up before, which `looked_up` keeps for each view. A
/// lookup that would need a store request ends its chain, and so does a
/// parent in `walked`, whose own step looked up its parent. Each level loads
/// the parents that any view found and that neither `loaded` nor `walked`
/// has, in as many loads as they take. The pass looks up the parents of at
/// most `max_ancestors` ancestors, and ends when no view has a frontier
/// left.
async fn load_ancestors<S: ObjectStore + ?Sized>(
    views: &[MetadataView<'_, '_, S>],
    step: &[InodeId],
    walked: &[InodeId],
    loaded: &mut HashSet<InodeId>,
    looked_up: &mut [HashSet<InodeId>],
    max_ancestors: usize,
) {
    let segments: Vec<_> = views
        .iter()
        .map(|view| view.manifest_segments().cache_only())
        .collect();
    let cache_only_views: Vec<_> = views
        .iter()
        .zip(&segments)
        .map(|(view, segments)| view.cache_only(segments))
        .collect();
    let mut frontiers = vec![step.to_vec(); views.len()];
    let mut ancestors_looked_up = 0;
    while frontiers.iter().any(|frontier| !frontier.is_empty()) {
        let mut level = BTreeSet::new();
        for ((view, frontier), looked_up) in cache_only_views
            .iter()
            .zip(&mut frontiers)
            .zip(looked_up.iter_mut())
        {
            let mut parents = Vec::new();
            for &inode_id in frontier.iter() {
                // A boxed lookup keeps the cache-only reads' futures out of
                // the type of every future that awaits the pass.
                let lookup: Pin<Box<dyn Future<Output = _> + Send + '_>> =
                    Box::pin(view.current_parent_binding_for_child(inode_id));
                let Ok(Some(binding)) = lookup.await else {
                    continue;
                };
                let parent = binding.parent_inode_id;
                if walked.binary_search(&parent).is_ok() {
                    continue;
                }
                if !loaded.contains(&parent) {
                    level.insert(parent);
                }
                if ancestors_looked_up < max_ancestors && looked_up.insert(parent) {
                    ancestors_looked_up += 1;
                    parents.push(parent);
                }
            }
            *frontier = parents;
        }
        let level: Vec<_> = level.into_iter().collect();
        let mut start = 0;
        while start < level.len() {
            let covered =
                MetadataView::load_inode_rows(views, &level[start..], &InodeRowFamily::ALL).await;
            if covered == 0 {
                break;
            }
            start += covered;
        }
        loaded.extend(level);
    }
}

/// A path cache that adds the bytes of each entry to the plan's memory as
/// the entry is inserted.
struct MeasuredPaths {
    paths: HashMap<InodeId, AbsolutePath>,
    memory: Arc<PlanningMemory>,
}

impl AncestorPaths for MeasuredPaths {
    fn get(&self, inode_id: &InodeId) -> Option<&AbsolutePath> {
        self.paths.get(inode_id)
    }

    fn insert(&mut self, inode_id: InodeId, path: AbsolutePath) {
        self.memory
            .add_path_bytes(PATH_ENTRY_BYTES.saturating_add(path.heap_bytes()));
        self.paths.insert(inode_id, path);
    }
}

impl<'a, 'store, S: ObjectStore + ?Sized> StateReader<'a, 'store, S> {
    /// Returns a reader of `view` whose path cache reports to `memory`.
    pub(super) fn new(view: MetadataView<'a, 'store, S>, memory: &Arc<PlanningMemory>) -> Self {
        Self {
            view,
            session: view.session(),
            paths: MeasuredPaths {
                paths: HashMap::new(),
                memory: Arc::clone(memory),
            },
        }
    }

    pub(super) fn view(&self) -> MetadataView<'a, 'store, S> {
        self.view
    }

    pub(super) fn session(&mut self) -> &mut MetadataViewSession<'a, 'store, S> {
        &mut self.session
    }

    /// Reads `inode_id`'s state, or `None` when the inode doesn't exist at
    /// this sequence. The read checks the merge allowance when the plan's
    /// path caches have grown by 1 MiB since the last check.
    pub(super) async fn state(&mut self, inode_id: InodeId) -> Result<Option<InodeState>> {
        let Some(inode) = self.session.inode_at_seq(inode_id).await? else {
            return Ok(None);
        };
        let resolved = resolve_visible_inode(&mut self.session, &mut self.paths, inode_id).await?;
        self.paths.memory.check_paths()?;
        // A delete unbinds the inode's own row before it records the
        // tombstone, so a hidden inode whose row is still bound is hidden by
        // an ancestor's deletion.
        let (path, edge) = match resolved {
            Some(resolved) => {
                let edge = resolved.parent_inode_id.zip(resolved.binding_version).map(
                    |(parent_inode_id, binding)| Edge {
                        parent_inode_id,
                        display_name: resolved.display_name,
                        binding,
                    },
                );
                (Some(resolved.absolute_path), edge)
            }
            None => {
                let edge = self
                    .session
                    .current_parent_binding_for_child(inode_id)
                    .await?
                    .and_then(|binding| {
                        Some(Edge {
                            parent_inode_id: binding.parent_inode_id,
                            display_name: binding.display_name()?.to_string(),
                            binding: binding.bind_position,
                        })
                    });
                (None, edge)
            }
        };
        let revision = match inode.inode_kind {
            InodeKind::File => self.view.latest_revision_record(inode_id).await?,
            InodeKind::Directory => None,
        };
        Ok(Some(InodeState {
            kind: inode.inode_kind,
            edge,
            path,
            revision,
            attributes: self.view.latest_attributes_revision(inode_id).await?,
            access: self.view.latest_access_revision(inode_id).await?,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::INODES_EXAMINED;
    use crate::publish::FilesystemOperation;
    use crate::test_support::{writer_at, NamespaceFixture};
    use crate::MergeAllowance;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_test_support::stores::{KeyPredicate, RecordingStore};
    use loonfs_types::ROOT_INODE_ID;
    use loonfs_types::{CommitId, CommitSeq, FilesystemEvent, NamespaceId};

    fn memory() -> Arc<PlanningMemory> {
        PlanningMemory::new(MergeAllowance::unshared(std::num::NonZeroUsize::MAX, 3))
    }

    /// Creates the directory at `path` and returns its inode ID, and the
    /// sequence of its commit.
    async fn create_directory(
        fixture: &NamespaceFixture<&LocalFsStore>,
        path: &str,
    ) -> (InodeId, CommitSeq) {
        let commit = fixture
            .submit_operation(
                CommitId::generate(),
                FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse(path).expect("path"),
                    parents: false,
                },
                Vec::new(),
            )
            .await
            .expect("create a directory");
        (created(&commit)[0], commit.committed_seq)
    }

    /// Returns the inode IDs that `commit` created.
    fn created(commit: &loonfs_types::Commit) -> Vec<InodeId> {
        commit
            .events
            .iter()
            .filter_map(|event| match event {
                FilesystemEvent::DirectoryCreated { inode_id, .. }
                | FilesystemEvent::FileCreated { inode_id, .. } => Some(*inode_id),
                _ => None,
            })
            .collect()
    }

    /// Drains `steps` through `views`, and returns the inodes of every step.
    async fn walk<S: ObjectStore + ?Sized>(
        steps: &mut LoadedSteps,
        views: &[MetadataView<'_, '_, S>],
    ) -> Vec<InodeId> {
        let mut walked = Vec::new();
        while let Some(step) = steps.next(views).await {
            walked.extend_from_slice(step);
        }
        walked
    }

    /// The namespace of the tree tests: `/l1/l2/l3/d{0..4}/f{0..4}`, five
    /// levels below the root, folded, with the files' inode IDs, sorted, and
    /// the directories' inode IDs.
    async fn tree(
        store: &LocalFsStore,
        namespace_id: &NamespaceId,
    ) -> (Vec<InodeId>, Vec<InodeId>) {
        let writer = writer_at("tree-writer", 1_000);
        let fixture = NamespaceFixture::new(store, namespace_id, &writer);
        fixture.create().await.expect("create the namespace");
        let mut directories = vec![ROOT_INODE_ID];
        for path in ["/l1", "/l1/l2", "/l1/l2/l3"] {
            directories.push(create_directory(&fixture, path).await.0);
        }
        let mut paths = Vec::new();
        for directory in 0..4 {
            directories.push(
                create_directory(&fixture, &format!("/l1/l2/l3/d{directory}"))
                    .await
                    .0,
            );
            paths.extend((0..4).map(|file| format!("/l1/l2/l3/d{directory}/f{file}")));
        }
        let commit = fixture
            .write_files_bytes(&paths, b"tree")
            .await
            .expect("write the files");
        let mut files = created(&commit);
        files.sort_unstable();
        assert_eq!(files.len(), paths.len());
        fixture.folded_manifest().await.expect("fold");
        (files, directories)
    }

    /// Checks that a walk over the files of a tree five levels deep loads
    /// the rows of each of their ancestors, up to the root, and examines
    /// each ancestor once, though every file shares the top three.
    #[tokio::test]
    async fn a_walk_loads_each_ancestor_of_its_inodes_once() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, directories) = tree(&store, &namespace_id).await;
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let mut steps = LoadedSteps::new(files.clone());
        INODES_EXAMINED.with(|examined| examined.set(0));
        assert_eq!(
            walk(&mut steps, &[loaded_view.metadata_view()]).await,
            files
        );
        assert_eq!(steps.loaded, directories.iter().copied().collect());
        assert_eq!(
            INODES_EXAMINED.with(std::cell::Cell::get),
            files.len() + directories.len(),
            "each inode was examined once"
        );
    }

    /// The moved-file namespace: `/old/f` moved to `/new/f`, folded, with the
    /// file's inode ID, the old and the new parent's, and the sequence before
    /// the move.
    async fn moved(
        store: &LocalFsStore,
        namespace_id: &NamespaceId,
    ) -> (InodeId, InodeId, InodeId, CommitSeq) {
        let writer = writer_at("moved-writer", 1_000);
        let fixture = NamespaceFixture::new(store, namespace_id, &writer);
        fixture.create().await.expect("create the namespace");
        let (old_parent, _) = create_directory(&fixture, "/old").await;
        let (new_parent, _) = create_directory(&fixture, "/new").await;
        let written = fixture
            .write_file_bytes("/old/f", b"moved", None)
            .await
            .expect("write the file");
        fixture
            .move_path("/old/f", "/new/f", None)
            .await
            .expect("move the file");
        fixture.folded_manifest().await.expect("fold");
        (
            created(&written)[0],
            old_parent,
            new_parent,
            written.committed_seq,
        )
    }

    /// Checks that when a file's parent differs between two views, as it
    /// does before and after a move, each view finds its own parent, so the
    /// walk loads both, and each load chooses the inodes' blocks in both
    /// views.
    #[tokio::test]
    async fn a_walk_loads_the_parent_of_a_moved_file_in_each_view() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("moved").expect("namespace");
        let (file, old_parent, new_parent, before_seq) = moved(&store, &namespace_id).await;
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let memory = memory();
        let mut before = StateReader::new(loaded_view.metadata_view_at(before_seq), &memory);
        let mut after = StateReader::new(loaded_view.metadata_view(), &memory);
        let mut steps = LoadedSteps::new(vec![file]);
        INODES_EXAMINED.with(|examined| examined.set(0));
        walk(&mut steps, &[before.view(), after.view()]).await;
        assert_eq!(
            steps.loaded,
            HashSet::from([old_parent, new_parent, ROOT_INODE_ID])
        );
        assert_eq!(
            INODES_EXAMINED.with(std::cell::Cell::get),
            2 * 4,
            "both views chose the blocks of the file and its three ancestors"
        );
        let parent = |state: Option<InodeState>| {
            state
                .and_then(|state| state.edge)
                .map(|edge| edge.parent_inode_id)
        };
        assert_eq!(
            parent(before.state(file).await.expect("state")),
            Some(old_parent)
        );
        assert_eq!(
            parent(after.state(file).await.expect("state")),
            Some(new_parent)
        );
    }

    /// Checks that the pass sends no store request: a step through readers'
    /// views sends the requests that loads of its inodes and of their
    /// ancestors send, and no other, and the readers' sessions stay empty.
    #[tokio::test]
    async fn a_walks_ancestor_pass_sends_no_request_and_leaves_the_readers_sessions_alone() {
        let temp = tempfile::tempdir().expect("tempdir");
        let local = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, directories) = tree(&local, &namespace_id).await;
        let store = RecordingStore::new(
            LocalFsStore::new(temp.path()).expect("store"),
            KeyPredicate::any(),
        );
        let requests_of_a_step = |with_pass: bool| {
            let (store, namespace_id) = (&store, &namespace_id);
            let files = files.clone();
            let directories = directories.clone();
            async move {
                let namespace =
                    crate::test_support::namespace_store_with_segment_cache(store, namespace_id);
                let loaded_view = namespace
                    .load_current_metadata_view()
                    .await
                    .expect("the namespace's view");
                let mut reader = StateReader::new(loaded_view.metadata_view(), &memory());
                store.reset();
                if with_pass {
                    let mut steps = LoadedSteps::new(files.clone());
                    assert_eq!(walk(&mut steps, &[reader.view()]).await, files);
                    assert_eq!(steps.loaded, directories.iter().copied().collect());
                    let session = reader.session();
                    assert_eq!(session.counters().current_parent_binding_calls, 0);
                    assert!(session.latest_parent_binding_cache.is_empty());
                    assert!(session.hiding_tombstone_cache.is_empty());
                } else {
                    for inode_ids in [&files, &directories] {
                        MetadataView::load_inode_rows(
                            &[reader.view()],
                            inode_ids,
                            &InodeRowFamily::ALL,
                        )
                        .await;
                    }
                }
                let mut requests = store.take();
                requests.sort_by_key(|request| format!("{request:?}"));
                requests
            }
        };
        let with_pass = requests_of_a_step(true).await;
        assert!(!with_pass.is_empty(), "the loads read the segments");
        assert_eq!(
            format!("{with_pass:?}"),
            format!("{:?}", requests_of_a_step(false).await)
        );
    }

    /// Checks that a parent that isn't in the block cache ends its chain
    /// without a request, and that the walk's states are the same as with
    /// a pass that found every ancestor.
    #[tokio::test]
    async fn a_parent_missing_from_the_block_cache_ends_its_chain() {
        let temp = tempfile::tempdir().expect("tempdir");
        let local = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, _) = tree(&local, &namespace_id).await;
        let store = RecordingStore::new(
            LocalFsStore::new(temp.path()).expect("store"),
            KeyPredicate::any(),
        );
        let paths = |cold: bool| {
            let (store, namespace_id) = (&store, &namespace_id);
            let files = files.clone();
            async move {
                let namespace =
                    crate::test_support::namespace_store_with_segment_cache(store, namespace_id);
                let loaded_view = namespace
                    .load_current_metadata_view()
                    .await
                    .expect("the namespace's view");
                let mut reader = StateReader::new(loaded_view.metadata_view(), &memory());
                if cold {
                    // The pass alone, without the step's load, finds nothing in
                    // the empty block cache.
                    store.reset();
                    let mut loaded = HashSet::new();
                    load_ancestors(
                        &[reader.view()],
                        &files,
                        &files,
                        &mut loaded,
                        &mut [HashSet::new()],
                        MAX_INODES_PER_LOAD,
                    )
                    .await;
                    assert!(loaded.is_empty());
                    assert!(store.take().is_empty(), "the pass sent no request");
                } else {
                    walk(&mut LoadedSteps::new(files.clone()), &[reader.view()]).await;
                }
                let mut paths = Vec::new();
                for &file in &files {
                    let state = reader.state(file).await.expect("state").expect("a file");
                    paths.push(state.path.expect("a visible file"));
                }
                paths
            }
        };
        assert_eq!(paths(true).await, paths(false).await);
    }

    /// Checks that a step's pass stops after it looked up the parents of
    /// its most ancestors, across its levels.
    #[tokio::test]
    async fn a_pass_looks_up_the_parents_of_at_most_its_most_ancestors() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, directories) = tree(&store, &namespace_id).await;
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let views = [loaded_view.metadata_view()];
        MetadataView::load_inode_rows(&views, &files, &InodeRowFamily::ALL).await;
        // The four directories of the files, then `l3`, whose parent `l2` is
        // the last that the pass finds.
        let mut loaded = HashSet::new();
        load_ancestors(
            &views,
            &files,
            &files,
            &mut loaded,
            &mut [HashSet::new()],
            5,
        )
        .await;
        let (root, l1, l2) = (directories[0], directories[1], directories[2]);
        let expected: HashSet<_> = directories
            .iter()
            .copied()
            .filter(|directory| ![root, l1].contains(directory))
            .collect();
        assert!(expected.contains(&l2));
        assert_eq!(loaded, expected);
    }

    /// Checks that an inode that an earlier step covered isn't loaded or
    /// looked up again as an ancestor of a later step's inodes. The first
    /// step is the directory `d0`, which the pass walks up to the root, and
    /// the second is the tree's files, whose parents are `d0` to `d3`, so the
    /// second pass loads `d1` to `d3` alone.
    #[tokio::test]
    async fn a_pass_skips_the_inodes_that_earlier_steps_covered() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, directories) = tree(&store, &namespace_id).await;
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let views = [loaded_view.metadata_view()];
        let d0 = directories[4];
        let mut walked = vec![d0];
        walked.extend_from_slice(&files);
        assert!(walked.is_sorted(), "the directory is older than the files");
        let mut loaded = HashSet::new();
        let mut looked_up = [HashSet::new()];
        for (step, covered) in [(&walked[..1], 1), (&walked[1..], walked.len())] {
            MetadataView::load_inode_rows(&views, step, &InodeRowFamily::ALL).await;
            INODES_EXAMINED.with(|examined| examined.set(0));
            load_ancestors(
                &views,
                step,
                &walked[..covered],
                &mut loaded,
                &mut looked_up,
                MAX_INODES_PER_LOAD,
            )
            .await;
            let expected = if covered == 1 { 4 } else { 3 };
            assert_eq!(INODES_EXAMINED.with(std::cell::Cell::get), expected);
        }
        let mut expected: HashSet<_> = directories.iter().copied().collect();
        expected.remove(&d0);
        assert_eq!(loaded, expected);
    }

    /// Checks that each view walks only its own chain of ancestors.
    /// Before the moves, `/t{k}/b{k}` for each `k`; after them, each `t{k}`
    /// is inside `b{k+1}`, which is at the root. So `b0`'s ancestors are
    /// `t0` before and `t0` and `b1` after, but following every reader's
    /// parent of each ancestor would go on through `t1`, `b2`, and so on.
    #[tokio::test]
    async fn a_walk_follows_each_views_own_ancestors() {
        const PAIRS: usize = 6;
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("chain").expect("namespace");
        let writer = writer_at("chain-writer", 1_000);
        let fixture = NamespaceFixture::new(&store, &namespace_id, &writer);
        fixture.create().await.expect("create the namespace");
        let mut tops = Vec::new();
        let mut bottoms = Vec::new();
        let mut before_seq = CommitSeq(0);
        for pair in 0..PAIRS {
            tops.push(create_directory(&fixture, &format!("/t{pair}")).await.0);
            let (bottom, seq) = create_directory(&fixture, &format!("/t{pair}/b{pair}")).await;
            bottoms.push(bottom);
            before_seq = seq;
        }
        for pair in 1..PAIRS {
            fixture
                .move_path(&format!("/t{pair}/b{pair}"), &format!("/b{pair}"), None)
                .await
                .expect("move the bottom directory to the root");
            let above = pair - 1;
            let from = if above == 0 {
                "/t0".to_owned()
            } else {
                format!("/t{above}")
            };
            fixture
                .move_path(&from, &format!("/b{pair}/t{above}"), None)
                .await
                .expect("move the top directory below it");
        }
        fixture.folded_manifest().await.expect("fold");
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let mut steps = LoadedSteps::new(vec![bottoms[0]]);
        INODES_EXAMINED.with(|examined| examined.set(0));
        walk(
            &mut steps,
            &[
                loaded_view.metadata_view_at(before_seq),
                loaded_view.metadata_view(),
            ],
        )
        .await;
        assert_eq!(
            steps.loaded,
            HashSet::from([tops[0], bottoms[1], ROOT_INODE_ID])
        );
        assert_eq!(INODES_EXAMINED.with(std::cell::Cell::get), 2 * 4);
    }

    /// Checks that a walk over more inodes than one load covers, whose
    /// inodes choose no blocks, returns steps of at most
    /// [`MAX_INODES_PER_LOAD`](crate::limits::MAX_INODES_PER_LOAD).
    #[tokio::test]
    async fn a_load_of_inodes_that_choose_no_blocks_covers_at_most_its_inode_count() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("empty").expect("namespace");
        let writer = writer_at("empty-writer", 1_000);
        NamespaceFixture::new(&store, &namespace_id, &writer)
            .create()
            .await
            .expect("create the namespace");
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let reader = StateReader::new(loaded_view.metadata_view(), &memory());
        assert!(MetadataView::key_load_limit(&[reader.view()]) > 0);
        let inode_ids: Vec<_> = (0..MAX_INODES_PER_LOAD + 1_000)
            .map(|index| {
                InodeId::generate(CommitSeq(1_000 + index as u64), std::num::NonZeroU32::MIN)
            })
            .collect();
        let mut steps = LoadedSteps::new(inode_ids);
        let mut sizes = Vec::new();
        while let Some(step) = steps.next(&[reader.view()]).await {
            sizes.push(step.len());
        }
        assert_eq!(sizes, vec![MAX_INODES_PER_LOAD, 1_000]);
    }

    /// Checks that with a block cache that keeps nothing, so a load limit of
    /// zero, a walk looks up no parent ahead of its reads: its steps send no
    /// GET of a segment, as a walk without loads sends none before it reads.
    #[tokio::test]
    async fn a_walk_with_a_zero_load_limit_looks_up_no_ancestor() {
        let temp = tempfile::tempdir().expect("tempdir");
        let local = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("tree").expect("namespace");
        let (files, _) = tree(&local, &namespace_id).await;
        let store =
            RecordingStore::metadata_segments(LocalFsStore::new(temp.path()).expect("store"));
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let mut reader = StateReader::new(loaded_view.metadata_view(), &memory());
        assert_eq!(MetadataView::key_load_limit(&[reader.view()]), 0);
        store.reset();
        let mut steps = LoadedSteps::new(files.clone());
        assert_eq!(walk(&mut steps, &[reader.view()]).await, files);
        assert_eq!(store.take_gets(), Vec::new());
        assert!(steps.loaded.is_empty());
        reader.state(files[0]).await.expect("state");
        assert!(
            !store.take_gets().is_empty(),
            "the state's own lookups read the segments"
        );
    }
}
