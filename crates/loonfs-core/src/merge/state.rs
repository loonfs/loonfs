//! One inode's state at one sequence, as a merge compares it, and the reads
//! that build it.

use super::memory::PlanningMemory;
use crate::error::Result;
use crate::heap_bytes::HeapBytes;
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, InodeRowFamily, MetadataView,
    MetadataViewSession, MetadataVisibilityReads, RevisionRecord,
};
use crate::path::read::{resolve_visible_inode, AncestorPaths};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::manifest::DeltaPosition;
use loonfs_types::{
    AbsolutePath, AccessGrants, Attributes, InodeId, InodeKind, MergeConflictRevision,
    MergeConflictVersion, ROOT_INODE_ID,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::mem::size_of;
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
/// ancestors, one level at a time, until a level adds no parent, and
/// returns the inodes that the first load covered.
///
/// A walk names two groups of readers. The walked readers are those on
/// which it calls `state` for every listed inode. The loaded views are the
/// views of the other readers that it may call `state` on, for some of the
/// inodes, as a classification reads the head for a changed inode and the
/// namespace at the fork point for a conflict. The rule:
///
/// - A load goes through every view of both groups, because a load never
///   goes through a read's segment keeper or a session's memo, so it can't
///   change what a later read finds.
/// - The ancestor pass looks up parents only in the walked readers, so it
///   makes no lookup that the walk doesn't make itself. In each walked
///   reader, it looks up the parent of the listed inodes and then of that
///   reader's own ancestors of them, and it stops where `state`'s walk up
///   stops in that reader (see [`StateReader::next_ancestor`]). `state`'s
///   visibility check walks every inode's ancestors up to that stop, through
///   the session's memo, whatever it memoized for another inode, so each
///   lookup of the pass is one that `state` makes for a listed inode in the
///   same reader. Each reader keeps the ancestors whose parents it looked
///   up, so it looks up each one once in the walk.
/// - Each level loads the new parents of every walked reader through every
///   view, and the walk keeps one set of the ancestors that it loaded, so a
///   directory is loaded once, in every view.
///
/// Two consequences. A parent that only a loaded view has, such as a
/// directory that the merged-into namespace moved an inode into, is found
/// by no lookup of the pass, so the lookup that reads it fetches its own
/// block. And a walk that ends early, at an error, a memory refusal, or a
/// conflict that stops it, leaves the pass's lookups for the rest of its
/// step without a matching `state` call. That's harmless: the lookups'
/// answers, and a segment keeper's answer to a missing segment, live in the
/// read's sessions and segments, which end with the walk. A missing segment
/// can also make the keeper find that the namespace has a newer manifest,
/// which drops the runtime's cached head, as any read that met the miss
/// would, and the next read loads the newer head.
///
/// The pass can't fail the walk. When a parent lookup fails, the pass ends
/// for the step, and the walk's own `state` call makes the same lookup. The
/// error that `state` then reports can be the one that the pass met, from
/// the session's or the keeper's memo. With a load limit of zero (see
/// [`MetadataView::key_load_limit`]), a walk makes no pass and sends the
/// requests that it would without one.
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
    /// For each walked reader, the ancestors whose parent it looked up.
    looked_up: Vec<HashSet<InodeId>>,
}

impl LoadedSteps {
    /// Returns the steps of `inode_ids`, sorted.
    pub(super) fn new(inode_ids: Vec<InodeId>) -> Self {
        Self {
            inode_ids,
            start: 0,
            loaded: HashSet::new(),
            looked_up: Vec::new(),
        }
    }

    /// Loads the blocks of the rows of the next inodes and of their
    /// ancestors, and returns the inodes that the load covered, or `None`
    /// after the last inode. `walked` are the readers on which the walk
    /// calls `state` for every listed inode, and `loaded` the views of the
    /// other readers that it may call `state` on. A walk passes the same
    /// readers to each call.
    pub(super) async fn next<'a, 'store, S: ObjectStore + ?Sized>(
        &mut self,
        walked: &mut [&mut StateReader<'a, 'store, S>],
        loaded: &[MetadataView<'a, 'store, S>],
    ) -> Option<&[InodeId]> {
        let rest = &self.inode_ids[self.start..];
        if rest.is_empty() {
            return None;
        }
        let views: Vec<_> = walked
            .iter()
            .map(|reader| reader.view)
            .chain(loaded.iter().copied())
            .collect();
        let covered = MetadataView::load_inode_rows(&views, rest, &InodeRowFamily::ALL).await;
        let step = self.start..self.start + covered;
        self.start = step.end;
        if MetadataView::key_load_limit(&views) > 0 {
            self.looked_up.resize_with(walked.len(), HashSet::new);
            load_ancestors(
                walked,
                &views,
                &self.inode_ids[step.clone()],
                &mut self.loaded,
                &mut self.looked_up,
            )
            .await;
        }
        Some(&self.inode_ids[step])
    }
}

/// Loads the rows of the ancestors of `step`, the inodes that a load just
/// covered, one level at a time, through `views`, and adds them to `loaded`,
/// the ancestors that the walk loaded.
///
/// Each reader of `walked` looks up the parents of its own frontier: first
/// the step's inodes, then the parents that it found and hasn't looked up
/// before, which `looked_up` keeps for each reader. Each level loads the
/// parents that any reader found and that `loaded` doesn't have, in as many
/// loads as they take. The pass ends when no reader has a frontier left, or
/// at a failed lookup.
async fn load_ancestors<S: ObjectStore + ?Sized>(
    walked: &mut [&mut StateReader<'_, '_, S>],
    views: &[MetadataView<'_, '_, S>],
    step: &[InodeId],
    loaded: &mut HashSet<InodeId>,
    looked_up: &mut [HashSet<InodeId>],
) {
    let mut frontiers = vec![step.to_vec(); walked.len()];
    let mut listed = true;
    while frontiers.iter().any(|frontier| !frontier.is_empty()) {
        let mut level = BTreeSet::new();
        for ((reader, frontier), looked_up) in walked
            .iter_mut()
            .zip(&mut frontiers)
            .zip(looked_up.iter_mut())
        {
            let mut parents = BTreeSet::new();
            for &inode_id in frontier.iter() {
                if !listed && !looked_up.insert(inode_id) {
                    continue;
                }
                match reader.next_ancestor(inode_id, listed).await {
                    Ok(Some(parent)) => {
                        if !looked_up.contains(&parent) {
                            parents.insert(parent);
                        }
                        if !loaded.contains(&parent) {
                            level.insert(parent);
                        }
                    }
                    Ok(None) => {}
                    Err(_) => return,
                }
            }
            *frontier = parents.into_iter().collect();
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
        listed = false;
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

    /// Returns the parent that [`Self::state`]'s walk up from `inode_id`
    /// reads next, or `None` where that walk stops: at the root, at an inode
    /// with a deletion in the trash, at an inode without a current parent
    /// binding, and, when `inode_id` is `listed` (one of the walk's own
    /// inodes), at an inode that doesn't exist at this sequence, whose state
    /// reads no ancestor.
    ///
    /// It makes the lookups that the visibility check of `state` makes for
    /// each inode on the way up (its deletion in the trash, then its current
    /// parent binding), through the reader's session, so their answers are
    /// memoized as `state` would memoize them. That check walks up to the
    /// same stops, so a pass that calls this for each parent that it found in
    /// this reader looks no further than `state` would.
    async fn next_ancestor(&mut self, inode_id: InodeId, listed: bool) -> Result<Option<InodeId>> {
        if listed && self.session.inode_at_seq(inode_id).await?.is_none() {
            return Ok(None);
        }
        if inode_id == ROOT_INODE_ID
            || self
                .session
                .find_deletion_in_trash(inode_id)
                .await?
                .is_some()
        {
            return Ok(None);
        }
        Ok(self
            .session
            .current_parent_binding_for_child(inode_id)
            .await?
            .map(|binding| binding.parent_inode_id))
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
    use loonfs_test_support::stores::RecordingStore;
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

    /// Drains `steps`, walking `readers` and loading `loaded` too, and
    /// returns the inodes of every step.
    async fn walk<'a, 'store, S: ObjectStore + ?Sized>(
        steps: &mut LoadedSteps,
        readers: &mut [&mut StateReader<'a, 'store, S>],
        loaded: &[MetadataView<'a, 'store, S>],
    ) -> Vec<InodeId> {
        let mut walked = Vec::new();
        while let Some(step) = steps.next(readers, loaded).await {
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
        let mut reader = StateReader::new(loaded_view.metadata_view(), &memory());
        let mut steps = LoadedSteps::new(files.clone());
        INODES_EXAMINED.with(|examined| examined.set(0));
        assert_eq!(walk(&mut steps, &mut [&mut reader], &[]).await, files);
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

    /// Checks that when a file's parent differs between two walked readers,
    /// as it does before and after a move, the walk loads both parents, and
    /// each load chooses the inodes' blocks in both views.
    #[tokio::test]
    async fn a_walk_loads_the_parent_of_a_moved_file_in_each_walked_reader() {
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
        walk(&mut steps, &mut [&mut before, &mut after], &[]).await;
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

    /// Checks that a view that the walk only loads gets the loads of the
    /// walked readers' ancestors, and that the pass makes no lookup through
    /// its reader, as the classification's pass makes none through the head
    /// or the base, so a parent that only that view has isn't loaded.
    #[tokio::test]
    async fn a_walk_looks_up_no_parent_in_a_view_that_it_only_loads() {
        let temp = tempfile::tempdir().expect("tempdir");
        let store = LocalFsStore::new(temp.path()).expect("store");
        let namespace_id = NamespaceId::parse("moved").expect("namespace");
        let (file, old_parent, _, before_seq) = moved(&store, &namespace_id).await;
        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let loaded_view = namespace
            .load_current_metadata_view()
            .await
            .expect("the namespace's view");
        let memory = memory();
        let mut before = StateReader::new(loaded_view.metadata_view_at(before_seq), &memory);
        let after = StateReader::new(loaded_view.metadata_view(), &memory);
        let mut steps = LoadedSteps::new(vec![file]);
        INODES_EXAMINED.with(|examined| examined.set(0));
        walk(&mut steps, &mut [&mut before], &[after.view()]).await;
        assert_eq!(steps.loaded, HashSet::from([old_parent, ROOT_INODE_ID]));
        assert_eq!(
            INODES_EXAMINED.with(std::cell::Cell::get),
            2 * 3,
            "both views chose the blocks of the file and the walked ancestors"
        );
        let counters = after.session.counters();
        assert_eq!(counters.current_parent_binding_calls, 0);
        assert_eq!(counters.direntry_child_scan_calls, 0);
        assert_eq!(counters.scan_prefix_calls, 0);
    }

    /// Checks that each walked reader walks only its own chain of ancestors.
    /// Before the moves, `/t{k}/b{k}` for each `k`; after them, each `t{k}`
    /// is inside `b{k+1}`, which is at the root. So `b0`'s ancestors are
    /// `t0` before and `t0` and `b1` after, but following every reader's
    /// parent of each ancestor would go on through `t1`, `b2`, and so on.
    #[tokio::test]
    async fn a_walk_follows_each_readers_own_ancestors() {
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
        let memory = memory();
        let mut before = StateReader::new(loaded_view.metadata_view_at(before_seq), &memory);
        let mut after = StateReader::new(loaded_view.metadata_view(), &memory);
        let mut steps = LoadedSteps::new(vec![bottoms[0]]);
        INODES_EXAMINED.with(|examined| examined.set(0));
        walk(&mut steps, &mut [&mut before, &mut after], &[]).await;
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
        use crate::limits::MAX_INODES_PER_LOAD;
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
        let mut reader = StateReader::new(loaded_view.metadata_view(), &memory());
        assert!(MetadataView::key_load_limit(&[reader.view()]) > 0);
        let inode_ids: Vec<_> = (0..MAX_INODES_PER_LOAD + 1_000)
            .map(|index| {
                InodeId::generate(CommitSeq(1_000 + index as u64), std::num::NonZeroU32::MIN)
            })
            .collect();
        let mut steps = LoadedSteps::new(inode_ids);
        let mut sizes = Vec::new();
        while let Some(step) = steps.next(&mut [&mut reader], &[]).await {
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
        assert_eq!(walk(&mut steps, &mut [&mut reader], &[]).await, files);
        assert_eq!(store.take_gets(), Vec::new());
        assert!(steps.loaded.is_empty());
        reader.state(files[0]).await.expect("state");
        assert!(
            !store.take_gets().is_empty(),
            "the state's own lookups read the segments"
        );
    }
}
