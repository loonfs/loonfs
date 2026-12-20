//! [`LoadedRows`]: the answers that a request's lookups found in a
//! manifest's segments, kept with the request so that its plan doesn't read
//! the segments again.

use super::durable_cache::ParentNameCacheKey;
use super::view_revisions::LayoutHead;
use super::{DirentryBindingRecord, InodeRecord, RevisionRecord, SubtreeTombstoneRecord};
use crate::heap_bytes::{hash_map_table_bytes, hash_map_table_bytes_with_room, HeapBytes};
use crate::limits::MAX_LOADED_ROWS_BYTES;
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::NamespaceManifestEnvelope;
use loonfs_types::{ContentId, InodeId};
use std::collections::HashMap;
use std::hash::Hash;
use std::mem::size_of;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The answers that one request's lookups found in the segments of one
/// manifest.
///
/// The answers are for the five lookups that resolution makes, and for the
/// head of each chain that the request appends to. An answer can be empty,
/// when the manifest has no row for the key.
///
/// A request starts with no answers, so its rows match no manifest. The
/// caller's load fills them, through one view of one manifest, before the
/// request is queued (see [`crate::NamespaceEngine::load_commit_rows`]).
/// The plan of a merge or a rebase's replay commit fills the commit's rows
/// as it reads. The request's plan then reads them. A lookup through a view of the same
/// manifest uses the answer for its key in place of reading the segments,
/// and a lookup without an answer reads the segments and keeps nothing. A
/// manifest's segments never change, and a view at or above the manifest's
/// head finds every one of the manifest's rows of a key, so an answer is the
/// same for every such view of the manifest, whatever the WAL tail and the
/// commits above it contain. The view composes those on top of the answer,
/// as it composes them on top of the segments. A plan at a newer manifest
/// finds no answers in the rows.
///
/// The answers weigh at most the rows' bound, and an answer past that isn't
/// kept. An ordinary request's rows are bounded by
/// [`MAX_LOADED_ROWS_BYTES`], and their weight is charged to the request's
/// admission, for as long as the admission lasts. The plan of a merge or a
/// rebase's replay commit keeps the answers that it reads from the manifest
/// of the namespace that the commit goes into, bounded by the merge
/// allowance, and charges them to the commit's reservation of the
/// allowance. When the reservation has no room for them, the plan closes
/// the rows: it drops every answer, and the rows keep nothing more.
pub struct LoadedRows {
    inner: Mutex<Rows>,
}

/// The answers of [`LoadedRows`], and their bound.
#[derive(Clone)]
struct Rows {
    /// The most that the answers can weigh. Closed rows have a bound of
    /// zero, so they keep nothing.
    max_bytes: usize,
    answers: Option<ManifestAnswers>,
}

/// The answers found in the segments of one manifest, and their weight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ManifestAnswers {
    manifest: ManifestRef,
    /// The weight of the answers: this value's own size, each map's table
    /// for its capacity, as the other charged maps count it, and the heap
    /// that each key and answer own.
    bytes: usize,
    pub(super) inodes: HashMap<InodeId, Option<InodeRecord>>,
    pub(super) binds_for_parent_name: HashMap<ParentNameCacheKey, Vec<DirentryBindingRecord>>,
    pub(super) binds_for_child: HashMap<InodeId, Vec<DirentryBindingRecord>>,
    pub(super) tombstones_for_root: HashMap<InodeId, Option<SubtreeTombstoneRecord>>,
    pub(super) revisions: HashMap<InodeId, Option<RevisionRecord>>,
    pub(super) layout_heads: HashMap<ContentId, Option<LayoutHead>>,
}

/// Picks the answers of one lookup.
pub(super) type AnswersOf<K, V> = fn(&mut ManifestAnswers) -> &mut HashMap<K, V>;

impl Default for LoadedRows {
    fn default() -> Self {
        Self::with_max_bytes(MAX_LOADED_ROWS_BYTES)
    }
}

impl LoadedRows {
    /// Returns rows with no answers whose answers weigh at most
    /// `max_bytes`. An ordinary request's rows have the default bound,
    /// [`MAX_LOADED_ROWS_BYTES`], and the rows of a merge or a rebase's
    /// replay commit the merge allowance.
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            inner: Mutex::new(Rows {
                max_bytes,
                answers: None,
            }),
        }
    }

    /// Locks the answers. A panic leaves every answer complete, because one
    /// insert adds an answer whole, so a poisoned lock is taken as it is.
    fn lock(&self) -> MutexGuard<'_, Rows> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns the answer for `key` found in the segments of `manifest`, if
    /// these rows have one.
    pub(super) fn answer<K: Eq + Hash, V: Clone>(
        &self,
        manifest: &NamespaceManifestEnvelope,
        answers_of: AnswersOf<K, V>,
        key: &K,
    ) -> Option<V> {
        let mut rows = self.lock();
        let answers = rows
            .answers
            .as_mut()
            .filter(|answers| is_manifest(&answers.manifest, manifest))?;
        answers_of(answers).get(key).cloned()
    }

    /// Keeps `answer`, found for `key` in the segments of `manifest`, unless
    /// it would take the rows past their bound, counting the larger table
    /// that a full map grows to.
    pub(super) fn keep<K: Eq + Hash + HeapBytes, V: HeapBytes>(
        &self,
        manifest: &NamespaceManifestEnvelope,
        answers_of: AnswersOf<K, V>,
        key: K,
        answer: V,
    ) {
        let mut rows = self.lock();
        let max_bytes = rows.max_bytes;
        if rows.answers.is_none() {
            let empty = ManifestAnswers::new(manifest);
            if empty.bytes > max_bytes {
                return;
            }
            rows.answers = Some(empty);
        }
        let answers = rows.answers.as_mut().expect("the rows have answers");
        assert!(
            is_manifest(&answers.manifest, manifest),
            "a request's rows are loaded through one view of one manifest"
        );
        let entry_bytes = key.heap_bytes() + answer.heap_bytes();
        let bytes = answers.bytes;
        let map = answers_of(answers);
        let table_bytes = hash_map_table_bytes(map);
        let total = (bytes - table_bytes)
            .saturating_add(hash_map_table_bytes_with_room(map))
            .saturating_add(entry_bytes);
        if map.contains_key(&key) || total > max_bytes {
            return;
        }
        map.insert(key, answer);
        let grown_bytes = hash_map_table_bytes(map);
        answers.bytes = bytes - table_bytes + grown_bytes + entry_bytes;
    }

    /// Drops every answer, after a load panics or when the request's
    /// namespace or budget has no room for the rows.
    pub fn clear(&self) {
        self.lock().answers = None;
    }

    /// Drops every answer and keeps nothing more, when the reservation of a
    /// merge or a rebase's replay commit has no room for the rows.
    pub(crate) fn close(&self) {
        let mut rows = self.lock();
        rows.max_bytes = 0;
        rows.answers = None;
    }

    /// Moves the answers out into new rows with the same bound, and leaves
    /// these rows with no answers. The plan of a merge or a rebase's replay
    /// commit takes its rows for the commit after its last report.
    pub(crate) fn take(&self) -> Self {
        let mut rows = self.lock();
        Self {
            inner: Mutex::new(Rows {
                max_bytes: rows.max_bytes,
                answers: rows.answers.take(),
            }),
        }
    }

    /// Returns the weight of the answers that these rows keep. The request's
    /// admission is charged this weight.
    pub fn bytes(&self) -> usize {
        self.lock()
            .answers
            .as_ref()
            .map_or(0, |answers| answers.bytes)
    }
}

impl ManifestAnswers {
    fn new(manifest: &NamespaceManifestEnvelope) -> Self {
        Self {
            manifest: crate::manifest::publish::manifest_ref_for(manifest),
            bytes: size_of::<Self>() + manifest_ref_bytes(manifest),
            inodes: HashMap::new(),
            binds_for_parent_name: HashMap::new(),
            binds_for_child: HashMap::new(),
            tombstones_for_root: HashMap::new(),
            revisions: HashMap::new(),
            layout_heads: HashMap::new(),
        }
    }
}

/// Returns whether `manifest_ref` names `manifest`, without building the
/// manifest's reference.
fn is_manifest(manifest_ref: &ManifestRef, manifest: &NamespaceManifestEnvelope) -> bool {
    let payload = manifest.payload();
    manifest_ref.manifest_no == payload.manifest_no
        && manifest_ref.head_seq == payload.head_seq
        && manifest_ref.owner_namespace_id == payload.namespace_id
        && manifest_ref.payload_digest == *manifest.payload_digest()
}

fn manifest_ref_bytes(manifest: &NamespaceManifestEnvelope) -> usize {
    manifest.payload().namespace_id.heap_bytes() + manifest.payload_digest().heap_bytes()
}

impl HeapBytes for ParentNameCacheKey {
    fn heap_bytes(&self) -> usize {
        self.name_key.heap_bytes()
    }
}

/// A copy has the same answers.
impl Clone for LoadedRows {
    fn clone(&self) -> Self {
        Self {
            inner: Mutex::new(self.lock().clone()),
        }
    }
}

/// Two rows are equal when they have the same answers. Each lock is
/// released before the other is taken.
impl PartialEq for LoadedRows {
    fn eq(&self, other: &Self) -> bool {
        let answers = self.lock().answers.clone();
        answers == other.lock().answers
    }
}

impl Eq for LoadedRows {}

impl std::fmt::Debug for LoadedRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let rows = self.lock();
        let answers = rows.answers.as_ref();
        formatter
            .debug_struct("LoadedRows")
            .field(
                "manifest_no",
                &answers.map(|answers| answers.manifest.manifest_no),
            )
            .field("bytes", &answers.map_or(0, |answers| answers.bytes))
            .finish()
    }
}
