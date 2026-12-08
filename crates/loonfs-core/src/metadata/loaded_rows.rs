//! [`LoadedRows`]: the answers that a request's lookups found in a
//! manifest's segments, kept with the request so that its plan doesn't read
//! the segments again.

use super::durable_cache::ParentNameCacheKey;
use super::{DirentryBindingRecord, InodeRecord, RevisionRecord, SubtreeTombstoneRecord};
use crate::heap_bytes::HeapBytes;
use crate::limits::MAX_LOADED_ROWS_BYTES;
use loonfs_types::format::control::ManifestRef;
use loonfs_types::format::manifest::NamespaceManifestEnvelope;
use loonfs_types::InodeId;
use std::collections::HashMap;
use std::hash::Hash;
use std::mem::size_of;
use std::sync::{Mutex, MutexGuard, PoisonError};

/// The answers that one request's lookups found in the segments of one
/// manifest, for the five lookups that resolution makes. An answer that
/// found no row is an answer too.
///
/// A request starts with no answers, so its rows match no manifest. The
/// caller's load fills them before the request is queued (see
/// [`crate::NamespaceEngine::load_commit_rows`]), and a lookup through a view
/// of the manifest that the rows have answers of uses the answer for its key
/// in place of reading the segments, and keeps the answer that it reads
/// otherwise. A manifest's segments never change, and a view at or above the
/// manifest's head finds every one of the manifest's rows of a key, so an
/// answer is the same for every such view of the manifest, whatever the
/// WAL tail and the commits above it contain. The view composes those on
/// top of the answer, as it composes them on top of the segments.
///
/// The rows keep the answers of the manifest that they last kept an answer
/// of. The writer's position only moves forward, so a plan never uses an
/// older manifest again, and an answer of a newer manifest drops the older
/// manifest's answers. The answers weigh at most [`MAX_LOADED_ROWS_BYTES`],
/// and an answer past that isn't kept.
#[derive(Default)]
pub struct LoadedRows {
    inner: Mutex<Option<ManifestAnswers>>,
}

/// The answers found in the segments of one manifest, and their weight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ManifestAnswers {
    manifest: ManifestRef,
    bytes: usize,
    pub(super) inodes: HashMap<InodeId, Option<InodeRecord>>,
    pub(super) binds_for_parent_name: HashMap<ParentNameCacheKey, Vec<DirentryBindingRecord>>,
    pub(super) binds_for_child: HashMap<InodeId, Vec<DirentryBindingRecord>>,
    pub(super) tombstones_for_root: HashMap<InodeId, Option<SubtreeTombstoneRecord>>,
    pub(super) revisions: HashMap<InodeId, Option<RevisionRecord>>,
}

/// Picks the answers of one lookup.
pub(super) type AnswersOf<K, V> = fn(&mut ManifestAnswers) -> &mut HashMap<K, V>;

impl LoadedRows {
    /// Locks the answers. A panic leaves every answer complete, because one
    /// insert adds an answer whole, so a poisoned lock is taken as it is.
    fn lock(&self) -> MutexGuard<'_, Option<ManifestAnswers>> {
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
        let mut inner = self.lock();
        let answers = inner
            .as_mut()
            .filter(|answers| is_manifest(&answers.manifest, manifest))?;
        answers_of(answers).get(key).cloned()
    }

    /// Keeps `answer`, found for `key` in the segments of `manifest`, unless
    /// it would take the rows past [`MAX_LOADED_ROWS_BYTES`]. The answers of
    /// another manifest are dropped first.
    pub(super) fn keep<K: Eq + Hash + HeapBytes, V: HeapBytes>(
        &self,
        manifest: &NamespaceManifestEnvelope,
        answers_of: AnswersOf<K, V>,
        key: K,
        answer: V,
    ) {
        let mut inner = self.lock();
        let answers = match &mut *inner {
            Some(answers) if is_manifest(&answers.manifest, manifest) => answers,
            other => other.insert(ManifestAnswers::new(manifest)),
        };
        let total = answers
            .bytes
            .saturating_add(size_of::<(K, V)>() + key.heap_bytes() + answer.heap_bytes());
        if total <= MAX_LOADED_ROWS_BYTES && answers_of(answers).insert(key, answer).is_none() {
            answers.bytes = total;
        }
    }

    /// Drops every answer, for a load that panicked.
    pub(crate) fn clear(&self) {
        *self.lock() = None;
    }

    /// Returns the weight of the answers that these rows keep.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.lock().as_ref().map_or(0, |answers| answers.bytes)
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
        let inner = self.lock().clone();
        inner == *other.lock()
    }
}

impl Eq for LoadedRows {}

impl std::fmt::Debug for LoadedRows {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inner = self.lock();
        let answers = inner.as_ref();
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
