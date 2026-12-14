//! A store that publishes a newer manifest of a namespace before selected
//! operations, as another process does when it publishes manifests while a
//! discovery reads the WAL tail.

use super::{
    Intercept, InterceptStore, Interceptor, KeyPredicate, OperationContext, OperationSelector,
};
use async_trait::async_trait;
use bytes::Bytes;
use loonfs_objectstore::keys::{metadata_manifest_object, metadata_manifest_prefix};
use loonfs_objectstore::layout::manifest_no_of;
use loonfs_objectstore::{ObjectStore, ObjectStoreExtension};
use loonfs_types::format::manifest::{
    decode_namespace_manifest_json, encode_namespace_manifest_json, NamespaceManifestPayload,
};
use loonfs_types::{NamespaceId, PublicationId};
use std::fmt;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

type Predicate = dyn for<'a> Fn(&OperationContext<'a>) -> bool + Send + Sync;

/// Publishes the next manifest of a namespace before each selected operation
/// while armed (see [`NewerManifestStore`]).
pub struct NewerManifestInterceptor {
    /// The store without this interceptor, which the publications write to.
    rival: Arc<dyn ObjectStore>,
    namespace_id: NamespaceId,
    /// Whether an operation is selected.
    selects: Arc<Predicate>,
    /// How many more selected operations get a publication first.
    remaining: AtomicUsize,
    /// Stays locked across each publication's requests, because a WAL read
    /// sends GETs concurrently, and two publications at once would put the
    /// same manifest number.
    publishing: tokio::sync::Mutex<()>,
    published: AtomicUsize,
}

impl fmt::Debug for NewerManifestInterceptor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NewerManifestInterceptor")
            .field("namespace_id", &self.namespace_id)
            .field("remaining", &self.remaining)
            .field("published", &self.published)
            .finish_non_exhaustive()
    }
}

/// A store that publishes the next manifest of a namespace before each
/// selected operation, once a test arms it.
///
/// Each manifest is a copy of the newest one with the next manifest number
/// and a new publication ID (see [`publish_next_manifest`]), so it folds no
/// WAL object, like the manifest of a compaction unit or of a retention
/// window change. The store selects operations with a key predicate and an
/// operation selector, or with an operation predicate.
pub type NewerManifestStore<S> = InterceptStore<S, NewerManifestInterceptor>;

impl<S> InterceptStore<S, NewerManifestInterceptor> {
    /// Wraps `inner`, and publishes through `rival`, a store of the same
    /// objects that this wrapper doesn't intercept.
    pub fn new(
        inner: S,
        rival: Arc<dyn ObjectStore>,
        namespace_id: NamespaceId,
        keys: KeyPredicate,
        operation: OperationSelector,
    ) -> Self {
        Self::matching(inner, rival, namespace_id, move |context| {
            keys.matches(context.key()) && operation.matches(context.kind())
        })
    }

    /// Wraps `inner` as [`Self::new`] does, and selects operations with an
    /// arbitrary operation predicate.
    pub fn matching(
        inner: S,
        rival: Arc<dyn ObjectStore>,
        namespace_id: NamespaceId,
        selects: impl for<'a> Fn(&OperationContext<'a>) -> bool + Send + Sync + 'static,
    ) -> Self {
        Self::with_interceptor(
            inner,
            NewerManifestInterceptor {
                rival,
                namespace_id,
                selects: Arc::new(selects),
                remaining: AtomicUsize::new(0),
                publishing: tokio::sync::Mutex::new(()),
                published: AtomicUsize::new(0),
            },
        )
    }

    /// Starts publishing before each selected operation.
    pub fn arm(&self) {
        self.arm_for(usize::MAX);
    }

    /// Starts publishing before each of the next `count` selected
    /// operations, and then stops.
    pub fn arm_for(&self, count: usize) {
        self.interceptor().remaining.store(count, Ordering::SeqCst);
    }

    /// Returns how many manifests the wrapper has published.
    pub fn published(&self) -> usize {
        self.interceptor().published.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Interceptor for NewerManifestInterceptor {
    type Guard = ();

    async fn before(&self, context: &OperationContext<'_>) -> (Intercept, ()) {
        if (self.selects)(context)
            && self
                .remaining
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            let _publishing = self.publishing.lock().await;
            publish_next_manifest(self.rival.as_ref(), &self.namespace_id, |_| {}).await;
            self.published.fetch_add(1, Ordering::SeqCst);
        }
        (Intercept::Continue, ())
    }
}

/// Publishes the manifest after the namespace's newest manifest in `store`,
/// and returns the published payload.
///
/// The published manifest is a copy of the newest one with the next manifest
/// number and a new publication ID, which `change` then edits. The call
/// stands in for another process's publication in a test, so it panics when
/// the namespace has no manifest or when the put finds the number taken.
pub async fn publish_next_manifest<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    change: impl FnOnce(&mut NamespaceManifestPayload),
) -> NamespaceManifestPayload {
    let newest = store
        .list_prefix(&metadata_manifest_prefix(namespace_id))
        .await
        .expect("list the namespace's manifests")
        .iter()
        .filter_map(|key| manifest_no_of(key))
        .max()
        .expect("the namespace has a manifest");
    let bytes = store
        .get(&metadata_manifest_object(namespace_id, &newest), None)
        .await
        .expect("get the newest manifest")
        .expect("the listed manifest exists");
    let mut payload = decode_namespace_manifest_json(&bytes)
        .expect("decode the newest manifest")
        .payload()
        .clone();
    payload.manifest_no = newest.successor().expect("a next manifest number");
    payload.publication_id = PublicationId::generate();
    change(&mut payload);
    let key = metadata_manifest_object(namespace_id, &payload.manifest_no);
    let encoded = encode_namespace_manifest_json(payload.clone())
        .expect("encode the next manifest")
        .into_bytes();
    store
        .put_if_absent(&key, Bytes::from(encoded))
        .await
        .expect("publish the next manifest");
    payload
}
