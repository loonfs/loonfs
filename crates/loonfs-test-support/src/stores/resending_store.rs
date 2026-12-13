//! A store whose retried creates are sent again as a provider store's are.

use async_trait::async_trait;
use bytes::Bytes;
use loonfs_objectstore::{ObjectMetadata, ObjectStore, ObjectStoreError};

/// Forwards every operation to `inner`, except that a retried create runs
/// the provider store's retry loop around `inner`'s `put`.
#[derive(Debug)]
pub struct ResendingStore<S> {
    inner: S,
}

impl<S> ResendingStore<S> {
    /// Sends the retried creates of `inner` again.
    pub fn new(inner: S) -> Self {
        Self { inner }
    }

    /// Returns the wrapped store.
    pub fn inner(&self) -> &S {
        &self.inner
    }
}

#[async_trait]
impl<S: ObjectStore> ObjectStore for ResendingStore<S> {
    crate::delegate_object_store!(self => self.inner;
        head,
        checksum_algorithm,
        identity,
        create_multipart_upload,
        complete_multipart_upload,
        abort_multipart_upload,
        get_with_metadata,
        get,
        put,
        put_streamed,
        put_immutable_verified,
        assemble,
        delete,
        list_entries_from_stream,
        list_child_prefixes,
    );

    async fn put_if_absent_retried(
        &self,
        key: &str,
        bytes: Bytes,
    ) -> Result<ObjectMetadata, ObjectStoreError> {
        loonfs_objectstore::create_retried_through_put(&self.inner, key, bytes).await
    }
}
