//! A store that runs one read at a time, for tests that show a caller never
//! keeps a started read without polling it.

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use loonfs_objectstore::{ByteRange, ListedObject, ObjectBody, ObjectStore, ObjectStoreError};
use std::sync::Arc;
use tokio::sync::Semaphore;

/// The number of keys that one listing request returns, small enough that a
/// listing of a few dozen keys makes more than one request.
pub const KEYS_PER_PAGE: usize = 32;

/// Forwards every operation to `inner`, and runs each GET and each listing
/// request through one slot of a fair semaphore.
///
/// A listing makes one request for each page of [`KEYS_PER_PAGE`] keys. A
/// GET or a listing request keeps the slot from the moment it gets the slot
/// until it finishes or its caller drops it. When a request finishes, the
/// semaphore hands the slot to the request that has waited longest, whether
/// or not anything polls that request. So a caller that awaits one request
/// while a request that it started waits unpolled never finishes, the way a
/// provider request can wait behind a started request that keeps the store
/// client's credential refresh.
#[derive(Debug)]
pub struct OneReadAtATimeStore<S> {
    inner: S,
    slot: Arc<Semaphore>,
}

impl<S> OneReadAtATimeStore<S> {
    /// Runs the reads of `inner` one at a time.
    pub fn new(inner: S) -> Self {
        Self {
            inner,
            slot: Arc::new(Semaphore::new(1)),
        }
    }
}

/// Waits for the slot, keeps it across one wait, and returns it.
async fn take_slot(slot: &Semaphore) -> tokio::sync::SemaphorePermit<'_> {
    let permit = slot.acquire().await.expect("the slot is never closed");
    tokio::task::yield_now().await;
    permit
}

#[async_trait]
impl<S: ObjectStore> ObjectStore for OneReadAtATimeStore<S> {
    crate::delegate_object_store!(self => self.inner;
        head,
        checksum_algorithm,
        identity,
        create_multipart_upload,
        complete_multipart_upload,
        abort_multipart_upload,
        put,
        put_streamed,
        put_immutable_verified,
        put_if_absent_retried,
        assemble,
        delete,
        list_child_prefixes,
    );

    async fn get(
        &self,
        key: &str,
        range: Option<ByteRange>,
    ) -> Result<Option<Bytes>, ObjectStoreError> {
        let _slot = take_slot(&self.slot).await;
        self.inner.get(key, range).await
    }

    async fn get_with_metadata(&self, key: &str) -> Result<Option<ObjectBody>, ObjectStoreError> {
        let _slot = take_slot(&self.slot).await;
        self.inner.get_with_metadata(key).await
    }

    fn list_entries_from_stream(
        &self,
        prefix: &str,
        start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ListedObject, ObjectStoreError>> {
        let entries = self.inner.list_entries_from_stream(prefix, start_after);
        let slot = Arc::clone(&self.slot);
        Box::pin(
            stream::unfold(Some(entries), move |entries| {
                let slot = Arc::clone(&slot);
                async move {
                    let mut entries = entries?;
                    let page = {
                        let _slot = take_slot(&slot).await;
                        entries
                            .by_ref()
                            .take(KEYS_PER_PAGE)
                            .collect::<Vec<_>>()
                            .await
                    };
                    // A full page can have more keys after it, so the listing
                    // makes another request.
                    let rest = (page.len() == KEYS_PER_PAGE).then_some(entries);
                    (!page.is_empty()).then(|| (stream::iter(page), rest))
                }
            })
            .flatten(),
        )
    }
}
