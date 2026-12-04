//! The namespace listing: one page of namespace IDs from the store, with the
//! metadata of each active namespace and the ID of each deleted one.

use crate::pagers::NamespacesPager;
use crate::trace::{self, operation_span};
use crate::{
    Error, ErrorCode, ListNamespacesResponse, ListedNamespace, LoonFs, Mode, ReadOnly, Result,
};
use futures::{StreamExt as _, TryStreamExt as _};
use loonfs_core::CoreError;
use loonfs_objectstore::layout::{list_namespace_ids, NamespacePageCursor, NAMESPACES_PREFIX};
use loonfs_types::{EffectiveLimit, NamespacesPageCursor, PageRequest};

/// How many namespaces' metadata one page reads at once.
///
/// Each read takes a read permit from the runtime's execution budget as
/// well, so one page can't take every permit. The store listing before them
/// takes one permit too, and releases it before the reads start, so a
/// runtime with one permit still finishes a page.
const MAX_CONCURRENT_METADATA_READS: usize = 16;

impl<M: Mode> LoonFs<M> {
    /// Lists the store's namespaces in object-key order, which is namespace
    /// ID order except that an ID sorts after the longer IDs that extend it
    /// with `-` or `.`, with each active namespace's metadata as
    /// [`crate::Namespace::metadata`] returns it.
    ///
    /// A deleted namespace is listed as [`ListedNamespace::Deleted`], before
    /// and after its retirement, for as long as the store lists its ID. A
    /// namespace whose creation hasn't finished is left out, so a page can
    /// have fewer namespaces than its limit, even none, and still have a
    /// next cursor. So can a page of the store listing with no namespace in
    /// it. Each page lists one page of namespace IDs from the store and
    /// reads each listed namespace's metadata,
    /// [`MAX_CONCURRENT_METADATA_READS`] at a time. Without a page limit, a
    /// page lists [`DEFAULT_NAMESPACE_PAGE_LIMIT`] IDs.
    ///
    /// [`DEFAULT_NAMESPACE_PAGE_LIMIT`]: crate::DEFAULT_NAMESPACE_PAGE_LIMIT
    pub fn list_namespaces(&self) -> NamespacesPager {
        loonfs_types::Pager::with_state(self.read_only(), |runtime, request| async move {
            runtime
                .namespaces_page(crate::pagers::decode_page_request(request)?)
                .await
        })
        .page_limit(EffectiveLimit::NAMESPACE_DEFAULT)
    }
}

impl LoonFs<ReadOnly> {
    async fn namespaces_page(
        &self,
        request: PageRequest<NamespacesPageCursor>,
    ) -> Result<ListNamespacesResponse> {
        trace::in_operation(operation_span!(self.core, "list_namespaces"), async {
            let start_after = request
                .cursor
                .map(|cursor| {
                    NamespacePageCursor::from_key(cursor.last_key).ok_or_else(|| {
                        CoreError::InvalidCursor(
                            "the cursor's position is outside the namespace listing".to_owned(),
                        )
                    })
                })
                .transpose()?;
            let page = {
                let _permit = self.core.read_permit().await;
                list_namespace_ids(&*self.object_store(), start_after.as_ref(), request.limit)
                    .await
                    .map_err(|error| Error::from(CoreError::store(NAMESPACES_PREFIX, &error)))?
            };
            let next_cursor = page.next_cursor.map(|cursor| NamespacesPageCursor {
                last_key: cursor.into_key(),
            });
            let next_cursor = crate::pagers::encode_next_cursor(next_cursor.as_ref())?;
            let namespaces = futures::stream::iter(page.namespace_ids)
                .map(|namespace_id| async move {
                    match self.namespace(&namespace_id).metadata().await {
                        Ok(metadata) => Ok(Some(ListedNamespace::Active(metadata))),
                        Err(error) if error.code() == ErrorCode::NamespaceDeleted => {
                            Ok(Some(ListedNamespace::Deleted { namespace_id }))
                        }
                        Err(error) if error.code() == ErrorCode::NamespaceNotFound => Ok(None),
                        Err(error) => Err(error),
                    }
                })
                .buffered(MAX_CONCURRENT_METADATA_READS)
                .try_filter_map(|namespace| async move { Ok(namespace) })
                .try_collect::<Vec<_>>()
                .await?;
            Ok(ListNamespacesResponse {
                namespaces,
                next_cursor,
            })
        })
        .await
    }
}
