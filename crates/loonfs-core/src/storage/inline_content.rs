//! Content bytes that a commit includes, with their ordinary blob reference.

use bytes::Bytes;
use loonfs_types::{ChecksumAlgorithm, ContentId, ContentRef};

/// Keeps bytes with a reference built from them, so the two agree by construction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InlineContent {
    content_ref: ContentRef,
    bytes: Bytes,
}

impl InlineContent {
    /// Builds a value of `bytes` that a request's operations refer to by
    /// `content_id`.
    ///
    /// Each commit of the value assigns it a new content ID when the commit
    /// is planned, so each commit of the value starts a new chain.
    ///
    /// `algorithm` must be the store's checksum algorithm. A new commit of a value in any
    /// other algorithm is refused with `invalid_request` and writes nothing. A retry of a
    /// commit that already committed returns that commit.
    pub fn new(content_id: ContentId, bytes: Bytes, algorithm: ChecksumAlgorithm) -> Self {
        Self {
            content_ref: ContentRef::blob_v1(content_id, &bytes, algorithm),
            bytes,
        }
    }

    /// Returns the value with its reference's content ID replaced by
    /// `content_id`.
    pub(crate) fn with_content_id(mut self, content_id: ContentId) -> Self {
        self.content_ref.content_id = content_id;
        self
    }

    pub fn content_ref(&self) -> &ContentRef {
        &self.content_ref
    }

    pub fn bytes(&self) -> &Bytes {
        &self.bytes
    }
}
