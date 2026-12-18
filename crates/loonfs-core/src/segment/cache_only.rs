//! A store that sends no request, for segments that read only what the
//! block cache has (see [`VerifiedMetadataSegments::cache_only`]).
//!
//! [`VerifiedMetadataSegments::cache_only`]: super::VerifiedMetadataSegments::cache_only

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use loonfs_objectstore::{
    AssemblySource, ByteRange, ByteStream, ListedObject, ObjectBody, ObjectMetadata, ObjectStore,
    ObjectStoreError, PutMode, Result,
};
use loonfs_types::{Checksum, ChecksumAlgorithm, EffectiveLimit, Page};

/// A store that refuses every request before it sends one.
///
/// A read through segments over this store finds the blocks, filters and
/// indexes that the block cache has, and fails where it would fetch one. The
/// store writes nothing, so its checksum algorithm is never used.
#[derive(Debug)]
pub(crate) struct CacheOnlyStore;

fn refused() -> ObjectStoreError {
    ObjectStoreError::Unsupported("a cache-only read sends no request")
}

#[async_trait]
impl ObjectStore for CacheOnlyStore {
    fn checksum_algorithm(&self) -> ChecksumAlgorithm {
        ChecksumAlgorithm::Crc32c
    }

    async fn head(&self, _key: &str) -> Result<Option<ObjectMetadata>> {
        Err(refused())
    }

    async fn get_with_metadata(&self, _key: &str) -> Result<Option<ObjectBody>> {
        Err(refused())
    }

    async fn get(&self, _key: &str, _range: Option<ByteRange>) -> Result<Option<Bytes>> {
        Err(refused())
    }

    async fn put(&self, _key: &str, _bytes: Bytes, _mode: PutMode) -> Result<ObjectMetadata> {
        Err(refused())
    }

    async fn put_streamed(&self, _key: &str, _body: ByteStream, _mode: PutMode) -> Result<u64> {
        Err(refused())
    }

    async fn delete(&self, _key: &str) -> Result<()> {
        Err(refused())
    }

    fn list_entries_from_stream(
        &self,
        _prefix: &str,
        _start_after: Option<&str>,
    ) -> BoxStream<'static, Result<ListedObject>> {
        stream::once(async { Err(refused()) }).boxed()
    }

    async fn assemble(
        &self,
        _key: &str,
        _sources: &[AssemblySource],
        _tail: Vec<Bytes>,
        _expected: &Checksum,
    ) -> Result<ObjectMetadata> {
        Err(refused())
    }

    async fn list_child_prefixes(
        &self,
        _prefix: &str,
        _start_after: Option<&str>,
        _limit: EffectiveLimit,
    ) -> Result<Page<String, String>> {
        Err(refused())
    }
}
