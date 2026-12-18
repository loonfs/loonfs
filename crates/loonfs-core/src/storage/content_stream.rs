//! The verified streaming read of a content object, whole or in a range.

use crate::cache::MetadataSegmentCache;
use crate::error::{CoreError, Result};
use crate::namespace::store::NamespaceStore;
use crate::segment::{KeptBy, SegmentKeeper};
use crate::storage::content::{describe_checksum, DurableContentValidationError};
use crate::storage::content_location::{object_checksum_for_reference, ContentLocation};
use bytes::Bytes;
use loonfs_objectstore::ObjectStore;
use loonfs_types::options::ReadRange;
use loonfs_types::{ContentRef, ContentVerifier, ManifestNo, PathEntry};
use std::num::NonZeroU64;

/// The bytes of a file that a [`FileContentStream`] returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamRange {
    /// The file from `start_offset` to its end. The stream verifies the whole
    /// file's size and checksum when it ends. A nonzero `start_offset`
    /// resumes an interrupted read, so the caller must first pass the bytes
    /// below `start_offset` to [`FileContentStream::fold_resumed_prefix`].
    Whole { start_offset: u64 },
    /// One byte range of the file. The stream doesn't verify the bytes,
    /// because the file's checksum covers the whole file.
    Range(ReadRange),
}

impl Default for StreamRange {
    fn default() -> Self {
        Self::Whole { start_offset: 0 }
    }
}

impl StreamRange {
    /// Returns an error if a file of `size_bytes` can't satisfy this range.
    ///
    /// Callers run this check before they read any content.
    pub(crate) fn ensure_within(self, size_bytes: u64) -> Result<()> {
        match self {
            Self::Whole { start_offset } if start_offset > size_bytes => {
                Err(CoreError::ResumeOffsetOutOfRange {
                    start_offset,
                    size_bytes,
                })
            }
            Self::Whole { .. } => Ok(()),
            Self::Range(range) => {
                range
                    .end_offset(size_bytes)
                    .map(drop)
                    .ok_or(CoreError::RangeNotSatisfiable {
                        start_offset: range.start_offset,
                        size_bytes,
                    })
            }
        }
    }
}

/// How a [`FileContentStream`] checks the bytes it returns.
enum StreamCheck {
    /// The stream reads to the end of the file and verifies the whole file.
    Whole(ContentVerifier),
    /// The stream reads a range up to `end_offset`, the offset after its last
    /// byte, and it checks the length of each store read but not the file's
    /// checksum.
    Range { end_offset: u64 },
}

/// Reads file content in fixed-size chunks, and verifies its size and
/// checksum unless the read returns a range of the file.
///
/// Verification completes when [`Self::next_chunk`] returns `None`. A caller
/// that stops earlier has not verified the complete object.
pub struct FileContentStream<S> {
    /// The components of the stream's namespace, as the read that opened the
    /// stream has them.
    namespace: NamespaceStore<S>,
    entry: Option<PathEntry>,
    location: ContentLocation,
    content_ref: ContentRef,
    chunk_bytes: NonZeroU64,
    /// Offset of the first byte the stream returns.
    start_offset: u64,
    /// Start offset of the next ranged read.
    next_offset: u64,
    check: StreamCheck,
    /// A whole reference read in one chunk, kept until the stream verifies
    /// it so that the namespace's object cache can keep the verified bytes.
    unverified_object: Option<Bytes>,
    /// The keeper of the manifest whose layout the stream reads, which the
    /// stream checks when it finds a content object missing.
    kept_by: KeptBy,
    /// The number of that manifest.
    manifest_no: ManifestNo,
}

impl<S: ObjectStore> FileContentStream<S> {
    /// Opens a stream over `range` of the content, which the caller has
    /// checked with [`StreamRange::ensure_within`]. `location` comes from the
    /// layout of manifest `manifest_no`, which `kept_by` keeps.
    #[allow(
        clippy::too_many_arguments,
        reason = "each argument is a part of the stream that only its opener has"
    )]
    pub(crate) async fn open(
        namespace: NamespaceStore<S>,
        location: ContentLocation,
        entry: Option<PathEntry>,
        content_ref: ContentRef,
        chunk_bytes: NonZeroU64,
        range: StreamRange,
        kept_by: KeptBy,
        manifest_no: ManifestNo,
    ) -> std::result::Result<Self, DurableContentValidationError> {
        let (start_offset, check) = match range {
            StreamRange::Whole { start_offset } => (
                start_offset,
                StreamCheck::Whole(ContentVerifier::new(&content_ref, start_offset)),
            ),
            StreamRange::Range(range) => {
                let end_offset = range
                    .end_offset(content_ref.size_bytes)
                    .expect("the caller checks that a range starts inside the content");
                (range.start_offset, StreamCheck::Range { end_offset })
            }
        };
        Ok(Self {
            namespace,
            entry,
            location,
            content_ref,
            chunk_bytes,
            start_offset,
            next_offset: start_offset,
            check,
            unverified_object: None,
            kept_by,
            manifest_no,
        })
    }

    /// Adds already-downloaded prefix bytes to a resumed read's checksum.
    ///
    /// Bytes must be supplied in order before fetching new chunks. A prefix
    /// that runs past the start offset, or that arrives after the stream has
    /// fetched content or reached its end, is refused with an
    /// `invalid_request` error, and so is a prefix for a ranged read.
    /// Incorrect bytes cause checksum verification to fail at the end of the
    /// stream.
    pub fn fold_resumed_prefix(&mut self, bytes: &[u8]) -> Result<()> {
        match &mut self.check {
            StreamCheck::Whole(verifier) => Ok(verifier.fold_resumed_prefix(bytes)?),
            StreamCheck::Range { .. } => Err(CoreError::PrefixForRangedRead),
        }
    }

    /// The authoritative metadata entry for a path read. Inode-only reads
    /// have no path entry, including when the file has been deleted.
    pub fn entry(&self) -> Option<&PathEntry> {
        self.entry.as_ref()
    }

    /// The immutable content claim this stream verifies.
    pub fn content_ref(&self) -> &ContentRef {
        &self.content_ref
    }

    /// Complete length of the content this stream reads.
    pub fn size_bytes(&self) -> u64 {
        self.content_ref.size_bytes
    }

    /// Returns the offset of the first byte that this stream returns and the
    /// offset after its last byte.
    pub fn offsets(&self) -> std::ops::Range<u64> {
        self.start_offset..self.end_offset()
    }

    fn end_offset(&self) -> u64 {
        match self.check {
            StreamCheck::Whole(_) => self.content_ref.size_bytes,
            StreamCheck::Range { end_offset } => end_offset,
        }
    }

    /// Fetches the next chunk, or reports the end of the read.
    ///
    /// For a read of the whole file, `Ok(None)` is returned only after the
    /// folded digest and the byte count agree with the reference, and a
    /// mismatch fails this call instead. Chunks arrive in order from wherever
    /// the stream started, and every one but the last is exactly the chunk
    /// size this stream was opened with.
    ///
    /// A resumed stream must receive its complete prefix before this method is
    /// called.
    ///
    /// A content object missing from the store returns `manifest_replaced`
    /// when a newer manifest replaced the manifest whose layout the stream
    /// reads, and the caller opens a new stream through a strong read, which
    /// reads the current manifest. While that manifest is kept, the missing
    /// object returns `namespace_corrupt` (see
    /// [`SegmentKeeper::content_error`]).
    ///
    /// The check that tells the two apart loads the current manifest inside
    /// this call, through a segment cache of its own, so it joins no load of
    /// metadata that another read shares, even if the caller stops polling
    /// this call. The stream keeps no request or load between calls.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>>
    where
        S: Clone,
    {
        if let StreamCheck::Whole(verifier) = &self.check {
            verifier
                .ensure_resumed_prefix_complete()
                .map_err(|incomplete| CoreError::ResumePrefixIncomplete {
                    start_offset: incomplete.start_offset,
                    folded: incomplete.prefix_bytes,
                })?;
        }
        match self.next_verified_chunk().await {
            Ok(chunk) => Ok(chunk),
            Err(missing @ DurableContentValidationError::MissingContentObject { .. }) => {
                let checks = NamespaceStore {
                    segment_cache: std::sync::Arc::new(MetadataSegmentCache::unshared(0)),
                    ..self.namespace.clone()
                };
                Err(SegmentKeeper::new(checks, self.kept_by.clone())
                    .content_error(self.manifest_no, missing)
                    .await)
            }
            Err(error) => Err(error.into()),
        }
    }

    pub(super) async fn next_verified_chunk(
        &mut self,
    ) -> std::result::Result<Option<Bytes>, DurableContentValidationError> {
        let end_offset = self.end_offset();
        if self.next_offset == end_offset {
            if let StreamCheck::Range { .. } = self.check {
                return Ok(None);
            }
            self.completion()?;
            if let Some((object_key, bytes)) = self
                .location
                .single_object_key()
                .zip(self.unverified_object.take())
            {
                self.namespace
                    .object_cache
                    .insert_content(object_key, &bytes);
            }
            return Ok(None);
        }
        let end_exclusive = self
            .next_offset
            .saturating_add(self.chunk_bytes.get())
            .min(end_offset);
        let (bytes, object_checksum) = self
            .location
            .read_range(
                &self.namespace.store,
                Some(&self.namespace.object_cache),
                self.next_offset,
                end_exclusive,
            )
            .await?;
        // A range ending past the object is truncated, so a short response is
        // an object that ended earlier than its reference says it does.
        if bytes.len() as u64 != end_exclusive - self.next_offset {
            return Err(DurableContentValidationError::ContentLengthMismatch {
                object_key: self.location.object_key().to_owned(),
                expected: self.content_ref.size_bytes,
                actual: self.next_offset + bytes.len() as u64,
            });
        }
        if let StreamCheck::Whole(verifier) = &mut self.check {
            let whole_content =
                self.next_offset == 0 && end_exclusive == self.content_ref.size_bytes;
            // A chunk that is the whole file and one whole object was hashed
            // by its object check, so the verifier takes that checksum.
            match object_checksum_for_reference(object_checksum, &self.content_ref)
                .filter(|_| whole_content)
            {
                Some(checksum) => verifier.update_whole(checksum, bytes.len() as u64),
                None => verifier.update(&bytes).expect(
                    "a chunk below the content size arrives before `completion` finishes the verifier",
                ),
            }
            if whole_content {
                self.unverified_object = Some(bytes.clone());
            }
        }
        self.next_offset += bytes.len() as u64;
        Ok(Some(bytes))
    }

    /// The verdict on the complete object: computed the first time the end is
    /// reached, and repeated on every later ask.
    fn completion(&mut self) -> std::result::Result<(), DurableContentValidationError> {
        let StreamCheck::Whole(verifier) = &mut self.check else {
            return Ok(());
        };
        let mismatch = match verifier.finish() {
            Ok(()) => return Ok(()),
            Err(mismatch) => mismatch,
        };
        let object_key = self.location.object_key().to_owned();
        if mismatch.actual_bytes != mismatch.expected_bytes {
            return Err(DurableContentValidationError::ContentLengthMismatch {
                object_key,
                expected: mismatch.expected_bytes,
                actual: mismatch.actual_bytes,
            });
        }
        Err(DurableContentValidationError::ContentChecksumMismatch {
            object_key,
            expected: describe_checksum(&mismatch.expected),
            actual: describe_checksum(&mismatch.actual),
        })
    }
}

impl<S> std::fmt::Debug for FileContentStream<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileContentStream")
            .field("object_key", &self.location.object_key())
            .field("size_bytes", &self.content_ref.size_bytes)
            .field("next_offset", &self.next_offset)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::super::content::tests::{pool_id, put_content_object, test_store};
    use super::*;

    use loonfs_objectstore::keys::content_blob;

    use loonfs_objectstore::ObjectStore;
    use loonfs_test_support::ids::content_ref;
    use loonfs_test_support::stores::{KeyPredicate, OperationSelector, RecordingStore};
    use loonfs_types::{Checksum, ContentId, ContentRef, ContentRefKind, PathEntry};
    use std::assert_matches;

    /// Chunk size the streaming tests read in, small enough that a
    /// many-chunk object is a few kilobytes rather than tens of megabytes.
    const TEST_CHUNK_BYTES: usize = 1024;

    fn test_chunk_bytes() -> NonZeroU64 {
        NonZeroU64::new(TEST_CHUNK_BYTES as u64).expect("non-zero test chunk size")
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..251_u8).cycle().take(len).collect()
    }

    fn test_entry() -> PathEntry {
        PathEntry {
            namespace_id: loonfs_types::NamespaceId::parse("demo").expect("namespace id"),
            path: loonfs_types::AbsolutePath::parse("/file.bin").expect("absolute path"),
            inode_id: loonfs_types::ROOT_INODE_ID,
            created_by: loonfs_types::ActorId::loonfs(),
            created_at_ms: 1,
            kind: loonfs_types::PathEntryKind::File {
                revision_no: loonfs_types::RevisionNo(1),
                size_bytes: 0,
                content_ref: Some(ContentRef::blob_v1(
                    loonfs_types::ContentId::generate(),
                    b"",
                    loonfs_types::ChecksumAlgorithm::Crc64nvme,
                )),
                revision_committed_by: loonfs_types::ActorId::loonfs(),
                revision_committed_at_ms: 1,
            },
            head_seq: loonfs_types::CommitSeq(1),
            parent_inode_id: None,
            display_name: None,
            binding_version: None,
            attributes: None,
        }
    }

    async fn open_stream<S: ObjectStore>(
        store: S,
        content_ref: &ContentRef,
    ) -> std::result::Result<FileContentStream<S>, DurableContentValidationError> {
        open_stream_at(store, content_ref, 0).await
    }

    async fn open_stream_at<S: ObjectStore>(
        store: S,
        content_ref: &ContentRef,
        start_offset: u64,
    ) -> std::result::Result<FileContentStream<S>, DurableContentValidationError> {
        open_stream_over(store, content_ref, StreamRange::Whole { start_offset }).await
    }

    async fn open_stream_over<S: ObjectStore>(
        store: S,
        content_ref: &ContentRef,
        range: StreamRange,
    ) -> std::result::Result<FileContentStream<S>, DurableContentValidationError> {
        range
            .ensure_within(content_ref.size_bytes)
            .expect("the test opens a range inside the content");
        FileContentStream::open(
            crate::test_support::namespace_store(store, &test_entry().namespace_id),
            super::ContentLocation::whole(&pool_id(), content_ref),
            Some(test_entry()),
            content_ref.clone(),
            test_chunk_bytes(),
            range,
            KeptBy::Current,
            ManifestNo(1),
        )
        .await
    }

    fn stream_range(start_offset: u64, length: u64) -> StreamRange {
        StreamRange::Range(ReadRange {
            start_offset,
            length: NonZeroU64::new(length),
        })
    }

    #[tokio::test]
    async fn a_ranged_read_fetches_only_its_range_one_chunk_at_a_time() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let bytes = payload(3 * TEST_CHUNK_BYTES + 7);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;
        let key = content_blob(&pool_id(), &content_ref.content_id);
        let start = TEST_CHUNK_BYTES / 2;
        let end = start + TEST_CHUNK_BYTES + 10;

        store.reset();
        let mut stream = open_stream_over(
            &store,
            &content_ref,
            stream_range(start as u64, (end - start) as u64),
        )
        .await
        .expect("open stream");
        assert_eq!(stream.offsets(), start as u64..end as u64);
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            chunks.push(chunk);
        }

        assert_eq!(chunks.concat(), bytes[start..end]);
        assert_eq!(
            store.take_gets(),
            [
                (
                    key.clone(),
                    Some((start as u64, (start + TEST_CHUNK_BYTES) as u64))
                ),
                (key, Some(((start + TEST_CHUNK_BYTES) as u64, end as u64))),
            ],
            "each ranged read stays inside the requested range"
        );
    }

    #[tokio::test]
    async fn a_ranged_read_stops_at_the_end_and_skips_verification() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(TEST_CHUNK_BYTES + 3);
        let expected = content_ref(&bytes);
        // Same ID and length, different bytes. A whole read would fail its
        // checksum check, but a ranged read doesn't check the checksum.
        let mut planted = bytes.clone();
        planted[0] ^= 0xff;
        let planted_ref = ContentRef::blob_v1(
            expected.content_id.clone(),
            &planted,
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        put_content_object(&store, &planted_ref, &planted).await;

        let mut stream = open_stream_over(&store, &expected, stream_range(10, u64::MAX))
            .await
            .expect("open stream");
        assert_eq!(stream.offsets(), 10..bytes.len() as u64);
        let err = stream
            .fold_resumed_prefix(&bytes[..10])
            .expect_err("a ranged read takes no prefix");
        assert_matches!(err, CoreError::PrefixForRangedRead);
        let mut fetched = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            fetched.extend_from_slice(&chunk);
        }
        assert_eq!(fetched, planted[10..]);
        assert!(stream.next_chunk().await.expect("end").is_none());
    }

    #[test]
    fn a_stream_range_outside_the_content_is_refused_before_any_read() {
        assert_matches!(
            stream_range(8, 1).ensure_within(8),
            Err(CoreError::RangeNotSatisfiable {
                start_offset: 8,
                size_bytes: 8
            })
        );
        assert_matches!(
            stream_range(0, 1).ensure_within(0),
            Err(CoreError::RangeNotSatisfiable {
                start_offset: 0,
                size_bytes: 0
            })
        );
        assert_matches!(stream_range(7, 100).ensure_within(8), Ok(()));
        assert_matches!(
            StreamRange::Whole { start_offset: 9 }.ensure_within(8),
            Err(CoreError::ResumeOffsetOutOfRange { .. })
        );
        assert_matches!(
            StreamRange::Whole { start_offset: 8 }.ensure_within(8),
            Ok(())
        );
    }

    #[tokio::test]
    async fn a_streamed_read_returns_the_object_one_chunk_at_a_time() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(3 * TEST_CHUNK_BYTES + 7);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        let mut chunks = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            chunks.push(chunk);
        }

        assert_eq!(chunks.len(), 4, "three full chunks and the remainder");
        for chunk in &chunks[..3] {
            assert_eq!(chunk.len(), TEST_CHUNK_BYTES);
        }
        assert_eq!(chunks[3].len(), 7);
        assert_eq!(chunks.concat(), bytes, "the object arrives byte-identical");
    }

    #[tokio::test]
    async fn a_finished_stream_repeats_its_verdict() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(TEST_CHUNK_BYTES + 3);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        while stream.next_chunk().await.expect("chunk").is_some() {}
        assert!(stream.next_chunk().await.expect("verified end").is_none());
        assert!(stream.next_chunk().await.expect("verified end").is_none());
    }

    #[tokio::test]
    async fn a_resumed_read_fetches_only_the_rest_and_verifies_all_of_it() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let bytes = payload(3 * TEST_CHUNK_BYTES);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;

        let held = 2 * TEST_CHUNK_BYTES;
        store.reset();
        let mut stream = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        stream
            .fold_resumed_prefix(&bytes[..held])
            .expect("fold the held prefix");
        let mut fetched = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            fetched.extend_from_slice(&chunk);
        }
        assert_eq!(
            fetched,
            bytes[held..],
            "a resumed read hands back only what it fetched"
        );
        assert_eq!(
            store.count(OperationSelector::Read),
            1,
            "one chunk was left to fetch, so one ranged read happened"
        );
    }

    #[tokio::test]
    async fn a_resumed_read_holds_the_prefix_to_the_same_verdict() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;
        let held = TEST_CHUNK_BYTES;

        store.reset();
        let mut unfed = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        let err = unfed.next_chunk().await.expect_err("prefix still owed");
        assert_matches!(
            err,
            CoreError::ResumePrefixIncomplete {
                start_offset,
                folded: 0
            } if start_offset == held as u64,
            "unexpected error: {err}"
        );
        assert_eq!(
            store.count(OperationSelector::Read),
            0,
            "nothing is fetched until the stream has what it skipped"
        );

        let mut wrong = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        wrong
            .fold_resumed_prefix(&vec![0u8; held])
            .expect("a prefix of the right length is accepted");
        let verdict = loop {
            match wrong.next_chunk().await {
                Ok(Some(_)) => continue,
                // A verified end is the only thing that reports `None`, so
                // this arm would mean bad bytes had been accepted.
                // This is the failure this test exists to catch.
                Ok(None) => panic!("a prefix that is not the object's verified"),
                Err(error) => break error,
            }
        };
        assert_matches!(
            verdict,
            CoreError::DurableContent(
                DurableContentValidationError::ContentChecksumMismatch { .. }
            ),
            "a prefix that is not the object's fails the whole read: {verdict}"
        );
    }

    #[tokio::test]
    async fn a_resumed_prefix_may_be_folded_in_pieces() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;
        let held = TEST_CHUNK_BYTES;

        let mut stream = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        for piece in bytes[..held].chunks(64) {
            stream.fold_resumed_prefix(piece).expect("fold a piece");
        }
        let mut fetched = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            fetched.extend_from_slice(&chunk);
        }
        assert_eq!(fetched, bytes[held..]);
    }

    #[tokio::test]
    async fn a_prefix_past_the_start_offset_is_refused() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;
        let held = TEST_CHUNK_BYTES;

        store.reset();
        let mut stream = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        // Shorter than the content, but one byte past where the read resumes.
        let overlong = &bytes[..held + 1];
        let err = stream
            .fold_resumed_prefix(overlong)
            .expect_err("a prefix past the start offset");
        assert_eq!(err.code(), loonfs_types::ErrorCode::InvalidRequest);
        assert_matches!(
            err,
            CoreError::ResumedPrefix(loonfs_types::ResumedPrefixError::PastStartOffset {
                prefix_bytes,
                start_offset,
            }) if prefix_bytes == overlong.len() as u64 && start_offset == held as u64,
            "unexpected error: {err}"
        );
        assert_eq!(
            store.count(OperationSelector::Read),
            0,
            "nothing was fetched"
        );
    }

    #[tokio::test]
    async fn a_prefix_offered_after_a_fetch_is_refused() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        stream.next_chunk().await.expect("chunk").expect("a chunk");
        let err = stream
            .fold_resumed_prefix(&bytes[..8])
            .expect_err("a prefix after a fetch");
        assert_matches!(
            err,
            CoreError::ResumedPrefix(loonfs_types::ResumedPrefixError::AfterFetch),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn a_prefix_offered_after_the_end_is_refused() {
        let (_temp_dir, store) = test_store();
        // Empty content reaches its verdict without fetching, which leaves
        // only the finished-stream guard between this fold and the digest.
        let content_ref = content_ref(b"");
        put_content_object(&store, &content_ref, b"").await;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        assert!(stream.next_chunk().await.expect("verified end").is_none());
        let err = stream
            .fold_resumed_prefix(b"")
            .expect_err("a prefix after the end");
        assert_matches!(
            err,
            CoreError::ResumedPrefix(loonfs_types::ResumedPrefixError::AfterEnd),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn a_streamed_read_of_an_empty_object_verifies_without_fetching() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let content_ref = content_ref(b"");
        put_content_object(&store, &content_ref, b"").await;

        store.reset();
        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        assert!(stream.next_chunk().await.expect("verified end").is_none());
        assert_eq!(
            store.count(OperationSelector::Read),
            0,
            "an empty object needs no ranged read"
        );
    }

    #[tokio::test]
    async fn a_streamed_read_verifies_a_reference_whose_only_evidence_is_a_crc32c() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(2 * TEST_CHUNK_BYTES + 5);
        let content_ref = ContentRef {
            kind: ContentRefKind::BlobV1,
            content_id: ContentId::generate(),
            size_bytes: bytes.len() as u64,
            checksum: Checksum::crc32c(&bytes),
        };
        put_content_object(&store, &content_ref, &bytes).await;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        let mut fetched = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            fetched.extend_from_slice(&chunk);
        }
        assert_eq!(fetched, bytes);

        let (_temp_dir, store) = test_store();
        let planted = ContentRef {
            checksum: Checksum::crc32c(&payload(bytes.len() + 1)),
            ..content_ref
        };
        put_content_object(&store, &planted, &bytes).await;
        let mut stream = open_stream(&store, &planted).await.expect("open stream");
        let verdict = loop {
            match stream.next_chunk().await {
                Ok(Some(_)) => continue,
                // This is the failure this test exists to catch.
                Ok(None) => panic!("an object that is not the reference's verified"),
                Err(error) => break error,
            }
        };
        assert_matches!(
            verdict,
            CoreError::DurableContent(
                DurableContentValidationError::ContentChecksumMismatch { .. }
            ),
            "unexpected verdict: {verdict}"
        );
    }

    #[tokio::test]
    async fn a_resumed_crc32c_read_folds_the_prefix_into_the_same_verdict() {
        let (_temp_dir, inner) = test_store();
        let store = RecordingStore::new(inner, KeyPredicate::content_blob());
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let content_ref = ContentRef {
            kind: ContentRefKind::BlobV1,
            content_id: ContentId::generate(),
            size_bytes: bytes.len() as u64,
            checksum: Checksum::crc32c(&bytes),
        };
        put_content_object(&store, &content_ref, &bytes).await;
        let held = TEST_CHUNK_BYTES;

        store.reset();
        let mut stream = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        stream
            .fold_resumed_prefix(&bytes[..held])
            .expect("fold the held prefix");
        let mut fetched = Vec::new();
        while let Some(chunk) = stream.next_chunk().await.expect("chunk") {
            fetched.extend_from_slice(&chunk);
        }
        assert_eq!(fetched, bytes[held..]);
        assert_eq!(
            store.count(OperationSelector::Read),
            1,
            "one chunk was left to fetch, so one ranged read happened"
        );

        // The prefix is part of the verdict here too: wrong bytes below the
        // resume point fail the whole read.
        let mut wrong = open_stream_at(&store, &content_ref, held as u64)
            .await
            .expect("open stream");
        wrong
            .fold_resumed_prefix(&vec![0u8; held])
            .expect("a prefix of the right length is accepted");
        let verdict = loop {
            match wrong.next_chunk().await {
                Ok(Some(_)) => continue,
                // This is the failure this test exists to catch.
                Ok(None) => panic!("a prefix that is not the object's verified"),
                Err(error) => break error,
            }
        };
        assert_matches!(
            verdict,
            CoreError::DurableContent(
                DurableContentValidationError::ContentChecksumMismatch { .. }
            ),
            "unexpected verdict: {verdict}"
        );
    }

    #[tokio::test]
    async fn a_streamed_read_rejects_an_object_that_does_not_match_its_reference() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(2 * TEST_CHUNK_BYTES);
        let expected = content_ref(&bytes);
        // Same id and same length, different bytes: only the digest can tell.
        let mut planted = bytes.clone();
        planted[0] ^= 0xff;
        let planted_ref = ContentRef::blob_v1(
            expected.content_id.clone(),
            &planted,
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        put_content_object(&store, &planted_ref, &planted).await;

        let mut stream = open_stream(&store, &expected).await.expect("open stream");
        let mut chunks = 0;
        let err = loop {
            match stream.next_chunk().await {
                Ok(Some(_)) => chunks += 1,
                Ok(None) => break None,
                Err(err) => break Some(err),
            }
        }
        .expect("a mismatched object must not report a verified end");
        assert_eq!(chunks, 2, "the mismatch is reported after the last chunk");
        assert_matches!(
            err,
            CoreError::DurableContent(
                DurableContentValidationError::ContentChecksumMismatch { .. }
            )
        );
    }

    #[tokio::test]
    async fn a_streamed_read_reports_a_missing_object_on_its_first_range() {
        let (_temp_dir, store) = test_store();
        // The stream reads the namespace's current manifest, so the missing
        // object stays the store read's own error.
        let namespace_id = test_entry().namespace_id;
        crate::test_support::NamespaceFixture::new(
            &store,
            &namespace_id,
            &crate::test_support::writer_at("writer", 1),
        )
        .create()
        .await
        .expect("create the namespace");
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let current = namespace
            .load_current_manifest()
            .await
            .expect("load the current manifest")
            .payload()
            .manifest_no;
        let content_ref = content_ref(b"never stored");

        let mut stream = FileContentStream::open(
            namespace,
            super::ContentLocation::whole(&pool_id(), &content_ref),
            Some(test_entry()),
            content_ref.clone(),
            test_chunk_bytes(),
            StreamRange::Whole { start_offset: 0 },
            KeptBy::Current,
            current,
        )
        .await
        .expect("open stream");
        let err = stream.next_chunk().await.expect_err("missing object");
        assert_matches!(
            err,
            CoreError::DurableContent(DurableContentValidationError::MissingContentObject { .. })
        );
    }

    #[tokio::test]
    async fn a_streamed_read_rejects_an_object_of_the_wrong_length() {
        let (_temp_dir, store) = test_store();
        let bytes = payload(TEST_CHUNK_BYTES + 1);
        let mut content_ref = content_ref(&bytes);
        put_content_object(&store, &content_ref, &bytes).await;
        content_ref.size_bytes += 1;

        let mut stream = open_stream(&store, &content_ref)
            .await
            .expect("open stream");
        stream.next_chunk().await.expect("first range");
        let err = stream.next_chunk().await.expect_err("length mismatch");
        assert_matches!(
            err,
            CoreError::DurableContent(DurableContentValidationError::ContentLengthMismatch { .. })
        );
    }
}
