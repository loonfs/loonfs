//! Content preparation proofs and short-lived tokens used by producers.
//!
//! A token can be created only from a durable, completed upload session. It
//! proves that the named content was verified before publication. The
//! namespace, content reference, and token expiry are preserved when converting
//! it to [`PreparedContent`] and checked again when a publish batch admits the
//! proof.

use crate::heap_bytes::HeapBytes;
use crate::limits::{COMPLETED_UPLOAD_RECEIPT_WINDOW_MS, CONTENT_RECEIPT_TTL_MS};
use crate::storage::inline_content::InlineContent;
use loonfs_types::ContentToken;
use loonfs_types::{
    decode_token, decode_token_bytes, encode_token, encode_token_bytes, ChecksumAlgorithm,
    ContentId, ContentLayout, ContentRef, NamespaceId, OpaqueToken, OpaqueTokenError,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// The version of the token payload. Version 2 binds the token to the
/// namespace that completed the upload, because a content reference no longer
/// records a namespace.
const CONTENT_TOKEN_FORMAT_VERSION: u8 = 2;

/// Evidence read from a durable upload session in its completed state.
///
/// The type has no public constructor. Only the upload protocol can create
/// it after loading a completed session, so callers cannot create evidence
/// from an in-memory expectation or an unverified provider response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletedUploadEvidence {
    namespace_id: NamespaceId,
    content_ref: ContentRef,
    completed_at_ms: u64,
}

impl CompletedUploadEvidence {
    /// Builds the evidence of a session that `namespace_id` created and that
    /// completed with `content_ref`.
    pub(crate) fn for_completed_session(
        namespace_id: NamespaceId,
        content_ref: ContentRef,
        completed_at_ms: u64,
    ) -> Self {
        Self {
            namespace_id,
            content_ref,
            completed_at_ms,
        }
    }

    /// Returns the completed session's verified content reference.
    pub fn content_ref(&self) -> &ContentRef {
        &self.content_ref
    }
}

/// Opaque evidence that a content reference was prepared for publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedContent {
    kind: PreparedContentKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum PreparedContentKind {
    Inline(InlineContent),
    /// A whole content object that `namespace_id` stored, through an upload
    /// session or an embedded write. Only that namespace's commits admit the
    /// object, so a chain has one creator.
    Staged {
        namespace_id: NamespaceId,
        content_ref: ContentRef,
        expires_at_ms: u64,
    },
    /// Content of another member of the pool, or of `namespace_id`
    /// itself, that `namespace_id` reuses without a copy. The layout is the
    /// one that the source's view finds, and it records the chain's creator.
    Shared {
        namespace_id: NamespaceId,
        content_ref: ContentRef,
        layout: ContentLayout,
        expires_at_ms: u64,
    },
}

impl HeapBytes for PreparedContent {
    fn heap_bytes(&self) -> usize {
        match &self.kind {
            PreparedContentKind::Inline(value) => value.heap_bytes(),
            PreparedContentKind::Staged {
                namespace_id,
                content_ref,
                ..
            } => namespace_id.heap_bytes() + content_ref.heap_bytes(),
            PreparedContentKind::Shared {
                namespace_id,
                content_ref,
                layout,
                ..
            } => namespace_id.heap_bytes() + content_ref.heap_bytes() + layout.heap_bytes(),
        }
    }
}

impl PreparedContent {
    /// Prepares bytes without store access or an expiry.
    ///
    /// Each commit of the value assigns the bytes a new content ID when the
    /// commit is planned, so the file that a commit writes has a content ID
    /// other than the one in [`Self::content_ref`].
    ///
    /// `algorithm` must be the store's checksum algorithm. A new commit of a
    /// value in any other algorithm is refused with `invalid_request` and
    /// writes nothing. A retry of a commit that already committed returns
    /// that commit.
    pub fn inline(bytes: bytes::Bytes, algorithm: ChecksumAlgorithm) -> Self {
        Self {
            kind: PreparedContentKind::Inline(InlineContent::new(
                ContentId::generate(),
                bytes,
                algorithm,
            )),
        }
    }

    /// Returns the bytes needed to retain an inline request for replay.
    pub fn inline_content(&self) -> Option<&InlineContent> {
        match &self.kind {
            PreparedContentKind::Inline(value) => Some(value),
            PreparedContentKind::Staged { .. } | PreparedContentKind::Shared { .. } => None,
        }
    }

    pub(crate) fn content_id(&self) -> &ContentId {
        &self.content_ref().content_id
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn for_durable_content_write(
        namespace_id: NamespaceId,
        content_ref: ContentRef,
    ) -> Self {
        Self::for_staged_content(namespace_id, content_ref, u64::MAX)
    }

    pub(crate) fn for_staged_content(
        namespace_id: NamespaceId,
        content_ref: ContentRef,
        expires_at_ms: u64,
    ) -> Self {
        Self {
            kind: PreparedContentKind::Staged {
                namespace_id,
                content_ref,
                expires_at_ms,
            },
        }
    }

    /// Prepares content that `namespace_id` reuses from a member of its own
    /// pool, with the layout that the source's view finds, until
    /// `expires_at_ms`.
    pub(crate) fn for_pool_member(
        namespace_id: NamespaceId,
        content_ref: ContentRef,
        layout: ContentLayout,
        expires_at_ms: u64,
    ) -> Self {
        Self {
            kind: PreparedContentKind::Shared {
                namespace_id,
                content_ref,
                layout,
                expires_at_ms,
            },
        }
    }

    /// Returns whether this proof admits `content_ref` in a commit of
    /// `namespace_id` at `now_ms`.
    pub(crate) fn admits(
        &self,
        namespace_id: &NamespaceId,
        content_ref: &ContentRef,
        now_ms: u64,
    ) -> bool {
        match &self.kind {
            PreparedContentKind::Inline(_) => false,
            PreparedContentKind::Staged {
                namespace_id: prepared_for,
                content_ref: expected_content_ref,
                expires_at_ms,
                ..
            }
            | PreparedContentKind::Shared {
                namespace_id: prepared_for,
                content_ref: expected_content_ref,
                expires_at_ms,
                ..
            } => {
                prepared_for == namespace_id
                    && expected_content_ref == content_ref
                    && now_ms < *expires_at_ms
            }
        }
    }

    /// Returns the layout that a revision of the prepared reference records,
    /// in a commit of `namespace_id`.
    ///
    /// Staged content is one whole object, and `namespace_id` is its creator.
    /// The staged reference covers the whole object, so its checksum is the
    /// stored checksum that the upload's completion or the embedded write
    /// checked. Content from a
    /// member of the pool records the source's layout, whose creator is the
    /// chain's.
    pub(crate) fn revision_layout(&self, namespace_id: &NamespaceId) -> Option<ContentLayout> {
        match &self.kind {
            PreparedContentKind::Inline(_) => None,
            PreparedContentKind::Staged { content_ref, .. } => Some(ContentLayout {
                creator_namespace_id: namespace_id.clone(),
                inline_extent_bytes: 0,
                extents: vec![loonfs_types::ContentExtent {
                    content_id: content_ref.content_id.clone(),
                    object: loonfs_types::ExtentObject::Whole {},
                    object_bytes: content_ref.size_bytes,
                    object_checksum: content_ref.checksum.clone(),
                    offset: 0,
                    length: content_ref.size_bytes,
                }],
            }),
            PreparedContentKind::Shared { layout, .. } => Some(layout.clone()),
        }
    }

    /// Returns the number of extents in the layout that a revision of the
    /// prepared reference records, or `None` for inline content, whose
    /// revision records no layout.
    pub(crate) fn revision_layout_extents(&self) -> Option<usize> {
        match &self.kind {
            PreparedContentKind::Inline(_) => None,
            PreparedContentKind::Staged { .. } => Some(1),
            PreparedContentKind::Shared { layout, .. } => Some(layout.extents.len()),
        }
    }

    /// Returns the reference set during preparation, which the operations
    /// of a request use to refer to the prepared content.
    pub fn content_ref(&self) -> &ContentRef {
        match &self.kind {
            PreparedContentKind::Inline(value) => value.content_ref(),
            PreparedContentKind::Staged { content_ref, .. }
            | PreparedContentKind::Shared { content_ref, .. } => content_ref,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct ContentTokenPayload {
    /// The namespace whose upload session completed the content, which is the
    /// only namespace that the token admits the content in.
    namespace_id: NamespaceId,
    content_ref: ContentRef,
    expires_at_ms: u64,
}

impl OpaqueToken for ContentTokenPayload {
    const KIND: &'static str = "content_token";
}

#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum ContentTokenError {
    #[error("content token is malformed")]
    Malformed,
    #[error("content token signature mismatch")]
    BadSignature,
    #[error("content token namespace mismatch")]
    NamespaceMismatch,
    #[error("content token content ref mismatch")]
    ContentRefMismatch,
    #[error("content token has expired")]
    Expired,
    #[error("content token codec error: {0}")]
    Codec(String),
    #[error("content token timestamp overflow")]
    TimeOverflow,
}

/// Creates a short-lived token for a completed upload.
///
/// The completed session remains durable, so a caller can obtain a new token
/// by reading upload status. Losing a response therefore requires another
/// status request, not another upload.
pub fn mint_content_token(
    secret: &str,
    evidence: &CompletedUploadEvidence,
    now_ms: u64,
) -> Result<ContentToken, ContentTokenError> {
    let issuance_deadline_ms = evidence
        .completed_at_ms
        .checked_add(COMPLETED_UPLOAD_RECEIPT_WINDOW_MS)
        .ok_or(ContentTokenError::TimeOverflow)?;
    if now_ms >= issuance_deadline_ms {
        return Err(ContentTokenError::Expired);
    }
    let expires_at_ms = now_ms
        .checked_add(CONTENT_RECEIPT_TTL_MS)
        .ok_or(ContentTokenError::TimeOverflow)?;
    let payload = ContentTokenPayload {
        namespace_id: evidence.namespace_id.clone(),
        content_ref: evidence.content_ref.clone(),
        expires_at_ms,
    };
    let payload_part = encode_token(&payload, CONTENT_TOKEN_FORMAT_VERSION)
        .map_err(|error| ContentTokenError::Codec(error.to_string()))?;
    let signature_part = encode_token_bytes(&loonfs_types::crypto::hmac_sha256(
        secret.as_bytes(),
        payload_part.as_bytes(),
    ));
    Ok(ContentToken {
        content_ref: evidence.content_ref.clone(),
        token: format!("{payload_part}.{signature_part}"),
    })
}

pub fn verify_content_token(
    secret: &str,
    namespace_id: &NamespaceId,
    token: &ContentToken,
    now_ms: u64,
) -> Result<PreparedContent, ContentTokenError> {
    let (payload_part, signature_part) = token
        .token
        .split_once('.')
        .ok_or(ContentTokenError::Malformed)?;
    let expected_signature =
        loonfs_types::crypto::hmac_sha256(secret.as_bytes(), payload_part.as_bytes());
    // A hex signature is also base64url and decodes, but to 48 bytes rather than
    // the 32 of an HMAC-SHA256, so the length check reports it as malformed.
    let actual_signature = decode_token_bytes(signature_part)
        .ok()
        .filter(|signature| signature.len() == expected_signature.len())
        .ok_or(ContentTokenError::Malformed)?;
    if !loonfs_types::crypto::constant_time_eq(&actual_signature, &expected_signature) {
        return Err(ContentTokenError::BadSignature);
    }

    let payload: ContentTokenPayload = decode_token(payload_part, CONTENT_TOKEN_FORMAT_VERSION)
        .map_err(|error| match error {
            OpaqueTokenError::InvalidJson(message) => ContentTokenError::Codec(message),
            _ => ContentTokenError::Malformed,
        })?;
    if payload.namespace_id != *namespace_id {
        return Err(ContentTokenError::NamespaceMismatch);
    }
    if payload.content_ref != token.content_ref {
        return Err(ContentTokenError::ContentRefMismatch);
    }
    if now_ms >= payload.expires_at_ms {
        return Err(ContentTokenError::Expired);
    }

    Ok(PreparedContent::for_staged_content(
        payload.namespace_id,
        payload.content_ref,
        payload.expires_at_ms,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    use super::{mint_content_token, verify_content_token, CompletedUploadEvidence};
    use loonfs_types::format::hex::hex_encode_bytes;
    use loonfs_types::ContentToken;
    use loonfs_types::{ContentId, ContentRef, NamespaceId};

    fn evidence(namespace_id: &NamespaceId, content_ref: &ContentRef) -> CompletedUploadEvidence {
        CompletedUploadEvidence::for_completed_session(
            namespace_id.clone(),
            content_ref.clone(),
            1_000,
        )
    }

    /// Checks that a token is bound to the namespace whose upload completed
    /// the content, so another namespace refuses it, even a member of the
    /// same pool.
    #[test]
    fn a_token_is_refused_by_another_member_of_its_pool() {
        let root = NamespaceId::parse("root").expect("namespace");
        let content = fixed_content();
        let token = mint_content_token("secret", &evidence(&root, &content), 1_000).expect("mint");
        let fork = NamespaceId::parse("fork").expect("namespace");
        assert_eq!(
            verify_content_token("secret", &fork, &token, 1_000),
            Err(ContentTokenError::NamespaceMismatch)
        );
        let prepared = verify_content_token("secret", &root, &token, 1_000)
            .expect("the uploading namespace verifies its token");
        assert!(prepared.admits(&root, &content, 1_000));
        assert!(!prepared.admits(&fork, &content, 1_000));
    }

    fn fixed_content() -> ContentRef {
        ContentRef::blob_v1(
            ContentId::parse("con_014d2pf2dbsqqg28t5cy4tqkff").expect("content id"),
            b"hello",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        )
    }

    #[test]
    fn a_content_token_matches_its_golden_bytes() {
        let namespace = NamespaceId::parse("demo").expect("namespace");
        let content = fixed_content();
        let token = mint_content_token("golden-secret", &evidence(&namespace, &content), 1_000)
            .expect("mint");

        crate::test_support::assert_matches_golden_token("content_token.txt", &token.token);
        let prepared = verify_content_token("golden-secret", &namespace, &token, 1_000)
            .expect("the golden token verifies");
        assert_eq!(prepared.content_ref(), &content);
    }

    #[test]
    fn a_content_token_with_a_hex_payload_or_signature_is_rejected() {
        let namespace = NamespaceId::parse("demo").expect("namespace");
        let content = fixed_content();
        let current = mint_content_token("golden-secret", &evidence(&namespace, &content), 1_000)
            .expect("mint");
        let (payload_part, _) = current.token.split_once('.').expect("signed token");
        let hex_signature = hex_encode_bytes(&loonfs_types::crypto::hmac_sha256(
            b"golden-secret",
            payload_part.as_bytes(),
        ));
        let earlier_hex_format = "7b22666f726d61745f76657273696f6e223a312c226b696e64223a22636f6e74656e745f746f6b656e222c22636f6e74656e745f726566223a7b226b696e64223a22626c6f625f7631222c226f776e65725f6e616d6573706163655f6964223a2264656d6f222c22636f6e74656e745f6964223a22636f6e5f3031323334353637383961626364656630313233343536373839616263646566222c2273697a655f6279746573223a352c22636865636b73756d223a7b22616c676f726974686d223a2263726336346e766d65222c2276616c7565223a2233333737383537303036353234323537227d7d2c22657870697265735f61745f6d73223a333630313030307d.95f51480abef35c6b78f8c81c182206cea93a5522e3d7af584c293c4b4a301f4";

        for token in [
            earlier_hex_format.to_owned(),
            format!("{payload_part}.{hex_signature}"),
        ] {
            let token = ContentToken {
                content_ref: content.clone(),
                token,
            };
            assert_eq!(
                verify_content_token("golden-secret", &namespace, &token, 1_000),
                Err(ContentTokenError::Malformed),
                "{}",
                token.token
            );
        }
    }

    #[test]
    fn a_signed_token_of_another_kind_is_rejected() {
        #[derive(Serialize, Deserialize)]
        struct OtherTokenPayload {
            content_ref: ContentRef,
            expires_at_ms: u64,
        }
        impl OpaqueToken for OtherTokenPayload {
            const KIND: &'static str = "other_token";
        }

        let namespace = NamespaceId::parse("demo").expect("namespace");
        let content = fixed_content();
        let payload = OtherTokenPayload {
            content_ref: content.clone(),
            expires_at_ms: 2_000,
        };
        let payload_part = encode_token(&payload, CONTENT_TOKEN_FORMAT_VERSION).expect("encode");
        let signature_part = encode_token_bytes(&loonfs_types::crypto::hmac_sha256(
            b"secret",
            payload_part.as_bytes(),
        ));
        let token = ContentToken {
            content_ref: content,
            token: format!("{payload_part}.{signature_part}"),
        };
        assert_eq!(
            verify_content_token("secret", &namespace, &token, 1_000),
            Err(ContentTokenError::Malformed)
        );
    }

    #[test]
    fn tokens_and_proofs_are_valid_before_their_expiry_and_expired_at_it() {
        let namespace = NamespaceId::parse("demo").expect("namespace");
        let content = ContentRef::blob_v1(
            ContentId::generate(),
            b"hello",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let issued_at_ms = 1_000;
        let expires_at_ms = issued_at_ms + CONTENT_RECEIPT_TTL_MS;
        let token = mint_content_token("secret", &evidence(&namespace, &content), issued_at_ms)
            .expect("mint");

        let prepared = verify_content_token("secret", &namespace, &token, expires_at_ms - 1)
            .expect("the token is valid one millisecond before its expiry");
        assert!(prepared.admits(&namespace, &content, expires_at_ms - 1));
        assert!(!prepared.admits(&namespace, &content, expires_at_ms));
        assert_eq!(
            verify_content_token("secret", &namespace, &token, expires_at_ms),
            Err(ContentTokenError::Expired)
        );
    }

    #[test]
    fn token_rejects_wrong_secret_namespace_content_and_expiry() {
        let namespace = NamespaceId::parse("demo").expect("namespace");
        let other_namespace = NamespaceId::parse("other").expect("namespace");
        let content = ContentRef::blob_v1(
            ContentId::generate(),
            b"hello",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let other_content = ContentRef::blob_v1(
            ContentId::generate(),
            b"other",
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
        );
        let issued_at_ms = 1_000;
        let token = mint_content_token("secret", &evidence(&namespace, &content), issued_at_ms)
            .expect("mint");

        assert_eq!(
            verify_content_token("other", &namespace, &token, 1_000)
                .expect_err("a token signed with another secret should be rejected"),
            ContentTokenError::BadSignature
        );
        assert_eq!(
            verify_content_token("secret", &other_namespace, &token, 1_000),
            Err(ContentTokenError::NamespaceMismatch),
            "evidence belongs to one namespace"
        );
        assert_eq!(
            verify_content_token(
                "secret",
                &namespace,
                &ContentToken {
                    content_ref: other_content,
                    token: token.token.clone(),
                },
                1_000,
            )
            .expect_err("a token presented with other content should be rejected"),
            ContentTokenError::ContentRefMismatch
        );
        assert_eq!(
            verify_content_token(
                "secret",
                &namespace,
                &token,
                issued_at_ms + CONTENT_RECEIPT_TTL_MS + 1
            )
            .expect_err("an expired token should be rejected"),
            ContentTokenError::Expired
        );
    }
}
