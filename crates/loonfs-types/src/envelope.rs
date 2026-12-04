//! Shared encoding and validation for durable envelopes.
//!
//! Durable objects declare `kind`, `format_version`, and `payload_digest`
//! before their payload. Checksums cover the stored payload bytes rather than
//! a re-encoding. JSON control objects, JSON manifests, and CBOR WAL objects
//! use the same validation rules and errors, and manifests and WAL objects
//! store their documents zstd-compressed.

use crate::digest::{sha256_digest, PayloadDigest};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use std::io::Read;
use thiserror::Error;

/// Identifying prefix of a durable envelope document.
///
/// Readers decode this probe before the full document so that objects written
/// with an unknown kind or an unsupported format version fail with a precise
/// error instead of a generic decode error. `kind` is deliberately a string
/// (not an enum) so future kinds remain reportable.
#[derive(Debug, Deserialize)]
pub(crate) struct EnvelopeProbe {
    /// Durable family declared by the stored object.
    pub(crate) kind: String,
    /// Family-independent version gate declared by the stored object.
    pub(crate) format_version: u32,
}

/// Failure vocabulary shared by every envelope codec.
///
/// Messages are envelope-generic; the wrapping error names the object (and its
/// key) the bytes came from.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EnvelopeCodecError {
    /// Reports a payload that cannot be serialized into its family's durable encoding.
    #[error("failed to encode envelope payload: {0}")]
    PayloadEncode(String),
    /// Reports an envelope document that cannot be serialized around an encoded payload.
    #[error("failed to encode envelope document: {0}")]
    EnvelopeEncode(String),
    /// Reports bytes that do not decode as the shared durable envelope layout.
    #[error("failed to decode envelope document: {0}")]
    EnvelopeDecode(String),
    /// Reports a verified envelope whose opaque payload does not decode as its declared family.
    #[error("failed to decode envelope payload: {0}")]
    PayloadDecode(String),
    /// Reports an envelope that the configured transport codec could not compress.
    #[error("failed to compress envelope: {0}")]
    Compress(String),
    /// Reports stored bytes that the configured transport codec could not decompress.
    #[error("failed to decompress envelope: {0}")]
    Decompress(String),
    /// Reports a document that exceeds its family's decompressed format limit.
    #[error("decompressed `{kind}` document exceeds the {max_bytes}-byte limit")]
    DocumentTooLarge {
        /// Durable family of the rejected document.
        kind: &'static str,
        /// Largest accepted decompressed document.
        max_bytes: usize,
    },
    /// Reports an unrecognized durable-family discriminator found during the envelope probe.
    #[error("unknown envelope kind `{found}`")]
    UnknownKind {
        /// Untrusted `kind` spelling decoded from the stored object.
        found: String,
    },
    /// Reports a valid discriminator that does not belong to the decoder the caller selected.
    #[error("envelope kind mismatch: expected `{expected}`, found `{found}`")]
    KindMismatch {
        /// Durable family the selected decoder accepts.
        expected: String,
        /// Durable family declared by the stored object.
        found: String,
    },
    /// Reports a known durable family whose format version this build cannot read.
    #[error(
        "unsupported `{kind}` envelope format version `{found}`: \
         this build supports `{supported}`"
    )]
    UnsupportedFormatVersion {
        /// Durable family whose independent version gate rejected the object.
        kind: String,
        /// Version declared by the stored object.
        found: u32,
        /// Sole version this build reads and writes for `kind`.
        supported: u32,
    },
    /// Reports stored payload bytes that do not match the digest recorded beside them.
    #[error("envelope payload digest mismatch: expected `{expected}`, actual `{actual}`")]
    ChecksumMismatch {
        /// Digest recorded in the durable envelope.
        expected: PayloadDigest,
        /// Digest recomputed over the exact stored payload bytes.
        actual: PayloadDigest,
    },
}

/// Requires the probed kind to be exactly `expected`.
pub fn ensure_kind(expected: &str, found: &str) -> Result<(), EnvelopeCodecError> {
    if found != expected {
        return Err(EnvelopeCodecError::KindMismatch {
            expected: expected.to_owned(),
            found: found.to_owned(),
        });
    }
    Ok(())
}

/// Requires the probed format version to equal `supported`, the one version of
/// `kind` that this build reads and writes.
pub(crate) fn ensure_version(
    kind: &str,
    found: u32,
    supported: u32,
) -> Result<(), EnvelopeCodecError> {
    if found != supported {
        return Err(EnvelopeCodecError::UnsupportedFormatVersion {
            kind: kind.to_owned(),
            found,
            supported,
        });
    }
    Ok(())
}

/// Requires the stored digest to match the payload bytes as stored.
pub(crate) fn verify_payload_digest(
    expected: &PayloadDigest,
    payload_bytes: &[u8],
) -> Result<(), EnvelopeCodecError> {
    let actual = sha256_digest(payload_bytes);
    if actual != *expected {
        return Err(EnvelopeCodecError::ChecksumMismatch {
            expected: expected.to_owned(),
            actual,
        });
    }
    Ok(())
}

/// Compresses an envelope document into the bytes that a zstd-compressed
/// family stores.
///
/// The frame records the document's length, so a reader allocates the
/// document's buffer once.
pub(crate) fn compress_document(document: &[u8]) -> Result<Vec<u8>, EnvelopeCodecError> {
    zstd::compress_sized(
        document,
        crate::segment_blocks::ZSTD_LEVEL,
        document.len() as u64,
    )
    .map_err(|err| EnvelopeCodecError::Compress(err.to_string()))
}

/// Decompresses stored bytes into an envelope document, or returns `None`
/// when the document is longer than `max_bytes`.
///
/// Decompression stops one byte past the limit, so a small object can't make
/// a reader allocate more than `max_bytes + 1` bytes.
///
/// A frame that records its length gets a buffer of that length, allocated
/// once. zstd fails a frame whose content isn't its recorded length, so a
/// recorded length above the limit is refused before any decompression. A
/// frame without a recorded length decodes into a buffer that grows.
pub(crate) fn decompress_document(
    stored: &[u8],
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, EnvelopeCodecError> {
    let recorded_bytes = zstd::decompressed_size(stored)
        .map_or(0, |bytes| usize::try_from(bytes).unwrap_or(usize::MAX));
    if recorded_bytes > max_bytes {
        return Ok(None);
    }
    let decoder = zstd::stream::read::Decoder::new(stored)
        .map_err(|err| EnvelopeCodecError::Decompress(err.to_string()))?;
    let mut document = Vec::with_capacity(recorded_bytes);
    decoder
        .take(max_bytes as u64 + 1)
        .read_to_end(&mut document)
        .map_err(|err| EnvelopeCodecError::Decompress(err.to_string()))?;
    Ok((document.len() <= max_bytes).then_some(document))
}

/// Durable layout of a JSON-bodied envelope: the shared fields plus the
/// payload as a raw JSON fragment, kept inline so the document remains
/// directly readable JSON while `payload_digest` covers the exact
/// fragment bytes as stored.
///
/// A writer owns the fragment (`Box<RawValue>`). A reader borrows the
/// fragment from the document's bytes (`&RawValue`), so it doesn't copy the
/// payload before decoding it.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct JsonEnvelopeDocument<P> {
    kind: String,
    format_version: u32,
    payload_digest: PayloadDigest,
    payload: P,
}

/// An envelope whose framing was verified on read or derived on write.
///
/// Payload access is read-only: changing a payload requires a new encoding.
/// Family codecs apply their own kind, version, and payload validation rules.
/// Kind and version are checked at the codec boundary, not retained as caller state.
/// This type has no serde decoder; durable reads must use a checked codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedEnvelope<T> {
    pub(crate) payload_digest: PayloadDigest,
    pub(crate) payload: T,
    /// The length of the envelope's document before any compression, as the
    /// codec encoded or decoded it.
    pub(crate) document_bytes: usize,
}

impl<T> VerifiedEnvelope<T> {
    /// Returns the digest of the exact stored payload bytes.
    pub fn payload_digest(&self) -> &PayloadDigest {
        &self.payload_digest
    }
    /// Returns the payload protected by this framing.
    ///
    /// Clone it to prepare a changed successor.
    pub fn payload(&self) -> &T {
        &self.payload
    }
    /// Takes the payload out of its verified framing for reuse or modification.
    pub fn into_payload(self) -> T {
        self.payload
    }
    /// Returns the length of the envelope's document before any compression,
    /// the length that a family's document limit applies to.
    pub fn document_bytes(&self) -> usize {
        self.document_bytes
    }
}

/// One encoding and the envelope derived from those exact bytes.
///
/// Only codecs construct this pair. Neither half can be changed in place.
/// Readers retain just [`VerifiedEnvelope`], without a second copy of the bytes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedEnvelope<T> {
    pub(crate) envelope: VerifiedEnvelope<T>,
    pub(crate) bytes: Vec<u8>,
}

impl<T> EncodedEnvelope<T> {
    /// Returns the document length before any compression.
    pub fn document_bytes(&self) -> usize {
        self.envelope.document_bytes
    }

    /// Returns the envelope derived while encoding, without decoding or serializing
    /// again.
    pub fn envelope(&self) -> &VerifiedEnvelope<T> {
        &self.envelope
    }
    /// Returns the complete durable document, ready to write.
    pub fn as_bytes(&self) -> &[u8] {
        &self.bytes
    }
    /// Takes the complete durable document.
    pub fn into_bytes(self) -> Vec<u8> {
        self.bytes
    }
    /// Discards the encoding and retains its verified envelope.
    pub fn into_envelope(self) -> VerifiedEnvelope<T> {
        self.envelope
    }
    /// Separates the immutable envelope and its bytes for storage publication.
    pub fn into_parts(self) -> (VerifiedEnvelope<T>, Vec<u8>) {
        (self.envelope, self.bytes)
    }
}

/// Serializes the payload once and derives framing from those same bytes.
pub fn encode_json_envelope<T: Serialize>(
    kind: &str,
    format_version: u32,
    payload: T,
) -> Result<EncodedEnvelope<T>, EnvelopeCodecError> {
    let payload_json = serde_json::to_string(&payload)
        .map_err(|err| EnvelopeCodecError::PayloadEncode(err.to_string()))?;
    let payload_digest = sha256_digest(payload_json.as_bytes());
    let document = JsonEnvelopeDocument {
        kind: kind.to_owned(),
        format_version,
        payload_digest: payload_digest.clone(),
        payload: RawValue::from_string(payload_json)
            .map_err(|err| EnvelopeCodecError::PayloadEncode(err.to_string()))?,
    };
    let bytes = serde_json::to_vec(&document)
        .map_err(|err| EnvelopeCodecError::EnvelopeEncode(err.to_string()))?;
    Ok(EncodedEnvelope {
        envelope: VerifiedEnvelope {
            payload_digest,
            payload,
            document_bytes: bytes.len(),
        },
        bytes,
    })
}

/// Decodes one JSON-bodied envelope, then checks its kind, version, digest,
/// and payload.
///
/// Unknown envelope fields are rejected for every durable family.
///
/// `classify_kind` lets a family with a kind registry report unknown kinds
/// distinctly from mismatched ones; families with one kind pass
/// [`ensure_kind`] directly.
pub fn decode_json_envelope<T: DeserializeOwned>(
    bytes: &[u8],
    supported_version: u32,
    classify_kind: impl FnOnce(&str) -> Result<(), EnvelopeCodecError>,
) -> Result<VerifiedEnvelope<T>, EnvelopeCodecError> {
    let probe: EnvelopeProbe = serde_json::from_slice(bytes)
        .map_err(|err| EnvelopeCodecError::EnvelopeDecode(err.to_string()))?;
    classify_kind(&probe.kind)?;
    ensure_version(&probe.kind, probe.format_version, supported_version)?;
    let document: JsonEnvelopeDocument<&RawValue> = serde_json::from_slice(bytes)
        .map_err(|err| EnvelopeCodecError::EnvelopeDecode(err.to_string()))?;
    decode_json_envelope_payload(document, bytes.len())
}

fn decode_json_envelope_payload<T: DeserializeOwned>(
    document: JsonEnvelopeDocument<&RawValue>,
    document_bytes: usize,
) -> Result<VerifiedEnvelope<T>, EnvelopeCodecError> {
    verify_payload_digest(&document.payload_digest, document.payload.get().as_bytes())?;
    let payload: T = serde_json::from_str(document.payload.get())
        .map_err(|err| EnvelopeCodecError::PayloadDecode(err.to_string()))?;

    Ok(VerifiedEnvelope {
        payload_digest: document.payload_digest,
        payload,
        document_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::io::Write;

    #[test]
    fn encoding_serializes_the_payload_once_and_digests_those_bytes() {
        struct CountedPayload<'a>(&'a Cell<usize>);
        impl Serialize for CountedPayload<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                self.0.set(self.0.get() + 1);
                serializer.serialize_u64(42)
            }
        }
        let calls = Cell::new(0);
        let encoded = encode_json_envelope("test", 1, CountedPayload(&calls)).expect("encode");
        let document: JsonEnvelopeDocument<&RawValue> =
            serde_json::from_slice(encoded.as_bytes()).expect("document");
        assert_eq!(calls.get(), 1);
        assert_eq!(document.payload.get(), "42");
        assert_eq!(encoded.envelope().payload_digest(), &sha256_digest(b"42"));
        assert_eq!(
            &document.payload_digest,
            encoded.envelope().payload_digest()
        );
    }

    #[test]
    fn a_compressed_document_records_its_length_and_decodes_into_one_allocation() {
        let document = vec![b'a'; 100_000];
        let stored = compress_document(&document).expect("compress");
        assert_eq!(
            zstd::decompressed_size(&stored),
            Some(document.len() as u64)
        );
        let decoded = decompress_document(&stored, document.len())
            .expect("decompress")
            .expect("within the limit");
        assert_eq!(decoded, document);
        assert_eq!(decoded.capacity(), document.len());
    }

    #[test]
    fn a_recorded_length_above_the_limit_is_refused() {
        let document = vec![b'a'; 100_000];
        let stored = compress_document(&document).expect("compress");
        assert_eq!(
            decompress_document(&stored, document.len() - 1).expect("decompress"),
            None
        );
    }

    #[test]
    fn a_frame_whose_content_is_not_its_recorded_length_fails() {
        let document = vec![b'a'; 100_000];
        let stored = compress_document(&document).expect("compress");
        let recorded = 100_000_u32.to_le_bytes();
        let at = stored[..16]
            .windows(recorded.len())
            .position(|window| window == recorded)
            .expect("the frame header records the length");
        for wrong in [99_999_u32, 100_001] {
            let mut changed = stored.clone();
            changed[at..at + recorded.len()].copy_from_slice(&wrong.to_le_bytes());
            assert_eq!(zstd::decompressed_size(&changed), Some(u64::from(wrong)));
            assert!(matches!(
                decompress_document(&changed, 200_000),
                Err(EnvelopeCodecError::Decompress(_))
            ));
        }
    }

    #[test]
    fn a_frame_without_a_recorded_length_decodes_within_the_limit() {
        let document = vec![b'a'; 100_000];
        // The encoder is told not to record the length, because some zstd
        // versions record the length of a short source on their own.
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3).expect("encoder");
        encoder
            .include_contentsize(false)
            .expect("leave the length out");
        encoder.write_all(&document).expect("compress");
        let stored = encoder.finish().expect("finish the frame");
        assert_eq!(zstd::decompressed_size(&stored), None);
        assert_eq!(
            decompress_document(&stored, document.len()).expect("decompress"),
            Some(document.clone())
        );
        assert_eq!(
            decompress_document(&stored, document.len() - 1).expect("decompress"),
            None
        );
    }

    #[test]
    fn decoding_checks_the_stored_payload_including_noncanonical_whitespace() {
        let payload = r#"{ "value" : 42 }"#;
        let digest = sha256_digest(payload.as_bytes());
        let bytes = format!(
            r#"{{"kind":"test","format_version":1,"payload_digest":"{digest}","payload":{payload}}}"#
        );
        let decoded: VerifiedEnvelope<serde_json::Value> =
            decode_json_envelope(bytes.as_bytes(), 1, |kind| ensure_kind("test", kind))
                .expect("decode exact stored bytes");
        assert_eq!(decoded.payload_digest(), &digest);
        let successor =
            encode_json_envelope("test", 1, decoded.into_payload()).expect("canonical encoding");
        assert_ne!(successor.envelope().payload_digest(), &digest);
        let reread: VerifiedEnvelope<serde_json::Value> =
            decode_json_envelope(successor.as_bytes(), 1, |kind| ensure_kind("test", kind))
                .expect("decode canonical bytes");
        assert_eq!(&reread, successor.envelope());
    }
}
