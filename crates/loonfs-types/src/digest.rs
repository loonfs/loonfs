//! The `sha256:<64hex>` digest form durable formats use.

use crate::hex::is_lower_hex_byte;
use crate::id_macros::{string_id, validation_error};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Length of a [`sha256_digest`] string in bytes.
pub const SHA256_DIGEST_BYTES: usize = "sha256:".len() + 64;

validation_error!(
    PayloadDigestValidationError,
    "invalid payload_digest {value:?}: {reason}"
);

string_id! {
    /// The SHA-256 digest of a durable envelope's payload bytes, spelled
    /// `sha256:` and 64 lowercase hex characters.
    PayloadDigest,
    error = PayloadDigestValidationError,
    validate = validate_payload_digest,
}

fn validate_payload_digest(value: &str) -> Result<(), PayloadDigestValidationError> {
    if value.strip_prefix("sha256:").is_some_and(is_sha256_hex) {
        return Ok(());
    }
    // A longer value can't be a digest, and echoing it would make the error
    // as large as the bad input.
    let echoed = if value.len() <= SHA256_DIGEST_BYTES {
        value
    } else {
        ""
    };
    Err(PayloadDigestValidationError::new(
        echoed,
        "must be `sha256:` followed by 64 lowercase hex characters",
    ))
}

/// Reports whether `text` is a SHA-256 digest in lowercase hexadecimal.
pub(crate) fn is_sha256_hex(text: &str) -> bool {
    text.len() == 64 && text.bytes().all(is_lower_hex_byte)
}

/// Computes the `sha256:` digest of payload bytes that durable envelopes
/// record.
pub fn sha256_digest(bytes: &[u8]) -> PayloadDigest {
    PayloadDigest(format!("sha256:{}", sha256_hex(bytes)))
}

/// Computes the lowercase hexadecimal SHA-256 digest of `bytes`.
pub fn sha256_hex(bytes: &[u8]) -> String {
    crate::hex::hex_encode_bytes(&Sha256::digest(bytes))
}
