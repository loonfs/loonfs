//! ID newtypes that no domain module defines, with the validators and limits that ID types
//! share.
//!
//! The macros in `id_macros.rs` generate every ID type, including the ID types in other
//! modules.

use crate::id_macros::{numeric_id, string_id, validation_error};
use serde::Serialize;
use std::fmt;
use thiserror::Error;

/// The characters of a generated ID body, in the order of the 5-bit values
/// that they spell.
const GENERATED_ID_ALPHABET: &[u8; 32] = b"0123456789abcdefghjkmnpqrstvwxyz";

/// Length of a generated ID body: two zero bits and a 128-bit UUID, at 5 bits
/// per ASCII character.
pub const GENERATED_ID_BODY_BYTES: usize = 26;

validation_error!(
    NamespaceIdValidationError,
    "invalid namespace_id {value:?}: {reason}"
);
validation_error!(
    CommitIdValidationError,
    "invalid commit_id {value:?}: {reason}"
);
validation_error!(
    GeneratedIdValidationError,
    "invalid generated id {value:?}: {reason}"
);
validation_error!(
    NameKeyValidationError,
    "invalid name_key {value:?}: {reason}"
);
validation_error!(
    WriterIdValidationError,
    "invalid writer_id {value:?}: {reason}"
);
validation_error!(
    BindingVersionValidationError,
    "invalid binding_version {value:?}: {reason}"
);
validation_error!(
    ExtensionNameValidationError,
    "invalid extension name {value:?}: {reason}"
);

/// Generates a project-standard opaque durable identifier.
///
/// The ID is the prefix, an underscore, and the 26-character lowercase
/// Crockford base 32 spelling of a random version 4 UUID, such as
/// `upl_3s0drmj8em84yb4mnetqkz2j0x`.
///
/// Every generated ID type has a `generate()` constructor that calls this
/// function, except `InodeId`, whose `generate()` builds an ID from the
/// creating commit's sequence, the inode's create number, and `random_u64`,
/// and `SnapshotId`, whose `generate()` builds an ID from the manifest number
/// and `random_u64`.
/// This function stays public for free-form generated labels that have no
/// validated ID type, such as a server's per-request ID.
pub fn generated_id(prefix: &'static str) -> String {
    format!(
        "{prefix}_{}",
        encode_base_32(random_uuid_v4(), GENERATED_ID_BODY_BYTES)
    )
}

/// Lists, in order, every string of `width` characters that a generated ID
/// body can start with.
///
/// Every generated ID body starts with exactly one of the strings. Width 0
/// lists the empty string. The first character takes 8 values, because it
/// spells the two zero bits and the top three bits of the UUID, and each later
/// character takes 32.
pub fn generated_id_body_prefixes(width: usize) -> impl ExactSizeIterator<Item = String> {
    let count = match width {
        0 => 1,
        _ => u32::try_from(width - 1)
            .ok()
            .and_then(|later| 32_usize.checked_pow(later))
            .and_then(|later| later.checked_mul(8))
            .expect("the prefix count should fit in a `usize`"),
    };
    (0..count).map(move |index| encode_base_32(u128::from(crate::u64_from_usize(index)), width))
}

/// Draws a random version 4 UUID.
pub(crate) fn random_uuid_v4() -> u128 {
    let mut bytes = random_bytes::<16>();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    u128::from_be_bytes(bytes)
}

/// Draws a random 64-bit value.
pub(crate) fn random_u64() -> u64 {
    u64::from_be_bytes(random_bytes::<8>())
}

/// Draws `N` fresh random bytes from the installed entropy source.
fn random_bytes<const N: usize>() -> [u8; N] {
    let mut bytes = [0_u8; N];
    crate::installed_entropy().fill(&mut bytes);
    bytes
}

/// Spells the low `5 * chars` bits of `value`, most significant first, as one
/// character for each 5 bits.
fn encode_base_32(value: u128, chars: usize) -> String {
    (0..chars)
        .rev()
        .map(|position| {
            let digit = u8::try_from((value >> (5 * position)) & 0x1f)
                .expect("a 5-bit value should fit in a byte");
            char::from(GENERATED_ID_ALPHABET[usize::from(digit)])
        })
        .collect()
}

/// Spells a 128-bit value as a generated ID body.
pub(crate) fn encode_generated_id_body(value: u128) -> String {
    encode_base_32(value, GENERATED_ID_BODY_BYTES)
}

/// Returns the 128-bit value that a generated ID body spells, or `None` when
/// `body` isn't a valid body.
pub(crate) fn decode_generated_id_body(body: &str) -> Option<u128> {
    if generated_id_body_error(body).is_some() {
        return None;
    }
    body.bytes().try_fold(0_u128, |value, byte| {
        let digit = GENERATED_ID_ALPHABET
            .iter()
            .position(|character| *character == byte)?;
        Some((value << 5) | u128::try_from(digit).ok()?)
    })
}

fn validate_generated_id(
    prefix: &'static str,
    value: &str,
) -> Result<(), GeneratedIdValidationError> {
    let expected_prefix = format!("{prefix}_");
    let Some(body) = value.strip_prefix(&expected_prefix) else {
        return Err(GeneratedIdValidationError::new(
            value,
            format!("must start with `{expected_prefix}`"),
        ));
    };
    match generated_id_body_error(body) {
        Some(reason) => Err(GeneratedIdValidationError::new(value, reason)),
        None => Ok(()),
    }
}

/// Returns why `body` isn't a generated ID body, or `None` when it is one.
fn generated_id_body_error(body: &str) -> Option<String> {
    if body.len() != GENERATED_ID_BODY_BYTES
        || !body
            .bytes()
            .all(|byte| GENERATED_ID_ALPHABET.contains(&byte))
    {
        return Some(format!(
            "body must be {GENERATED_ID_BODY_BYTES} characters of the lowercase Crockford base 32 \
             alphabet `0123456789abcdefghjkmnpqrstvwxyz`"
        ));
    }
    // The first character spells the two zero bits and the top three bits of
    // the UUID, so a character above `7` would spell a value wider than 128
    // bits.
    if !body.starts_with(|first: char| first <= '7') {
        return Some("body must start with a character from `0` through `7`".to_owned());
    }
    None
}

fn validate_namespace_id(value: &str) -> Result<(), NamespaceIdValidationError> {
    validate_id_grammar(value).map_err(|reason| NamespaceIdValidationError::new(value, reason))?;
    // System tooling (for example the object-store doctor probes) writes
    // under namespace slots that must never collide with user namespaces.
    if value.starts_with("loonfs-") {
        return Err(NamespaceIdValidationError::new(
            value,
            "the `loonfs-` prefix is reserved for LoonFS system namespaces",
        ));
    }
    Ok(())
}

fn validate_commit_id(value: &str) -> Result<(), CommitIdValidationError> {
    validate_id_grammar(value).map_err(|reason| CommitIdValidationError::new(value, reason))
}

/// Maximum name-key length in UTF-8 bytes
/// ([Names and paths](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#14-names-and-paths)), three times the display-name
/// cap, so every key derived from a valid name fits.
pub const MAX_NAME_KEY_BYTES: usize = 768;
const _: () = assert!(MAX_NAME_KEY_BYTES >= 3 * crate::path::MAX_DISPLAY_NAME_BYTES);
/// Maximum validated namespace and commit id length in UTF-8 bytes.
pub const MAX_ID_BYTES: usize = 128;

fn validate_name_key(value: &str) -> Result<(), NameKeyValidationError> {
    if value.is_empty() {
        return Err(NameKeyValidationError::new(value, "must not be empty"));
    }
    if value.contains('/') {
        return Err(NameKeyValidationError::new(value, "must not contain `/`"));
    }
    if matches!(value, "." | "..") {
        return Err(NameKeyValidationError::new(
            value,
            "must not be `.` or `..`",
        ));
    }
    if value.chars().any(|character| character.is_control()) {
        return Err(NameKeyValidationError::new(
            value,
            "must not contain control characters",
        ));
    }
    if value.len() > MAX_NAME_KEY_BYTES {
        // An oversized or hostile name must not ride along in error payloads that serialize onto the wire.
        return Err(NameKeyValidationError::new(
            "",
            format!("exceeds the maximum name key length of {MAX_NAME_KEY_BYTES} bytes"),
        ));
    }
    Ok(())
}

fn validate_id_grammar(value: &str) -> Result<(), String> {
    if value.is_empty() {
        return Err("must not be empty".to_owned());
    }
    if value.len() > MAX_ID_BYTES {
        return Err(format!("must be {MAX_ID_BYTES} bytes or fewer"));
    }
    if value.trim() != value {
        return Err("must not have leading or trailing whitespace".to_owned());
    }
    if matches!(value, "." | "..") {
        return Err("must not be `.` or `..`".to_owned());
    }

    let mut chars = value.chars();
    let first = chars
        .next()
        .expect("an ID that passed the empty check should have a first character");
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return Err("must start with a lowercase ASCII letter or digit".to_owned());
    }
    if !chars.all(is_allowed_id_tail_char) {
        return Err(
            "must contain only lowercase ASCII letters, digits, `.`, `_`, or `-`".to_owned(),
        );
    }

    Ok(())
}

fn is_allowed_id_tail_char(ch: char) -> bool {
    ch.is_ascii_lowercase() || ch.is_ascii_digit() || matches!(ch, '.' | '_' | '-')
}

string_id! {
    /// The durable ID of one namespace.
    ///
    /// Each namespace ID refers to one namespace lifetime, and it isn't a display name. Its
    /// serialized form is 1 to 128 lowercase ASCII letters, digits, dots, underscores, or hyphens,
    /// and it starts with a letter or digit. The `loonfs-` prefix is reserved for system use.
    NamespaceId,
    error = NamespaceIdValidationError,
    validate = validate_namespace_id,
    schema(
        // The `loonfs-` reservation stays in the description: a lookahead
        // would state it, but portable pattern dialects (RE2, most SDK
        // generators) reject lookaheads, so the pattern is the grammar only.
        pattern = r"^[a-z0-9][a-z0-9._-]{0,127}$",
        example = "demo"
    )
}

/// Most bytes one writer ID may contain.
pub const MAX_WRITER_ID_BYTES: usize = 256;

string_id! {
    /// The ID of a writer, which a manifest's writer block records when the
    /// writer claims a namespace.
    ///
    /// A server adds an ID that it generates at start, such as
    /// `srv_3s0drmj8em84yb4mnetqkz2j0x`, to a label that its operator sets,
    /// so each run of the server has its own writer ID. An embedded caller
    /// can supply the whole writer ID instead, and then two runs can use the
    /// same writer ID.
    WriterId,
    error = WriterIdValidationError,
    validate = |value: &str| {
        if value.trim().is_empty() {
            return Err(WriterIdValidationError::new(value, "must not be blank"));
        }
        if value.len() > MAX_WRITER_ID_BYTES {
            return Err(WriterIdValidationError::new(
                value,
                format!("must be {MAX_WRITER_ID_BYTES} bytes or fewer"),
            ));
        }
        Ok(())
    }
}

/// The prefix of the ID that [`WriterId::generate`] adds to a label.
const GENERATED_WRITER_ID_PREFIX: &str = "srv";

/// Most bytes of the label that [`WriterId::generate`] accepts: the writer ID
/// limit minus the hyphen and the generated ID that it adds.
pub const MAX_WRITER_ID_LABEL_BYTES: usize =
    MAX_WRITER_ID_BYTES - 1 - GENERATED_WRITER_ID_PREFIX.len() - 1 - GENERATED_ID_BODY_BYTES;

impl WriterId {
    /// Generates the writer ID of one run of a host from `label`, a hyphen,
    /// and a generated ID with the prefix `srv`, such as
    /// `loonfs-server-1-srv_3s0drmj8em84yb4mnetqkz2j0x`.
    ///
    /// Two hosts started with one label, or one host after a restart, get
    /// different writer IDs, so a manifest's writer block identifies the run
    /// that claimed the namespace. Fails when `label` is longer than
    /// [`MAX_WRITER_ID_LABEL_BYTES`].
    pub fn generate(label: &WriterId) -> Result<Self, WriterIdValidationError> {
        let label = label.as_str();
        if label.len() > MAX_WRITER_ID_LABEL_BYTES {
            return Err(WriterIdValidationError::new(
                label,
                format!(
                    "must be {MAX_WRITER_ID_LABEL_BYTES} bytes or fewer, because a generated ID \
                     is added to it"
                ),
            ));
        }
        Self::parse(format!(
            "{label}-{}",
            generated_id(GENERATED_WRITER_ID_PREFIX)
        ))
    }
}

string_id! {
    /// An opaque token for one version of a parent and name binding.
    BindingVersion,
    error = BindingVersionValidationError,
    validate = |value: &str| {
        if value.is_empty() {
            return Err(BindingVersionValidationError::new(value, "must not be empty"));
        }
        if !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_')
        {
            return Err(BindingVersionValidationError::new(
                value,
                "must contain only base64url characters, without padding",
            ));
        }
        Ok(())
    },
    schema(pattern = r"^[A-Za-z0-9_-]+$")
}

string_id! {
    /// The client's idempotency key for one logical commit.
    ///
    /// Reuse the same commit ID when you retry the same request. A commit ID is 1 to 128 lowercase
    /// ASCII letters, digits, dots, underscores, or hyphens, and it starts with a letter or digit.
    /// Generated commit IDs have the form `cmt_` followed by 26 lowercase Crockford base 32
    /// characters, but callers can supply any value that follows these rules.
    CommitId,
    error = CommitIdValidationError,
    validate = validate_commit_id,
    schema(
        pattern = r"^[a-z0-9][a-z0-9._-]{0,127}$",
        example = "cmt_7kn71d9dq885x91hejz3gvf9p0"
    )
}

impl NamespaceId {
    /// Generates a valid random namespace ID.
    pub fn generate() -> Self {
        Self(generated_id("ns"))
    }
}

impl CommitId {
    /// Generates a valid random commit id.
    pub fn generate() -> Self {
        Self(generated_id("cmt"))
    }
}

string_id! {
    /// The durable ID of one snapshot.
    ///
    /// A snapshot ID uses the spelling of every generated ID: `snp_` and the 26-character
    /// body. The high 64 bits of the body's 128 bits are the number of the manifest that the
    /// snapshot keeps, and the low 64 bits are random.
    SnapshotId,
    error = GeneratedIdValidationError,
    validate = validate_snapshot_id,
    schema(
        pattern = r"^snp_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "snp_0000000000000tfy68ekkbj6bx"
    )
}

impl SnapshotId {
    /// Generates a new snapshot ID for the given manifest number.
    pub fn generate(manifest_no: ManifestNo) -> Self {
        let bits = (u128::from(manifest_no.0) << 64) | u128::from(random_u64());
        Self::parse(format!("snp_{}", encode_generated_id_body(bits)))
            .expect("the snapshot's manifest number should be valid")
    }

    /// Returns the manifest number encoded in this id.
    pub fn manifest_no(&self) -> ManifestNo {
        snapshot_manifest_no(&self.0).expect("a snapshot id should contain a manifest number")
    }
}

/// Returns the manifest number that a snapshot ID spells, or `None` when `value` isn't a
/// snapshot ID.
fn snapshot_manifest_no(value: &str) -> Option<ManifestNo> {
    let bits = decode_generated_id_body(value.strip_prefix("snp_")?)?;
    let number = u64::try_from(bits >> 64).ok()?;
    ManifestNo::parse(number).ok().filter(|number| number.0 > 0)
}

fn validate_snapshot_id(value: &str) -> Result<(), GeneratedIdValidationError> {
    if snapshot_manifest_no(value).is_none() {
        return Err(GeneratedIdValidationError::new(
            value,
            "must be `snp_` followed by 26 lowercase Crockford base 32 characters, the first \
             from `0` through `7`, whose high 64 bits are a positive manifest number"
                .to_owned(),
        ));
    }
    Ok(())
}

string_id! {
    /// The ID of one pool, the set of namespaces that share one set of content objects. See
    /// [Pools](https://github.com/loonfs/loonfs/blob/main/docs/design/pools.md).
    PoolId,
    prefix = "pool",
    schema(
        pattern = r"^pool_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "pool_3s0drmj8em84yb4mnetqkz2j0x"
    )
}

string_id! {
    /// The durable ID of one upload session.
    UploadId,
    prefix = "upl",
    schema(
        pattern = r"^upl_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "upl_2dhwp939xk9r7srv8t5cz5yw4c"
    )
}

string_id! {
    /// The random ID of a content chain. An append can extend the chain without changing its ID.
    ContentId,
    prefix = "con",
    schema(
        pattern = r"^con_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "con_4z59p0wjvx9a8b2frdhhf6mat1"
    )
}

impl ContentId {
    /// Builds the content ID whose 128-bit value is `bytes`, most
    /// significant byte first.
    pub fn from_be_bytes(bytes: [u8; 16]) -> Self {
        Self(format!(
            "con_{}",
            encode_generated_id_body(u128::from_be_bytes(bytes))
        ))
    }

    /// Returns the ID's 128-bit value as 16 bytes, most significant first,
    /// which a binary encoding stores in place of the 26-character body.
    ///
    /// The body's alphabet is in byte order, so the byte order of two IDs'
    /// bytes is the order of their bodies.
    pub fn to_be_bytes(&self) -> [u8; 16] {
        decode_generated_id_body(self.body())
            .expect("a validated content ID should have a valid body")
            .to_be_bytes()
    }
}

string_id! {
    /// The random identity of one span object, a content object that stores
    /// one byte range of a chain.
    ///
    /// Every write of a span object generates a new ID, so two writers of the
    /// same bytes of a chain write two objects, and each layout reads the object
    /// that its own extent lists.
    SpanObjectId,
    prefix = "span",
    schema(
        pattern = r"^span_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "span_1q8yd3a2gxmz0w4pke6tcv5rhb"
    )
}

string_id! {
    /// Durable id for one metadata segment.
    MetadataSegmentId,
    prefix = "seg"
}

string_id! {
    /// The random ID of one manifest put. Every put generates a new ID, so
    /// two puts of the same manifest content store different bytes (see
    /// [Conflicting and unknown installations](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#93-conflicting-and-unknown-installations)).
    PublicationId,
    prefix = "pub"
}

string_id! {
    /// Identifies one streaming metadata compaction job for log correlation only.
    MetadataCompactionId,
    prefix = "cmp"
}

string_id! {
    /// The random ID of one build result object, which a builder generates
    /// when it writes the result.
    BuildId,
    prefix = "bld",
    schema(
        pattern = r"^bld_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "bld_5h2wq8n4k7x9c3v6m1r0t8b2zd"
    )
}

string_id! {
    /// Durable id for one extension segment file.
    ExtensionSegmentId,
    prefix = "xseg"
}

/// Most bytes one extension name may contain.
pub const MAX_EXTENSION_NAME_BYTES: usize = 64;

string_id! {
    /// The name of an extension, such as `grep`, which keys the extension's entry in a
    /// namespace manifest and is part of the key of each of the extension's objects.
    ///
    /// A name is 1 to 64 lowercase ASCII letters, digits, or underscores, and it starts with a
    /// letter.
    ExtensionName,
    error = ExtensionNameValidationError,
    validate = validate_extension_name
}

fn validate_extension_name(value: &str) -> Result<(), ExtensionNameValidationError> {
    if value.len() > MAX_EXTENSION_NAME_BYTES {
        return Err(ExtensionNameValidationError::new(
            "",
            format!("must be {MAX_EXTENSION_NAME_BYTES} bytes or fewer"),
        ));
    }
    let mut bytes = value.bytes();
    if !bytes.next().is_some_and(|first| first.is_ascii_lowercase()) {
        return Err(ExtensionNameValidationError::new(
            value,
            "must start with a lowercase ASCII letter",
        ));
    }
    if !bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_') {
        return Err(ExtensionNameValidationError::new(
            value,
            "must contain only lowercase ASCII letters, digits, or `_`",
        ));
    }
    Ok(())
}

string_id! {
    /// The ID of one run of the store contract probe.
    ///
    /// The probe stores its temporary objects under a key prefix that includes this ID.
    ProbeId,
    prefix = "probe",
    schema(
        pattern = r"^probe_[0-7][0-9a-hjkmnp-tv-z]{25}$",
        example = "probe_3w7td1ypsd9hq8m3rv7nf7s6hb"
    )
}

string_id! {
    /// The directory entry key that LoonFS derives from a display name.
    ///
    /// Use the name key for exact name preconditions, and use the display name for the spelling
    /// that users see.
    NameKey,
    error = NameKeyValidationError,
    validate = validate_name_key,
    schema(example = "report.txt")
}

impl NameKey {
    /// Computes the lookup key for a display name.
    ///
    /// Every key fits [`MAX_NAME_KEY_BYTES`]: normalization and case folding
    /// expand a code point at most threefold in bytes, and a display name has
    /// at most [`crate::path::MAX_DISPLAY_NAME_BYTES`].
    pub fn for_display_name(display_name: &crate::DisplayName) -> Self {
        Self(crate::name_key_for_display_name(display_name.as_str()))
    }
}

/// Maximum value for an ordinal exposed through the API.
///
/// This is `2^53 - 1`, the largest integer JSON clients can represent
/// without losing precision.
pub const MAX_PUBLIC_INTEGER: u64 = 9_007_199_254_740_991;

/// Returned when an ordinal is outside its type's range, which runs from the
/// type's minimum through [`MAX_PUBLIC_INTEGER`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublicOrdinalRangeError {
    /// The smallest value that the type accepts.
    pub minimum: u64,
}

impl fmt::Display for PublicOrdinalRangeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "must be an integer from {} through {MAX_PUBLIC_INTEGER}",
            self.minimum
        )
    }
}

impl std::error::Error for PublicOrdinalRangeError {}

/// Returns the next ordinal, or `None` if the value is already at the limit.
pub fn next_public_ordinal(current: u64) -> Option<u64> {
    current
        .checked_add(1)
        .filter(|next| *next <= MAX_PUBLIC_INTEGER)
}

numeric_id! {
    /// The number of one revision of a file's content.
    RevisionNo,
    public_ordinal,
    schema_description = "The number of one revision of a file's content. It increases with every new revision of the file, whether from a put, an append, a replacing copy, or a restore."
}

numeric_id! {
    /// The sequence number of one namespace commit.
    ///
    /// Commits become visible in the order of these numbers.
    CommitSeq,
    public_ordinal,
    schema_description = "The sequence number of one namespace commit. Commits become visible in the order of these numbers."
}

numeric_id! {
    /// Contiguous WAL object number within one namespace.
    WalNo,
    public_ordinal,
    schema_description = "Contiguous WAL object number within one namespace."
}

numeric_id! {
    /// The number of one of a namespace's manifests. Later manifests have higher numbers.
    ///
    /// The manifest number can increase when metadata changes, even if no namespace commit is
    /// written.
    ManifestNo,
    public_ordinal,
    schema_description = "The number of one of a namespace's manifests. Later manifests have higher numbers, and the number can increase when metadata changes, even if no namespace commit is written."
}

numeric_id! {
    /// The number of one run among the runs that a manifest lists.
    ///
    /// A run is the set of segments that one producer wrote together. The namespace manifest and
    /// the grep manifest each keep their own increasing counter, so a run number means nothing
    /// outside the manifest that assigned it.
    RunNo,
    public_ordinal,
    schema_description = "The number of one run among the runs that a manifest lists. A run is the set of segments that one producer wrote together."
}

numeric_id! {
    /// The number of one change of an extension's entry in a namespace's manifests.
    ///
    /// An extension's first entry has change number 1, and each install of a change publishes
    /// the entry with the number one higher than the entry that the change replaces. Every
    /// other publication copies the entry with its number.
    ExtensionChangeNo,
    public_ordinal,
    minimum = 1,
    schema_description = "The number of one change of an extension's entry in a namespace's manifests. An extension's first entry has change number 1, and each install of a change publishes the entry with the number one higher than the entry that the change replaces."
}

numeric_id! {
    /// The counter that LoonFS uses to reject writes from an older writer.
    WriterEpoch,
    public_ordinal,
    schema_description = "The counter that LoonFS uses to reject writes from an older writer."
}

#[cfg(test)]
mod tests {
    use super::{
        next_public_ordinal, BindingVersion, CommitId, CommitSeq, ContentId, ExtensionChangeNo,
        ManifestNo, MetadataSegmentId, NameKey, NamespaceId, PoolId, RevisionNo, RunNo, SnapshotId,
        UploadId, WalNo, WriterEpoch, WriterId, MAX_PUBLIC_INTEGER,
    };
    use crate::AttributesRevisionNo;
    use std::collections::BTreeSet;

    #[test]
    fn public_ordinal_advancement_accepts_the_maximum_and_rejects_the_next_value() {
        assert_eq!(
            next_public_ordinal(MAX_PUBLIC_INTEGER - 1),
            Some(MAX_PUBLIC_INTEGER)
        );
        assert_eq!(next_public_ordinal(MAX_PUBLIC_INTEGER), None);
    }

    #[test]
    fn public_ordinal_inputs_must_fit_the_json_safe_integer_range() {
        macro_rules! assert_range {
            ($type:ty) => {{
                let constructed = <$type>::parse(MAX_PUBLIC_INTEGER)
                    .expect("construct the maximum public ordinal");
                assert_eq!(constructed.0, MAX_PUBLIC_INTEGER);

                let construction_error = <$type>::parse(MAX_PUBLIC_INTEGER + 1)
                    .expect_err("reject a value above the public limit");
                assert_eq!(
                    construction_error.to_string(),
                    "must be an integer from 0 through 9007199254740991"
                );

                let maximum = serde_json::from_str::<$type>(&MAX_PUBLIC_INTEGER.to_string())
                    .expect("deserialize the maximum public ordinal");
                assert_eq!(maximum.0, MAX_PUBLIC_INTEGER);

                let error = serde_json::from_str::<$type>(&(MAX_PUBLIC_INTEGER + 1).to_string())
                    .expect_err("ordinal above the public range");
                assert!(
                    error
                        .to_string()
                        .contains("must be an integer from 0 through 9007199254740991"),
                    "unexpected range error: {error}"
                );
            }};
        }

        assert_eq!(RevisionNo::parse(0), Ok(RevisionNo(0)));
        assert_range!(RevisionNo);
        assert_range!(CommitSeq);
        assert_range!(AttributesRevisionNo);
        assert_range!(ManifestNo);
        assert_range!(WalNo);
        assert_range!(RunNo);
        assert_range!(WriterEpoch);
    }

    /// Checks that a change number below its minimum of 1 is rejected by
    /// `parse` as it is on the wire, with the type's own range in the error.
    #[test]
    fn a_change_number_below_its_minimum_is_rejected_by_parse_and_on_the_wire() {
        let error = ExtensionChangeNo::parse(0).expect_err("zero is no change number");
        assert_eq!(
            error.to_string(),
            "must be an integer from 1 through 9007199254740991"
        );
        let wire = serde_json::from_str::<ExtensionChangeNo>("0").expect_err("zero on the wire");
        assert!(wire.to_string().contains(&error.to_string()), "{wire}");
        assert_eq!(ExtensionChangeNo::parse(1), Ok(ExtensionChangeNo(1)));
        assert_eq!(
            ExtensionChangeNo::parse(MAX_PUBLIC_INTEGER),
            Ok(ExtensionChangeNo(MAX_PUBLIC_INTEGER))
        );
    }

    #[test]
    fn namespace_id_parse_accepts_allowed_grammar() {
        let long_id = format!("a{}", "b".repeat(127));
        for value in ["demo", "demo-1", "demo_1", "demo.v1", &long_id] {
            let parsed = NamespaceId::parse(value).expect("valid namespace_id");
            assert_eq!(parsed.as_str(), value);
        }
    }

    #[test]
    fn namespace_id_parse_rejects_invalid_values() {
        let long_id = format!("a{}", "b".repeat(128));
        for value in [
            "", "/", "a/b", ".", "..", " demo", "demo ", "demo\n", "demo?", "demo#", "demo%",
            "Demo", &long_id,
        ] {
            NamespaceId::parse(value)
                .expect_err(&format!("expected invalid namespace_id {value:?}"));
        }
    }

    #[test]
    fn namespace_id_parse_rejects_reserved_system_prefix() {
        NamespaceId::parse("loonfs-doctor-abc")
            .expect_err("the reserved `loonfs-` prefix should be rejected");
        NamespaceId::parse("loonfs-").expect_err("the bare reserved prefix should be rejected");
        // The reservation is a prefix rule, not a substring rule.
        assert_eq!(
            NamespaceId::parse("my-loonfs-notes")
                .expect("non-prefixed use is allowed")
                .as_str(),
            "my-loonfs-notes"
        );
        // Commit ids share the base grammar but not the reservation.
        assert!(CommitId::parse("loonfs-retry-1").is_ok());
    }

    #[test]
    fn writer_id_rejects_blank_and_oversized_text() {
        for value in ["", " ", "\n", " \t "] {
            WriterId::parse(value).expect_err(&format!("accepted {value:?}"));
        }
        WriterId::parse("w".repeat(super::MAX_WRITER_ID_BYTES)).expect("the limit is inclusive");
        assert_eq!(
            WriterId::parse("w".repeat(super::MAX_WRITER_ID_BYTES + 1))
                .expect_err("over the limit")
                .reason(),
            "must be 256 bytes or fewer"
        );
    }

    #[test]
    fn binding_version_requires_nonempty_unpadded_base64url() {
        for value in ["", "YWJj=", "a+b", "a/b", "a.b", "a b"] {
            BindingVersion::parse(value).expect_err(&format!("accepted {value:?}"));
        }
        for value in ["0", "0123456789abcdef", "AZaz09-_"] {
            assert_eq!(
                BindingVersion::parse(value)
                    .expect("valid binding version")
                    .as_str(),
                value
            );
        }
    }

    #[test]
    fn identity_try_from_validates_values() {
        assert_eq!(
            NamespaceId::try_from("demo")
                .expect("valid namespace id")
                .as_str(),
            "demo"
        );
        assert_eq!(
            CommitId::try_from("commit-1")
                .expect("valid commit id")
                .as_str(),
            "commit-1"
        );
        assert_eq!(
            SnapshotId::try_from("snp_0000000000000g000000000001")
                .expect("valid snapshot id")
                .as_str(),
            "snp_0000000000000g000000000001"
        );
        assert_eq!(
            NameKey::try_from("report.txt".to_owned())
                .expect("valid name key")
                .as_str(),
            "report.txt"
        );

        NamespaceId::try_from("invalid/name")
            .expect_err("a namespace ID with a slash should be rejected");
        CommitId::try_from("invalid/name")
            .expect_err("a commit ID with a slash should be rejected");
        SnapshotId::try_from("snp_0000000000000g00000000000u")
            .expect_err("a snapshot ID with a character outside the alphabet should be rejected");
        NameKey::try_from("a/b").expect_err("a name key with a slash should be rejected");
    }

    #[test]
    fn identity_deserialize_validates_values() {
        let namespace_id: NamespaceId =
            serde_json::from_str(r#""demo""#).expect("valid namespace id json");
        assert_eq!(namespace_id.as_str(), "demo");
        let commit_id: CommitId =
            serde_json::from_str(r#""commit-1""#).expect("valid commit id json");
        assert_eq!(commit_id.as_str(), "commit-1");
        let snapshot_id: SnapshotId = serde_json::from_str(r#""snp_0000000000000g000000000001""#)
            .expect("valid snapshot id json");
        assert_eq!(snapshot_id.as_str(), "snp_0000000000000g000000000001");

        let namespace_error = serde_json::from_str::<NamespaceId>(r#""invalid/name""#)
            .expect_err("invalid namespace id json");
        assert!(namespace_error.to_string().contains("namespace_id"));
        let commit_error = serde_json::from_str::<CommitId>(r#""invalid/name""#)
            .expect_err("invalid commit id json");
        assert!(commit_error.to_string().contains("commit_id"));
        let snapshot_id_error =
            serde_json::from_str::<SnapshotId>(r#""snp_0000000000000g00000000000u""#)
                .expect_err("invalid snapshot id json");
        assert!(snapshot_id_error.to_string().contains("generated id"));
    }

    #[test]
    fn generated_upload_wal_metadata_segment_and_snapshot_ids_reject_hyphenated_ids() {
        assert!(UploadId::parse("upl_00000000000000000000000001").is_ok());
        assert!(MetadataSegmentId::parse("seg_00000000000000000000000001").is_ok());
        assert!(SnapshotId::parse("snp_0000000000000g000000000001").is_ok());
        SnapshotId::parse("snp_00000000000000000001-00000000000000000000000001")
            .expect_err("a hyphenated snapshot ID should be rejected");
        UploadId::parse(["upl", "123"].join("-"))
            .expect_err("a hyphenated upload ID should be rejected");
        // The two positional families are told apart by their prefix, never
        // by context.
        MetadataSegmentId::parse(["seg", "123"].join("-"))
            .expect_err("a hyphenated segment ID should be rejected");
        SnapshotId::parse(["chk", "123"].join("-"))
            .expect_err("a snapshot ID with another prefix should be rejected");
    }

    #[test]
    fn generated_runtime_ids_spell_version_4_uuids_in_base_32() {
        assert_eq!(
            super::encode_base_32(0x7903_7149_21d4_413c_b252_aed5_e7f1_481d, 26),
            "3s0drmj8em84yb4mnetqkz2j0x"
        );
        assert_eq!(
            super::encode_base_32(u128::MAX, 26),
            "7zzzzzzzzzzzzzzzzzzzzzzzzz"
        );
        let upload_id = UploadId::generate();
        let metadata_segment_id = MetadataSegmentId::generate();
        let snapshot_id = SnapshotId::generate(ManifestNo(1));

        assert_generated_id_shape(upload_id.as_str(), "upl");
        assert_generated_id_shape(metadata_segment_id.as_str(), "seg");
        assert_eq!(
            super::generated_id_body_prefixes(0).collect::<Vec<_>>(),
            [""]
        );
        assert_eq!(
            super::generated_id_body_prefixes(1).collect::<Vec<_>>(),
            ["0", "1", "2", "3", "4", "5", "6", "7"]
        );
        let prefixes: Vec<_> = super::generated_id_body_prefixes(2).collect();
        assert_eq!(prefixes.len(), 256);
        assert!(prefixes.is_sorted());
        assert_eq!(
            prefixes
                .iter()
                .filter(|prefix| upload_id.as_str()[4..].starts_with(prefix.as_str()))
                .count(),
            1
        );
        assert_eq!(snapshot_id.manifest_no(), ManifestNo(1));
        assert!(UploadId::parse(upload_id.as_str()).is_ok());
        assert!(MetadataSegmentId::parse(metadata_segment_id.as_str()).is_ok());
        assert!(SnapshotId::parse(snapshot_id.as_str()).is_ok());
    }

    #[test]
    fn snapshot_ids_order_and_validate_their_manifest_numbers() {
        let first = SnapshotId::parse("snp_0000000000004zzzzzzzzzzzzz").expect("snapshot");
        let second = SnapshotId::parse("snp_00000000000050000000000000").expect("snapshot");
        assert!(first < second);
        assert_eq!(second.manifest_no(), ManifestNo(10));
        let decoded: SnapshotId =
            serde_json::from_str(&serde_json::to_string(&second).expect("serialize snapshot id"))
                .expect("decode snapshot id");
        assert_eq!(decoded, second);
        for invalid in [
            "snp_00000000000000000000000000".to_owned(),
            format!(
                "snp_{}",
                super::encode_generated_id_body(u128::from(MAX_PUBLIC_INTEGER + 1) << 64)
            ),
            "snp_0000000000000G000000000001".to_owned(),
            "snp_1".to_owned(),
            "snp_0000000000000g0000000000001".to_owned(),
            "snp_8000000000000g000000000001".to_owned(),
        ] {
            SnapshotId::parse(&invalid).expect_err(&format!("{invalid} should be rejected"));
        }
    }

    #[test]
    fn generated_content_and_pool_ids_are_unique() {
        let mut ids = BTreeSet::new();
        for _ in 0..512 {
            let content_id = ContentId::generate();
            assert_generated_id_shape(content_id.as_str(), "con");
            let pool_id = PoolId::generate();
            assert_generated_id_shape(pool_id.as_str(), "pool");
            assert_eq!(PoolId::parse(pool_id.as_str()).as_ref(), Ok(&pool_id));
            for id in [content_id.to_string(), pool_id.to_string()] {
                assert!(ids.insert(id.clone()), "generated duplicate id {id}");
            }
        }
    }

    #[test]
    fn pool_id_parse_requires_the_generated_id_shape() {
        let pool_id = PoolId::parse("pool_3s0drmj8em84yb4mnetqkz2j0x").expect("valid pool ID");
        assert_eq!(pool_id.body(), "3s0drmj8em84yb4mnetqkz2j0x");
        for invalid in [
            "con_3s0drmj8em84yb4mnetqkz2j0x",
            "pol_3s0drmj8em84yb4mnetqkz2j0x",
            "pool_3S0DRMJ8EM84YB4MNETQKZ2J0X",
            "pool_8s0drmj8em84yb4mnetqkz2j0x",
            "pool_3s0drmj8em84yb4mnetqkz2j0",
            "pool_3s0drmj8em84yb4mnetqkz2j0u",
        ] {
            PoolId::parse(invalid).expect_err(invalid);
        }
    }

    #[test]
    fn content_id_parse_requires_the_generated_id_shape() {
        for valid in [
            "con_3s0drmj8em84yb4mnetqkz2j0x",
            "con_7zzzzzzzzzzzzzzzzzzzzzzzzz",
        ] {
            assert!(ContentId::parse(valid).is_ok(), "{valid}");
        }
        for invalid in [
            "upl_3s0drmj8em84yb4mnetqkz2j0x",
            "con_3S0DRMJ8EM84YB4MNETQKZ2J0X",
            "con_8s0drmj8em84yb4mnetqkz2j0x",
            "con_3s0drmj8em84yb4mnetqkz2j0",
            "con_3s0drmj8em84yb4mnetqkz2j0xx",
            "con_3s0drmj8em84yb4mnetqkz2j0i",
            "con_3s0drmj8em84yb4mnetqkz2j0u",
            "con_0123456789abcdef0123456789abcdef",
        ] {
            ContentId::parse(invalid).expect_err(invalid);
        }
    }

    #[test]
    fn content_id_bytes_round_trip_and_sort_like_the_bodies() {
        let ids = [
            "con_00000000000000000000000000",
            "con_00000000000000000000000001",
            "con_3s0drmj8em84yb4mnetqkz2j0x",
            "con_7zzzzzzzzzzzzzzzzzzzzzzzzz",
        ]
        .map(|id| ContentId::parse(id).expect("valid content ID"));
        for id in &ids {
            assert_eq!(&ContentId::from_be_bytes(id.to_be_bytes()), id);
        }
        assert_eq!(ids[1].to_be_bytes(), 1_u128.to_be_bytes());
        assert_eq!(ids[3].to_be_bytes(), u128::MAX.to_be_bytes());
        assert!(ids
            .windows(2)
            .all(|pair| pair[0].to_be_bytes() < pair[1].to_be_bytes()));
    }

    fn assert_generated_id_shape(value: &str, prefix: &str) {
        let expected_prefix = format!("{prefix}_");
        let body = value
            .strip_prefix(&expected_prefix)
            .expect("generated id prefix");
        let uuid = body.bytes().fold(0_u128, |uuid, byte| {
            let digit = super::GENERATED_ID_ALPHABET
                .iter()
                .position(|candidate| *candidate == byte)
                .expect("a base 32 character");
            (uuid << 5) | digit as u128
        });
        assert_eq!(super::encode_base_32(uuid, 26), body);
        assert_eq!((uuid >> 76) & 0xf, 4, "version 4: {value}");
        assert_eq!((uuid >> 62) & 0x3, 0b10, "RFC 9562 variant: {value}");
    }

    #[test]
    fn name_key_parse_rejects_invalid_values() {
        assert_eq!(
            NameKey::parse("").expect_err("empty").reason(),
            "must not be empty"
        );
        assert_eq!(
            NameKey::parse("a/b").expect_err("slash").reason(),
            "must not contain `/`"
        );
        assert_eq!(
            NameKey::parse(".").expect_err("dot").reason(),
            "must not be `.` or `..`"
        );
        assert_eq!(
            NameKey::parse("a\u{0}b").expect_err("control").reason(),
            "must not contain control characters"
        );
        NameKey::parse("k".repeat(super::MAX_NAME_KEY_BYTES)).expect("cap is inclusive");
        assert_eq!(
            NameKey::parse("k".repeat(super::MAX_NAME_KEY_BYTES + 1))
                .expect_err("over cap")
                .reason(),
            "exceeds the maximum name key length of 768 bytes"
        );
    }
}
