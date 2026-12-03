//! The build result object, which a builder writes and the namespace's
//! writer reads to install the result
//! ([Streaming compaction](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#104-streaming-compaction)).

use crate::control::ManifestRef;
use crate::envelope::{EncodedEnvelope, EnvelopeCodecError, VerifiedEnvelope};
use crate::manifest::{
    ExtensionSegmentRef, MetadataSegmentRef, RunTier, MAX_NAMESPACE_MANIFEST_BYTES,
};
use crate::metadata_rows::MetadataFamilyGroup;
use crate::{BuildId, ExtensionChangeNo, ExtensionName, ExtensionSegmentId, RunNo};
use serde::{Deserialize, Serialize};

/// Version 1 is a zstd-compressed JSON envelope document that contains the
/// payload as a raw JSON fragment.
///
/// `payload_digest` covers the fragment's exact bytes.
pub const BUILD_RESULT_FORMAT_VERSION: u32 = 1;

/// The envelope discriminator of a build result object.
pub const BUILD_RESULT_KIND: &str = "build_result";

/// Largest decompressed build result document allowed by [Control and
/// manifest
/// payloads](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#a4-control-and-manifest-payloads).
///
/// A compaction unit's result lists input descriptors that one manifest
/// lists and output descriptors that the manifest after the install lists,
/// and an extension's result lists segments that the entry after the install
/// lists. Each of those manifests is at most
/// [`MAX_NAMESPACE_MANIFEST_BYTES`], so the result of a unit that an install
/// can publish is within twice that limit.
pub const MAX_BUILD_RESULT_BYTES: usize = 2 * MAX_NAMESPACE_MANIFEST_BYTES;

/// The body of one build result object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BuildResultPayload {
    /// The ID in the object's key.
    pub build_id: BuildId,
    /// The build result.
    pub build: StoredBuild,
}

/// A build result as its object stores it.
///
/// The result records the manifest that the build planned from, its inputs
/// and its outputs. A compaction unit's result also records the tier that the
/// build planned its output for. A result records no time, floor or run
/// number.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StoredBuild {
    /// A metadata compaction unit's result.
    Compaction {
        /// The reference of the manifest that the build planned from, whose `head_seq` a base
        /// output is placed at.
        planned_from: ManifestRef,
        /// The family group that the unit compacted.
        group: MetadataFamilyGroup,
        /// The tier that the build planned its output for. It's `base` when the build's window
        /// included the group's oldest run in the manifest that the build planned from, so the
        /// build dropped the rows that a base may drop, and `delta` otherwise.
        planned_tier: RunTier,
        /// The input runs, in compaction order.
        input_runs: Vec<RunNo>,
        /// The descriptors of the group's segments in the input runs, as the manifest that the
        /// build planned from lists them, which the manifest that the install publishes over
        /// must still list.
        input_segments: Vec<MetadataSegmentRef>,
        /// The descriptors of the output segments, which the build wrote with fresh IDs. Each
        /// records the namespace as its owner.
        output_segments: Vec<MetadataSegmentRef>,
    },
    /// An extension's result, such as grep's, which lists its changes to the extension's entry
    /// against the change number of the entry that the build started from.
    Extension {
        /// The reference of the manifest that the build planned from.
        planned_from: ManifestRef,
        /// The extension's name, such as `grep`.
        name: ExtensionName,
        /// The change number of the extension's entry in the manifest that the build planned
        /// from, which the entry of the manifest that the install publishes over must still
        /// have. It's absent when that manifest has no entry for the extension, and then that
        /// manifest must have none either.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        started_from_change_no: Option<ExtensionChangeNo>,
        /// The version of the extension's format of the entry after the change.
        format_version: u32,
        /// The entry's members after the change other than `format_version`, `change_no` and `runs`,
        /// which only the extension interprets.
        state: serde_json::Map<String, serde_json::Value>,
        /// The entry's runs after the change, in the extension's list order. A run of the
        /// starting entry that this list doesn't include is removed.
        runs: Vec<ExtensionRunChange>,
    },
}

/// One run of an extension's entry after a change, which the change either keeps as the
/// starting entry lists it or lists segment by segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionRunChange {
    /// A run that the change leaves exactly as the starting entry lists it, by its number.
    Kept {
        /// The run's number in the starting entry.
        run_no: RunNo,
    },
    /// A run that the change adds, or whose level or segments it changes.
    Listed {
        /// The run's number, which identifies the run among the entry's runs.
        run_no: RunNo,
        /// The run's level, which only the extension interprets.
        level: u32,
        /// The run's segments after the change, in the extension's list order. A kept segment
        /// takes about 60 bytes.
        segments: Vec<ExtensionSegmentChange>,
    },
}

impl ExtensionRunChange {
    /// Returns the number of the run.
    pub fn run_no(&self) -> RunNo {
        match self {
            Self::Kept { run_no } | Self::Listed { run_no, .. } => *run_no,
        }
    }
}

/// One segment of a run that an extension's change lists, which the change either keeps from
/// the starting entry's run of the same number or adds.
///
/// The added segments are the result's outputs, so an install checks each of them with a HEAD
/// and no other segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExtensionSegmentChange {
    /// A segment that the starting entry's run of the same number lists, by its ID.
    Kept {
        /// The segment's ID in the starting entry's run.
        segment_id: ExtensionSegmentId,
    },
    /// A segment that the change adds to the run, which the build wrote with a fresh ID and
    /// whose descriptor records the namespace as its owner.
    Added(ExtensionSegmentRef),
}

/// A build result decoded through its checked durable codec.
pub type BuildResultEnvelope = VerifiedEnvelope<BuildResultPayload>;

/// Encodes a build result once into a JSON envelope document, with the
/// payload's checksum, and compresses the document.
///
/// [`EncodedEnvelope::document_bytes`] is the JSON document's length, which
/// [`MAX_BUILD_RESULT_BYTES`] limits.
pub fn encode_build_result_json(
    payload: BuildResultPayload,
) -> Result<EncodedEnvelope<BuildResultPayload>, EnvelopeCodecError> {
    let encoded = crate::envelope::encode_json_envelope(
        BUILD_RESULT_KIND,
        BUILD_RESULT_FORMAT_VERSION,
        payload,
    )?;
    let bytes = crate::envelope::compress_document(&encoded.bytes)?;
    Ok(EncodedEnvelope { bytes, ..encoded })
}

/// Decodes and verifies a durable zstd-compressed build result envelope.
///
/// Decoding fails for invalid compression or JSON, a document longer than
/// [`MAX_BUILD_RESULT_BYTES`], the wrong kind or version, a checksum
/// mismatch, or an invalid payload.
pub fn decode_build_result_json(bytes: &[u8]) -> Result<BuildResultEnvelope, EnvelopeCodecError> {
    decode_build_result_json_with_limit(bytes, MAX_BUILD_RESULT_BYTES)
}

fn decode_build_result_json_with_limit(
    bytes: &[u8],
    limit: usize,
) -> Result<BuildResultEnvelope, EnvelopeCodecError> {
    let Some(document) = crate::envelope::decompress_document(bytes, limit)? else {
        return Err(EnvelopeCodecError::DocumentTooLarge {
            kind: BUILD_RESULT_KIND,
            max_bytes: limit,
        });
    };
    crate::envelope::decode_json_envelope(&document, BUILD_RESULT_FORMAT_VERSION, |found| {
        crate::envelope::ensure_kind(BUILD_RESULT_KIND, found)
    })
}

#[cfg(test)]
mod tests {
    use super::{
        decode_build_result_json, decode_build_result_json_with_limit, encode_build_result_json,
        BuildResultPayload, ExtensionRunChange, ExtensionSegmentChange, StoredBuild,
    };
    use crate::control::ManifestRef;
    use crate::envelope::EnvelopeCodecError;
    use crate::manifest::RunTier;
    use crate::metadata_rows::MetadataFamilyGroup;
    use crate::{
        BuildId, CommitSeq, ExtensionChangeNo, ExtensionName, ExtensionSegmentId, ManifestNo,
        NamespaceId, RunNo,
    };
    use std::assert_matches;

    fn planned_from() -> ManifestRef {
        ManifestRef {
            owner_namespace_id: NamespaceId::parse("builds").expect("namespace"),
            manifest_no: ManifestNo(7),
            head_seq: CommitSeq(41),
            payload_digest: crate::sha256_digest(b"manifest"),
        }
    }

    fn compaction() -> StoredBuild {
        StoredBuild::Compaction {
            planned_from: planned_from(),
            group: MetadataFamilyGroup::Inodes,
            planned_tier: RunTier::Base,
            input_runs: vec![RunNo(1), RunNo(2)],
            input_segments: Vec::new(),
            output_segments: Vec::new(),
        }
    }

    fn extension() -> StoredBuild {
        StoredBuild::Extension {
            planned_from: planned_from(),
            name: ExtensionName::parse("grep").expect("extension name"),
            started_from_change_no: Some(ExtensionChangeNo(3)),
            format_version: 1,
            state: serde_json::Map::new(),
            runs: vec![
                ExtensionRunChange::Kept { run_no: RunNo(1) },
                ExtensionRunChange::Listed {
                    run_no: RunNo(2),
                    level: 0,
                    segments: vec![ExtensionSegmentChange::Kept {
                        segment_id: ExtensionSegmentId::generate(),
                    }],
                },
            ],
        }
    }

    fn payload(build: StoredBuild) -> BuildResultPayload {
        BuildResultPayload {
            build_id: BuildId::generate(),
            build,
        }
    }

    #[test]
    fn a_build_result_of_each_kind_decodes_to_the_payload_it_was_encoded_from() {
        for build in [compaction(), extension()] {
            let payload = payload(build);
            let encoded = encode_build_result_json(payload.clone()).expect("encode");
            let decoded = decode_build_result_json(encoded.as_bytes()).expect("decode");
            assert_eq!(decoded.payload(), &payload);
            assert_eq!(&decoded, encoded.envelope());
        }
    }

    #[test]
    fn decoder_accepts_a_limit_of_the_document_length_and_rejects_the_next_byte() {
        let encoded = encode_build_result_json(payload(compaction())).expect("encode");
        let document = zstd::stream::decode_all(encoded.as_bytes()).expect("decompress");
        assert_eq!(document.len(), encoded.document_bytes());
        assert_eq!(
            &decode_build_result_json_with_limit(encoded.as_bytes(), document.len())
                .expect("at limit"),
            encoded.envelope(),
        );
        assert_matches!(
            decode_build_result_json_with_limit(encoded.as_bytes(), document.len() - 1),
            Err(EnvelopeCodecError::DocumentTooLarge { max_bytes, .. })
                if max_bytes == document.len() - 1
        );
        assert_matches!(
            decode_build_result_json(&document),
            Err(EnvelopeCodecError::Decompress(_))
        );
    }

    const BUILD_ID: &str = "bld_0abyddpw169d8tkf93hd8tcxzr";

    /// A metadata segment descriptor as a manifest lists it.
    fn descriptor(segment_id: &str) -> serde_json::Value {
        serde_json::json!({
            "owner_namespace_id": "demo",
            "segment_id": segment_id,
            "checksum": {"algorithm": "crc64nvme", "value": "11c3e7e0ee02a4d1"},
            "family": "file_revisions",
            "format_version": 1,
            "row_count": 16,
            "min_row_key": "a",
            "max_row_key": "b",
            "index_block": {"offset": 1166, "stored_bytes": 155, "decoded_bytes": 189, "crc32c": 1},
            "filter_block": {"offset": 1132, "stored_bytes": 34, "decoded_bytes": 34, "crc32c": 2}
        })
    }

    /// Checks that a build result of each kind round trips, and that the
    /// decoder rejects an unknown field at any depth, an unknown build or run
    /// `kind`, and a build without its inputs or its state.
    #[test]
    fn build_results_round_trip_and_decode_strictly() {
        let planned_from = serde_json::json!({
            "owner_namespace_id": "demo",
            "manifest_no": 43,
            "head_seq": 5119,
            "payload_digest": format!("sha256:{}", "a".repeat(64))
        });
        let compaction = serde_json::json!({"build_id": BUILD_ID, "build": {
            "kind": "compaction",
            "planned_from": planned_from,
            "group": "file_revisions",
            "planned_tier": "delta",
            "input_runs": [7, 8],
            "input_segments": [descriptor("seg_0abyddpw169d8tkf93hd8tcxzr")],
            "output_segments": [descriptor("seg_3s0drmj8em84yb4mnetqkz2j0x")]
        }});
        let extension = serde_json::json!({"build_id": BUILD_ID, "build": {
            "kind": "extension",
            "planned_from": planned_from,
            "name": "grep",
            "started_from_change_no": 4,
            "format_version": 1,
            "state": {"status": "backfilling"},
            "runs": [
                {"kind": "kept", "run_no": 2},
                {"kind": "listed", "run_no": 3, "level": 0, "segments": [
                    {"kind": "kept", "segment_id": "xseg_0abyddpw169d8tkf93hd8tcxzr"},
                    {
                        "kind": "added",
                        "owner_namespace_id": "demo",
                        "segment_id": "xseg_3s0drmj8em84yb4mnetqkz2j0x",
                        "checksum": {"algorithm": "crc64nvme", "value": "11c3e7e0ee02a4d1"},
                        "format_version": 1,
                        "row_count": 16,
                        "min_row_key": "a",
                        "max_row_key": "b",
                        "index_block": {
                            "offset": 1166, "stored_bytes": 155, "decoded_bytes": 189, "crc32c": 1
                        },
                        "filter_block": {
                            "offset": 1132, "stored_bytes": 34, "decoded_bytes": 34, "crc32c": 2
                        }
                    }
                ]}
            ]
        }});
        let first_extension = serde_json::json!({"build_id": BUILD_ID, "build": {
            "kind": "extension",
            "planned_from": planned_from,
            "name": "grep",
            "format_version": 1,
            "state": {},
            "runs": []
        }});
        for body in [&compaction, &extension, &first_extension] {
            let decoded = serde_json::from_value::<BuildResultPayload>(body.clone())
                .expect("a build result decodes");
            assert_eq!(
                &serde_json::to_value(decoded).expect("encode a build result"),
                body
            );
        }
        let mut unknown_payload_field = compaction.clone();
        unknown_payload_field["bogus"] = serde_json::json!(1);
        let mut unknown_manifest_field = compaction.clone();
        unknown_manifest_field["build"]["planned_from"]["bogus"] = serde_json::json!(1);
        let mut unknown_kept_segment_field = extension.clone();
        unknown_kept_segment_field["build"]["runs"][1]["segments"][0]["bogus"] =
            serde_json::json!(1);
        let mut unknown_descriptor_field = compaction.clone();
        unknown_descriptor_field["build"]["output_segments"][0]["bogus"] = serde_json::json!(1);
        let mut unknown_build_field = compaction.clone();
        unknown_build_field["build"]["bogus"] = serde_json::json!(1);
        let mut without_inputs = compaction.clone();
        without_inputs["build"]
            .as_object_mut()
            .expect("a build object")
            .remove("input_segments");
        let mut unknown_kept_run_field = extension.clone();
        unknown_kept_run_field["build"]["runs"][0]["level"] = serde_json::json!(0);
        let mut unknown_added_field = extension.clone();
        unknown_added_field["build"]["runs"][1]["segments"][1]["bogus"] = serde_json::json!(1);
        let mut unknown_run_kind = extension.clone();
        unknown_run_kind["build"]["runs"][0]["kind"] = serde_json::json!("moved");
        let mut without_state = extension.clone();
        without_state["build"]
            .as_object_mut()
            .expect("a build object")
            .remove("state");
        for body in [
            unknown_payload_field,
            unknown_manifest_field,
            unknown_kept_segment_field,
            unknown_descriptor_field,
            unknown_build_field,
            without_inputs,
            unknown_kept_run_field,
            unknown_added_field,
            unknown_run_kind,
            without_state,
            serde_json::json!({"build_id": BUILD_ID, "build": {"kind": "vector_index"}}),
            serde_json::json!({"build_id": BUILD_ID}),
            serde_json::json!({"build": compaction["build"]}),
        ] {
            serde_json::from_value::<BuildResultPayload>(body.clone())
                .expect_err(&format!("an invalid build result decoded: {body}"));
        }
    }
}
