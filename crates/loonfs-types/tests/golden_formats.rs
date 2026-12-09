//! Golden-byte fixtures for every durable LoonFS encoding.
//!
//! These tests pin the exact bytes each format version writes. They exist to
//! make wire-format changes impossible to ship by accident:
//!
//! - If an encoder's output diverges from its fixture, a Rust-side change
//!   (field rename, reorder, serde attribute, removed field) silently changed
//!   the durable format. While LoonFS is pre-release, either revert it or
//!   regenerate the family's version-1 fixture with `UPDATE_GOLDEN=1 cargo
//!   test`; released formats follow the spec's evolution rules.
//! - If a fixture stops decoding, the current reader can no longer read bytes
//!   written by another implementation of the same format version (a
//!   compatibility break once that format is deployed).
//! - Every durable family rejects unknown fields at every nesting level.
//!   Compaction and WAL folding write successor records, so permissive
//!   decoding could erase a field introduced by an unsupported writer.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

use loonfs_types::format::build_result::{
    decode_build_result_json, encode_build_result_json, BuildResultPayload, ExtensionRunChange,
    ExtensionSegmentChange, StoredBuild,
};
use loonfs_types::format::control::{
    decode_control_object, BoundaryPayload, ControlObjectEnvelope, ControlObjectKind, ForkBasis,
    ManifestBoundary, ManifestRef, NamespaceStatus, PoolMemberPayload, RebasedFrom,
    RetiredNamespace, SnapshotOwner, SnapshotPayload, UploadOutcome, UploadOutcomePayload,
    UploadSessionMode, UploadSessionPayload, WriterBlock,
};
use loonfs_types::format::envelope::EnvelopeCodecError;
use loonfs_types::format::manifest::{
    decode_namespace_manifest_json, encode_namespace_manifest_json, DeletedBinding, DeltaPosition,
    ExtensionEntry, ExtensionRunRef, ExtensionSegmentRef, MetadataFamilyGroup, MetadataRow,
    MetadataRowFamily, MetadataRunRef, MetadataSegmentRef, NamespaceManifestPayload, RunTier,
    TombstoneRowAction, TrashRowAction, METADATA_SEGMENT_FORMAT_VERSION,
};
use loonfs_types::format::wal::{
    decode_wal_object_envelope_zstd, encode_wal_object_envelope_zstd, ForkRange, MergeRecord,
    WalCodecError, WalCommitDelta, WalCommitPayload, WalCommits, WalDelta, WalInlineContent,
    WalObjectBody, WalObjectPayload, MAX_FENCE_BYTES,
};
use loonfs_types::ROOT_INODE_ID;
use loonfs_types::{
    sha256_digest, AccessGrants, AccessRevisionNo, AccessRight, ActorId, AttributeKey,
    AttributeValue, Attributes, AttributesRevisionNo, BuildId, Checksum, ChecksumAlgorithm,
    ChecksumHex, CommitFingerprint, CommitId, CommitSeq, ContentId, ContentRef, ContentRefKind,
    ExtensionChangeNo, ExtensionName, ExtensionSegmentId, InodeId, InodeKind, ManifestNo,
    MetadataSegmentId, NameKey, NamespaceId, PayloadDigest, PrincipalId, RevisionNo, RunNo,
    SnapshotId, UploadId, WalNo, WriterEpoch,
};
use serde::de::DeserializeOwned;
use serde::Serialize;
use std::assert_matches;
use std::fmt::Debug;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};

fn golden_path(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name)
}

fn actor() -> ActorId {
    ActorId::parse("loonfs-golden").expect("valid actor id")
}

// Without the single thread, tests that read a fixture race the tests
// rewriting it and fail on a half-written file.
const REGENERATE_GOLDEN: &str = "UPDATE_GOLDEN=1 cargo test -p loonfs-types -- --test-threads=1";

// This copies `loonfs_test_support::golden::assert_matches_golden` because
// `loonfs-test-support` depends on `loonfs-types`, and a dev-dependency back
// on it would form a dependency cycle.
fn assert_matches_golden(name: &str, actual: &[u8]) {
    let path = golden_path(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::create_dir_all(path.parent().expect("fixture parent dir"))
            .expect("create golden dir");
        std::fs::write(&path, actual).expect("write golden fixture");
    }
    let expected = std::fs::read(&path).unwrap_or_else(|err| {
        panic!("read golden fixture `{name}` ({err}); run `{REGENERATE_GOLDEN}` to generate it")
    });
    if expected != actual {
        let offset = expected
            .iter()
            .zip(actual.iter())
            .position(|(left, right)| left != right)
            .unwrap_or_else(|| expected.len().min(actual.len()));
        panic!(
            "golden fixture `{name}` diverged at byte {offset} \
             (expected {} bytes, actual {} bytes). The durable encoding changed: \
             while pre-release, regenerate the version-1 fixture with UPDATE_GOLDEN=1 \
             if the change is intentional.",
            expected.len(),
            actual.len(),
        );
    }
}

fn read_golden(name: &str) -> Vec<u8> {
    std::fs::read(golden_path(name)).unwrap_or_else(|err| {
        panic!("read golden fixture `{name}` ({err}); run `{REGENERATE_GOLDEN}` to generate it")
    })
}

fn unzstd(bytes: &[u8]) -> Vec<u8> {
    zstd::stream::decode_all(bytes).expect("decompress envelope")
}

fn rezstd(bytes: &[u8]) -> Vec<u8> {
    zstd::stream::encode_all(bytes, 0).expect("compress envelope")
}

fn namespace_id() -> NamespaceId {
    NamespaceId::parse("demo").expect("valid namespace id")
}

fn commit_id() -> CommitId {
    CommitId::parse("c_00000000000000000000000000000042").expect("valid commit id")
}

fn snapshot_id(value: &str) -> SnapshotId {
    SnapshotId::parse(value).expect("valid snapshot id")
}

fn content_id(value: &str) -> ContentId {
    ContentId::parse(value).expect("valid content id")
}

fn sample_content_ref() -> ContentRef {
    ContentRef::blob_v1(
        content_id("con_014d2pf2dbsqqg28t5cy4tqkff"),
        b"golden bytes",
        crate::ChecksumAlgorithm::Crc64nvme,
    )
}

fn sample_crc_content_ref() -> ContentRef {
    ContentRef {
        kind: ContentRefKind::BlobV1,
        content_id: content_id("con_7yvjx9gxjm688fxq5tk1v58cgg"),
        size_bytes: 11_534_336,
        checksum: Checksum::new(
            ChecksumAlgorithm::Crc64nvme,
            ChecksumHex::parse("bbb7305bdf118bcb").expect("a lowercase hex checksum"),
        )
        .expect("a CRC-64/NVME checksum"),
    }
}

#[test]
fn content_ref_matches_golden_bytes_for_every_checksum_algorithm() {
    let references = [
        sample_content_ref(),
        sample_crc_content_ref(),
        ContentRef {
            kind: ContentRefKind::BlobV1,
            content_id: content_id("con_0024h36h2ncsvrh6daqf6dvvqz"),
            size_bytes: 4_096,
            checksum: Checksum::new(
                ChecksumAlgorithm::Crc32c,
                ChecksumHex::parse("1a2b3c4d").expect("a lowercase hex checksum"),
            )
            .expect("a CRC-32C checksum"),
        },
    ];
    let encoded = serde_json::to_vec_pretty(&references).expect("encode content refs");
    assert_matches_golden("content_refs.v1.json", &encoded);

    let decoded: Vec<ContentRef> =
        serde_json::from_slice(&read_golden("content_refs.v1.json")).expect("decode content refs");
    assert_eq!(decoded, references);
}

#[test]
fn content_ref_decode_rejects_unknown_fields() {
    let mut document: serde_json::Value =
        serde_json::to_value(sample_content_ref()).expect("encode content ref");
    document["checksum_type"] = serde_json::Value::from("full_object");

    let error = serde_json::from_value::<ContentRef>(document).expect_err("unknown field");
    assert!(
        error.to_string().contains("checksum_type"),
        "the rejection should name the field: {error}"
    );
}

fn segment_id() -> MetadataSegmentId {
    MetadataSegmentId::parse("seg_014d2pf2dbsqqg28t5cy4tqkff").expect("valid segment id")
}

fn name_key(value: &str) -> NameKey {
    NameKey::parse(value).expect("valid name key")
}

fn attribute_key(value: &str) -> AttributeKey {
    AttributeKey::parse(value).expect("valid attribute key")
}

/// One attribute map exercising ordinary and caller-encoded list values.
fn sample_attributes() -> Attributes {
    Attributes::new(std::collections::BTreeMap::from([
        (
            attribute_key("owner"),
            AttributeValue::parse("ada").expect("valid attribute value"),
        ),
        (
            attribute_key("tags"),
            AttributeValue::parse("draft,review").expect("valid attribute value"),
        ),
    ]))
    .expect("valid attribute map")
}

fn sample_grants() -> AccessGrants {
    AccessGrants::new(std::collections::BTreeMap::from([
        (
            PrincipalId::parse("prn_ada").expect("principal"),
            [AccessRight::Read, AccessRight::Write]
                .into_iter()
                .collect(),
        ),
        (
            PrincipalId::parse("prn_eng").expect("principal"),
            [AccessRight::Read].into_iter().collect(),
        ),
    ]))
    .expect("grants")
}

fn sample_revision_summary() -> loonfs_types::format::manifest::RevisionSummary {
    loonfs_types::format::manifest::RevisionSummary {
        revision_no: RevisionNo(2),
        content_ref: sample_content_ref(),
        revision_committed_by: actor(),
        revision_committed_at_ms: 4_000,
    }
}

/// A binding row of `/report.txt` at one position, written by the commit
/// with the golden commit ID.
fn sample_binding_row(
    state: loonfs_types::format::manifest::DirentryBindingState,
    committed_seq: u64,
    delta_index: u32,
    bind_position: (u64, u32),
) -> MetadataRow {
    MetadataRow::DirentryBinding(loonfs_types::format::manifest::DirentryBindingRecord {
        parent_inode_id: ROOT_INODE_ID,
        name_key: name_key("report.txt"),
        child_inode_id: InodeId(2),
        child_kind: loonfs_types::InodeKind::File,
        child_created_by: actor(),
        child_created_at_ms: 3_000,
        committed_seq: CommitSeq(committed_seq),
        delta_index,
        commit_id: commit_id(),
        committed_by: actor(),
        committed_at_ms: 1_000 * committed_seq,
        bind_position: loonfs_types::format::manifest::DeltaPosition {
            committed_seq: CommitSeq(bind_position.0),
            delta_index: bind_position.1,
        },
        state,
    })
}

fn sample_wal_payload() -> WalObjectPayload {
    let deltas = vec![
        WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::CreateInode {
                inode_id: InodeId(7),
                inode_kind: InodeKind::Directory,
            },
        },
        WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 1,
            delta: WalDelta::BindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("docs").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("Docs").expect("valid display name"),
                child_inode_id: InodeId(7),
                child_kind: loonfs_types::InodeKind::Directory,
                child_created_by: actor(),
                child_created_at_ms: 4_000,
                revision: None,
            },
        },
        WalCommitDelta {
            semantic_operation_index: 1,
            delta_index: 2,
            delta: WalDelta::UnbindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("old.txt").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("Old.txt")
                    .expect("valid display name"),
                child_inode_id: InodeId(5),
                child_kind: loonfs_types::InodeKind::File,
                child_created_by: actor(),
                child_created_at_ms: 4_000,
                target: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: CommitSeq(1),
                    delta_index: 0,
                },
            },
        },
        WalCommitDelta {
            semantic_operation_index: 2,
            delta_index: 3,
            delta: WalDelta::AppendFileRevision {
                inode_id: InodeId(5),
                parent_inode_id: loonfs_types::ROOT_INODE_ID,
                name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
                display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
                bind_position: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: loonfs_types::CommitSeq(1),
                    delta_index: 0,
                },
                child_created_by: loonfs_types::ActorId::loonfs(),
                child_created_at_ms: 0,
                revision_no: RevisionNo(2),
                content_ref: sample_content_ref(),
                layout: Some(loonfs_types::ContentLayout {
                    creator_namespace_id: namespace_id(),
                    rows_bytes: 0,
                    extents: vec![loonfs_types::ContentExtent {
                        content_id: sample_content_ref().content_id,
                        object: loonfs_types::ExtentObject::Whole {},
                        object_bytes: sample_content_ref().size_bytes,
                        object_checksum: sample_content_ref().checksum,
                        offset: 0,
                        length: sample_content_ref().size_bytes,
                    }],
                }),
                append_offset: None,
            },
        },
        WalCommitDelta {
            semantic_operation_index: 3,
            delta_index: 4,
            delta: WalDelta::TombstoneSubtree {
                root_inode_id: InodeId(9),
                root_kind: InodeKind::File,
                deleted_binding: DeletedBinding {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("old.txt").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("Old.txt")
                        .expect("valid display name"),
                },
            },
        },
        WalCommitDelta {
            semantic_operation_index: 4,
            delta_index: 5,
            delta: WalDelta::AppendAttributesRevision {
                inode_id: InodeId(5),
                attributes_revision_no: AttributesRevisionNo(2),
                attributes: sample_attributes(),
            },
        },
        WalCommitDelta {
            semantic_operation_index: 5,
            delta_index: 6,
            delta: WalDelta::AppendAccessRevision {
                inode_id: InodeId(5),
                access_revision_no: AccessRevisionNo(1),
                boundary: true,
                grants: sample_grants(),
            },
        },
        WalCommitDelta {
            semantic_operation_index: 6,
            delta_index: 7,
            delta: WalDelta::AppendFileRevision {
                inode_id: InodeId(6),
                parent_inode_id: loonfs_types::ROOT_INODE_ID,
                name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
                display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
                bind_position: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: loonfs_types::CommitSeq(1),
                    delta_index: 0,
                },
                child_created_by: loonfs_types::ActorId::loonfs(),
                child_created_at_ms: 0,
                revision_no: RevisionNo(1),
                content_ref: sample_content_ref(),
                layout: Some(loonfs_types::ContentLayout {
                    creator_namespace_id: namespace_id(),
                    rows_bytes: 0,
                    extents: vec![loonfs_types::ContentExtent {
                        content_id: sample_content_ref().content_id,
                        object: loonfs_types::ExtentObject::Whole {},
                        object_bytes: sample_content_ref().size_bytes,
                        object_checksum: sample_content_ref().checksum,
                        offset: 0,
                        length: sample_content_ref().size_bytes,
                    }],
                }),
                append_offset: None,
            },
        },
        WalCommitDelta {
            semantic_operation_index: 7,
            delta_index: 8,
            delta: WalDelta::BindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("report.txt").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("Report.txt")
                    .expect("valid display name"),
                child_inode_id: InodeId(6),
                child_kind: loonfs_types::InodeKind::File,
                child_created_by: actor(),
                child_created_at_ms: 4_000,
                revision: Some(sample_revision_summary()),
            },
        },
    ];
    WalObjectPayload {
        namespace_id: namespace_id(),
        wal_no: WalNo(2),
        writer_epoch: WriterEpoch(3),
        head_seq: CommitSeq(2),
        body: WalObjectBody::Commits(
            WalCommits::new(vec![WalCommitPayload {
            committed_seq: CommitSeq(2),
            commit_id: commit_id(),
            committed_by: actor(),
            semantic_commit_fingerprint: serde_json::from_str(
                r#""v1:sha256:0000000000000000000000000000000000000000000000000000000000000042""#,
            )
            .expect("fingerprint"),
            committed_at_ms: 4_000,
            message: Some("golden commit".to_owned()),
            merge: None,
            deltas,
            inline_content: Vec::new(),
        }])
            .expect("commits"),
        ),
    }
}

fn sample_wal_inline_content_payload() -> WalObjectPayload {
    let mut payload = sample_wal_payload();
    let mut without_inline_content = payload.records()[0].clone();
    without_inline_content.committed_seq = CommitSeq(3);
    without_inline_content.commit_id =
        CommitId::parse("c_00000000000000000000000000000043").expect("valid commit id");
    for delta in &mut commits_mut(&mut payload)[0].deltas {
        if let WalDelta::AppendFileRevision { layout, .. } = &mut delta.delta {
            *layout = None;
        }
    }
    let chain_id = content_id("con_0024h36h2ncsvrh6daqf6dvvqz");
    commits_mut(&mut payload)[0].inline_content = vec![
        WalInlineContent {
            content_id: sample_content_ref().content_id,
            offset: 0,
            bytes: b"golden bytes".to_vec(),
        },
        WalInlineContent {
            content_id: content_id("con_7yvjx9gxjm688fxq5tk1v58cgg"),
            offset: 0,
            bytes: Vec::new(),
        },
        WalInlineContent {
            content_id: chain_id.clone(),
            offset: 6,
            bytes: b" chain".to_vec(),
        },
    ];
    let empty_content_ref = ContentRef::blob_v1(
        commits_mut(&mut payload)[0].inline_content[1]
            .content_id
            .clone(),
        b"",
        crate::ChecksumAlgorithm::Crc64nvme,
    );
    commits_mut(&mut payload)[0].deltas.push(WalCommitDelta {
        semantic_operation_index: 5,
        delta_index: 6,
        delta: WalDelta::AppendFileRevision {
            inode_id: InodeId(6),
            parent_inode_id: loonfs_types::ROOT_INODE_ID,
            name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
            display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: loonfs_types::CommitSeq(1),
                delta_index: 0,
            },
            child_created_by: loonfs_types::ActorId::loonfs(),
            child_created_at_ms: 0,
            revision_no: RevisionNo(1),
            content_ref: empty_content_ref,
            layout: None,
            append_offset: None,
        },
    });
    commits_mut(&mut payload)[0].deltas.push(WalCommitDelta {
        semantic_operation_index: 6,
        delta_index: 7,
        delta: WalDelta::AppendFileRevision {
            inode_id: InodeId(7),
            parent_inode_id: loonfs_types::ROOT_INODE_ID,
            name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
            display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: loonfs_types::CommitSeq(1),
                delta_index: 0,
            },
            child_created_by: loonfs_types::ActorId::loonfs(),
            child_created_at_ms: 0,
            revision_no: RevisionNo(2),
            content_ref: ContentRef::blob_v1(
                chain_id,
                b"golden chain",
                crate::ChecksumAlgorithm::Crc64nvme,
            ),
            layout: Some(loonfs_types::ContentLayout {
                creator_namespace_id: namespace_id(),
                rows_bytes: 0,
                extents: vec![loonfs_types::ContentExtent {
                    content_id: sample_content_ref().content_id,
                    object: loonfs_types::ExtentObject::Whole {},
                    object_bytes: 6,
                    object_checksum: sample_content_ref().checksum,
                    offset: 0,
                    length: 6,
                }],
            }),
            append_offset: Some(6),
        },
    });
    payload.head_seq = CommitSeq(3);
    let mut records = payload.records().to_vec();
    records.push(without_inline_content);
    payload.body = WalObjectBody::Commits(WalCommits::new(records).expect("commits"));
    payload
}

/// The merge record that the merge samples include.
fn sample_merge() -> MergeRecord {
    MergeRecord {
        source_namespace_id: NamespaceId::parse("demo-fork").expect("valid namespace id"),
        source_after_seq: CommitSeq(12),
        source_through_seq: CommitSeq(30),
        covered_ranges: Vec::new(),
        conflict_report: Vec::new(),
    }
}

/// A WAL object whose commit is a merge of a rebase's new fork, whose record
/// also covers the range of the original fork that the new fork's replay
/// commits replayed. An empty `covered_ranges` writes no bytes, so the
/// other merge sample doesn't pin its encoding.
fn sample_wal_merge_covered_ranges_payload() -> WalObjectPayload {
    let mut payload = sample_wal_payload();
    commits_mut(&mut payload)[0].merge = Some(MergeRecord {
        covered_ranges: vec![ForkRange {
            source_namespace_id: NamespaceId::parse("demo-original").expect("valid namespace id"),
            source_after_seq: CommitSeq(4),
            source_through_seq: CommitSeq(17),
        }],
        ..sample_merge()
    });
    payload
}

/// A WAL object whose commit is a merge. An absent merge record writes no bytes,
/// so the other WAL samples don't pin its encoding.
fn sample_wal_merge_payload() -> WalObjectPayload {
    let mut payload = sample_wal_payload();
    commits_mut(&mut payload)[0].merge = Some(sample_merge());
    payload
}

/// A commit object small enough to be padded: one commit with one delta and
/// no message. The golden pins the padding bytes, which the payload digest
/// doesn't cover.
fn sample_wal_padded_payload() -> WalObjectPayload {
    let mut payload = sample_wal_payload();
    commits_mut(&mut payload)[0].deltas.truncate(1);
    commits_mut(&mut payload)[0].message = None;
    payload
}

fn sample_manifest_payload() -> NamespaceManifestPayload {
    let mut manifest = NamespaceManifestPayload {
        activity: loonfs_types::format::manifest::ManifestActivity {
            content_bytes: loonfs_types::format::manifest::ActivityCounter::parse(100_000_000_000)
                .expect("activity"),
            file_revisions: loonfs_types::format::manifest::ActivityCounter::parse(10_000)
                .expect("activity"),
            mutations: loonfs_types::format::manifest::ActivityCounter::parse(14_000)
                .expect("activity"),
        },
        created_at_ms: 1_000,
        created_by: loonfs_types::ActorId::parse("test").expect("actor"),
        retention_window_ms: None,
        fork_basis: None,
        pool_id: loonfs_types::PoolId::parse("pool_3s0drmj8em84yb4mnetqkz2j0x")
            .expect("valid pool id"),
        status: NamespaceStatus::Active {},
        writer: Some(WriterBlock {
            writer_id: loonfs_types::WriterId::parse("writer-a").expect("writer"),
            acquired_at_ms: 2_000,
        }),
        folded_wal_no: WalNo(2),
        namespace_id: namespace_id(),
        manifest_no: ManifestNo(2),
        publication_id: loonfs_types::PublicationId::parse("pub_5b7tx2k9wq0mhd4yzc8vn3jr6e")
            .expect("valid publication id"),

        head_seq: CommitSeq(2),
        writer_epoch: WriterEpoch(3),
        next_run_no: RunNo(1),
        retention_floor_seq: CommitSeq(0),
        runs: vec![MetadataRunRef {
            run_no: RunNo(0),
            run_seq: CommitSeq(2),
            tier: RunTier::Delta,
            segments: vec![MetadataSegmentRef {
                owner_namespace_id: namespace_id(),
                segment_id: segment_id(),
                checksum: Checksum::new(
                    ChecksumAlgorithm::Crc64nvme,
                    ChecksumHex::parse("5d0c9e2b7a41f386").expect("a lowercase hex checksum"),
                )
                .expect("a CRC-64/NVME checksum"),
                family: MetadataRowFamily::Inodes,
                format_version: METADATA_SEGMENT_FORMAT_VERSION,
                row_count: 6,
                min_row_key: "commit-receipt".to_owned(),
                max_row_key: "tombstone".to_owned(),
                index_block: loonfs_types::format::segment_blocks::BlockHandle {
                    offset: 4_000,
                    stored_bytes: 200,
                    decoded_bytes: 400,
                    crc32c: 0x1234_5678,
                },
                filter_block: loonfs_types::format::segment_blocks::BlockHandle {
                    offset: 3_900,
                    stored_bytes: 100,
                    decoded_bytes: 100,
                    crc32c: 0x9abc_def0,
                },
                // Only small filters are inlined; this descriptor's filter
                // is read through its handle, so the field is omitted.
                filter_inline: None,
                extent_filter_block: None,
            }],
        }],
        extensions: std::collections::BTreeMap::new(),
    };
    let mut publication = manifest.runs[0].segments[0].clone();
    publication.family = MetadataRowFamily::ContentLayouts;
    publication.segment_id =
        MetadataSegmentId::parse("seg_014d2pf2dbsqqg28t5cy4tqkfe").expect("segment id");
    publication.checksum = Checksum::new(
        ChecksumAlgorithm::Crc64nvme,
        ChecksumHex::parse("a83f61d0c25e94b7").expect("a lowercase hex checksum"),
    )
    .expect("a CRC-64/NVME checksum");
    publication.min_row_key = sample_content_layout_row().row_key();
    publication.max_row_key = publication.min_row_key.clone();
    publication.row_count = 1;
    // A layouts segment's extent filter directly precedes its filter.
    publication.filter_block.offset = 3_940;
    publication.filter_block.stored_bytes = 60;
    publication.filter_block.decoded_bytes = 60;
    publication.extent_filter_block = Some(loonfs_types::format::segment_blocks::BlockHandle {
        offset: 3_900,
        stored_bytes: 40,
        decoded_bytes: 40,
        crc32c: 0x2468_ace0,
    });
    manifest.runs[0].segments.push(publication);
    manifest
}

/// Returns a manifest reference owned by the sample namespace.
fn payload_digest() -> PayloadDigest {
    PayloadDigest::parse("sha256:abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789")
        .expect("valid payload digest")
}

fn sample_manifest_ref(number: u64) -> ManifestRef {
    ManifestRef {
        owner_namespace_id: namespace_id(),
        manifest_no: ManifestNo(number),

        head_seq: CommitSeq(number),
        payload_digest: payload_digest(),
    }
}

/// A namespace with its own 30-day retention window.
fn sample_retention_window_manifest() -> NamespaceManifestPayload {
    NamespaceManifestPayload {
        retention_window_ms: loonfs_types::RetentionWindow::new(2_592_000_000).ok(),
        ..sample_manifest_payload()
    }
}

fn sample_deleted_manifest() -> NamespaceManifestPayload {
    NamespaceManifestPayload {
        status: NamespaceStatus::Deleted {
            deleted_at_ms: 1_500_000,
        },
        ..sample_manifest_payload()
    }
}

/// A manifest with a grep entry, whose `status` core copies without
/// interpreting it.
fn sample_extensions_manifest() -> NamespaceManifestPayload {
    let state = serde_json::json!({
        "status": {
            "kind": "active",
            "captured_seq": 1,
            "built_through_seq": 2,
            "next_event_index": 0,
        },
    })
    .as_object()
    .cloned()
    .expect("a JSON object literal is an object");
    let segment = ExtensionSegmentRef {
        owner_namespace_id: namespace_id(),
        segment_id: ExtensionSegmentId::parse("xseg_014d2pf2dbsqqg28t5cy4tqkfg")
            .expect("valid extension segment id"),
        checksum: Checksum::compute(ChecksumAlgorithm::Crc64nvme, b"extension-segment"),
        format_version: loonfs_types::format::manifest::EXTENSION_SEGMENT_FORMAT_VERSION,
        row_count: 12,
        min_row_key: "content-revision-014d2pf2dbsqqg28t5cy4tqkfh".to_owned(),
        max_row_key: "value-00000000000000000001".to_owned(),
        index_block: loonfs_types::format::segment_blocks::BlockHandle {
            offset: 900,
            stored_bytes: 80,
            decoded_bytes: 160,
            crc32c: 0x0bad_cafe,
        },
        filter_block: loonfs_types::format::segment_blocks::BlockHandle {
            offset: 880,
            stored_bytes: 20,
            decoded_bytes: 20,
            crc32c: 0x1357_9bdf,
        },
        filter_inline: None,
    };
    let entry = ExtensionEntry::new(
        1,
        ExtensionChangeNo(3),
        vec![ExtensionRunRef {
            run_no: RunNo(1),
            level: 0,
            segments: vec![segment],
        }],
        state,
    );
    // One counter allocates every run number, so the grep run follows the
    // metadata run.
    NamespaceManifestPayload {
        extensions: std::collections::BTreeMap::from([(
            ExtensionName::parse("grep").expect("valid extension name"),
            entry,
        )]),
        next_run_no: RunNo(2),
        ..sample_manifest_payload()
    }
}

/// A fork manifest records its fork point, its two fork snapshots and its
/// source's manifest, and its source's pool.
fn sample_fork_manifest() -> NamespaceManifestPayload {
    NamespaceManifestPayload {
        fork_basis: Some(ForkBasis {
            manifest: ManifestRef {
                owner_namespace_id: NamespaceId::parse("source").expect("valid namespace id"),
                manifest_no: ManifestNo(2),

                head_seq: CommitSeq(2),
                payload_digest: payload_digest(),
            },
            fork_point_seq: CommitSeq(2),
            source_snapshot_id: snapshot_id("snp_00000000000010000000000002"),
            forked_from_snapshot_id: snapshot_id("snp_00000000000010000000000001"),
            fork_point_snapshot_id: snapshot_id("snp_0000000000000g000000000003"),
            rebased_from: None,
        }),
        ..sample_manifest_payload()
    }
}

/// A rebase's new fork also records, in its fork basis, the fork whose
/// commits the rebase replays into it.
fn sample_rebase_manifest() -> NamespaceManifestPayload {
    let fork = sample_fork_manifest();
    NamespaceManifestPayload {
        fork_basis: fork.fork_basis.clone().map(|basis| ForkBasis {
            rebased_from: Some(RebasedFrom {
                source_namespace_id: NamespaceId::parse("sandbox").expect("valid namespace id"),
                resume_after_seq: CommitSeq(1),
            }),
            ..basis
        }),
        ..fork
    }
}

/// A fork's manifest 1 is initializing, has no writer, and keeps its source
/// manifest's retention floor.
fn sample_initializing_manifest() -> NamespaceManifestPayload {
    NamespaceManifestPayload {
        status: NamespaceStatus::Initializing {},
        manifest_no: ManifestNo(1),
        writer: None,
        writer_epoch: WriterEpoch(0),
        folded_wal_no: WalNo(0),
        activity: loonfs_types::format::manifest::ManifestActivity::default(),
        retention_floor_seq: CommitSeq(1),
        ..sample_rebase_manifest()
    }
}

fn assert_wal_matches_golden(name: &str, payload: WalObjectPayload) {
    let encoded = encode_wal_object_envelope_zstd(payload.clone())
        .expect("encode wal")
        .into_bytes();
    // Compare the decompressed document: zstd frames may differ across zstd
    // versions, the document bytes (which the checksum covers) may not.
    assert_matches_golden(name, &unzstd(&encoded));
    let decoded = decode_wal_object_envelope_zstd(&rezstd(&read_golden(name)))
        .expect("decode golden WAL object");
    assert_eq!(decoded.into_payload(), payload);
}

#[test]
fn wal_object_matches_golden_bytes() {
    assert_wal_matches_golden("wal_object.v1.cbor", sample_wal_payload());
}

#[test]
fn wal_object_inline_content_matches_golden_bytes() {
    assert_wal_matches_golden(
        "wal_object_inline_content.v1.cbor",
        sample_wal_inline_content_payload(),
    );
}

#[test]
fn wal_object_merge_matches_golden_bytes() {
    assert_wal_matches_golden("wal_object_merge.v1.cbor", sample_wal_merge_payload());
}

#[test]
fn wal_object_merge_covered_ranges_matches_golden_bytes() {
    assert_wal_matches_golden(
        "wal_object_merge_covered_ranges.v1.cbor",
        sample_wal_merge_covered_ranges_payload(),
    );
}

#[test]
fn wal_object_padded_matches_golden_bytes() {
    let payload = sample_wal_padded_payload();
    let stored = encode_wal_object_envelope_zstd(payload.clone())
        .expect("encode wal")
        .into_bytes();
    assert!(stored.len() > MAX_FENCE_BYTES);
    // The document has a `padding` field, so the golden pins the padding.
    let key = b"padding";
    assert!(unzstd(&stored)
        .windows(key.len())
        .any(|window| window == key));
    assert_wal_matches_golden("wal_object_padded.v1.cbor", payload);
}

// The golden is the decompressed document. The stored object is that document
// compressed at the writer's zstd level, 3, in a frame that records the
// document's length, and comparing it with this build's compression of the
// golden pins the stored bytes without a binary golden that a zstd upgrade
// could change.
fn assert_manifest_matches_golden(name: &str, payload: NamespaceManifestPayload) {
    let stored = encode_namespace_manifest_json(payload.clone())
        .expect("encode")
        .into_bytes();
    assert_matches_golden(name, &unzstd(&stored));
    let golden = read_golden(name);
    assert_eq!(
        stored,
        zstd::compress_sized(golden.as_slice(), 3, golden.len() as u64).expect("compress golden")
    );
    assert_eq!(
        decode_namespace_manifest_json(&stored)
            .expect("decode stored manifest")
            .into_payload(),
        payload
    );
}

#[test]
fn namespace_manifest_matches_golden_bytes() {
    assert_manifest_matches_golden("manifest.v1.json", sample_manifest_payload());
}

#[test]
fn namespace_manifest_golden_decodes_to_sample() {
    let golden = read_golden("manifest.v1.json");
    let decoded = decode_namespace_manifest_json(&rezstd(&golden)).expect("decode golden manifest");
    assert_eq!(decoded.into_payload(), sample_manifest_payload());
    // Every manifest object is compressed, so the bare document doesn't decode.
    assert_matches!(
        decode_namespace_manifest_json(&golden),
        Err(EnvelopeCodecError::Decompress(_))
    );
}

fn build_id() -> BuildId {
    BuildId::parse("bld_014d2pf2dbsqqg28t5cy4tqkfk").expect("valid build id")
}

/// The result of a base compaction of the sample manifest's inode run, whose
/// output is one segment.
fn sample_compaction_build() -> StoredBuild {
    let manifest = sample_manifest_payload();
    let input_segments = vec![manifest.runs[0].segments[0].clone()];
    let mut output = input_segments[0].clone();
    output.segment_id =
        MetadataSegmentId::parse("seg_014d2pf2dbsqqg28t5cy4tqkfm").expect("valid segment id");
    StoredBuild::Compaction {
        planned_from: sample_manifest_ref(2),
        group: loonfs_types::MetadataFamilyGroup::Inodes,
        planned_tier: RunTier::Base,
        input_runs: vec![manifest.runs[0].run_no],
        input_segments,
        output_segments: vec![output],
    }
}

/// The result of a grep build over the sample manifest's entry, which keeps
/// the entry's run and adds a run of one kept segment and one added segment.
fn sample_extension_build() -> StoredBuild {
    let manifest = sample_extensions_manifest();
    let name = ExtensionName::parse("grep").expect("valid extension name");
    let entry = &manifest.extensions[&name];
    let kept = &entry.runs[0].segments[0];
    let mut added = kept.clone();
    added.segment_id = ExtensionSegmentId::parse("xseg_014d2pf2dbsqqg28t5cy4tqkfn")
        .expect("valid extension segment id");
    StoredBuild::Extension {
        planned_from: sample_manifest_ref(2),
        name,
        started_from_change_no: Some(entry.change_no),
        format_version: entry.format_version,
        state: serde_json::json!({"status": {"kind": "active", "built_through_seq": 2}})
            .as_object()
            .cloned()
            .expect("a JSON object literal is an object"),
        runs: vec![
            ExtensionRunChange::Kept {
                run_no: entry.runs[0].run_no,
            },
            ExtensionRunChange::Listed {
                run_no: RunNo(2),
                level: 1,
                segments: vec![
                    ExtensionSegmentChange::Kept {
                        segment_id: kept.segment_id.clone(),
                    },
                    ExtensionSegmentChange::Added(added),
                ],
            },
        ],
    }
}

#[test]
fn build_result_matches_golden_bytes_for_each_kind() {
    for (name, build) in [
        ("build_result.compaction.v1.json", sample_compaction_build()),
        ("build_result.extension.v1.json", sample_extension_build()),
    ] {
        let payload = BuildResultPayload {
            build_id: build_id(),
            build,
        };
        let stored = encode_build_result_json(payload.clone())
            .expect("encode")
            .into_bytes();
        assert_matches_golden(name, &unzstd(&stored));
        let golden = read_golden(name);
        assert_eq!(
            decode_build_result_json(&rezstd(&golden))
                .expect("decode golden build result")
                .into_payload(),
            payload
        );
        // Every build result object is compressed, so the bare document doesn't decode.
        assert_matches!(
            decode_build_result_json(&golden),
            Err(EnvelopeCodecError::Decompress(_))
        );
    }
}

fn check_control_golden<T>(fixture: &str, kind: ControlObjectKind, state: T)
where
    T: Serialize + DeserializeOwned + PartialEq + Debug,
{
    let encoded = loonfs_types::format::control::encode_control_state(kind, &state)
        .expect("encode control object");
    assert_matches_golden(fixture, &encoded);

    let decoded: ControlObjectEnvelope<T> =
        decode_control_object(&read_golden(fixture), kind).expect("decode golden control object");
    assert_eq!(decoded.into_payload(), state);
}

fn control_document_with_payload_edit(
    fixture: &str,
    edit: impl FnOnce(&mut serde_json::Value),
) -> Vec<u8> {
    let mut document: serde_json::Value =
        serde_json::from_slice(&read_golden(fixture)).expect("decode control fixture");
    edit(&mut document["payload"]);
    let payload = serde_json::to_string(&document["payload"]).expect("encode edited payload");
    document["payload_digest"] =
        serde_json::Value::from(sha256_digest(payload.as_bytes()).as_str());
    format!(
        "{{\"kind\":{},\"format_version\":{},\"payload_digest\":{},\"payload\":{}}}",
        document["kind"], document["format_version"], document["payload_digest"], payload,
    )
    .into_bytes()
}

/// Returns the refusal an edited payload must produce. Every schema
/// rejection and every hand-checked invariant shares one error variant, so a
/// caller that cares which rule fired reads it out of the message.
fn assert_control_payload_edit_is_corrupt<T>(
    fixture: &str,
    kind: ControlObjectKind,
    edit: impl FnOnce(&mut serde_json::Value),
) -> String
where
    T: DeserializeOwned + Debug,
{
    let edited = control_document_with_payload_edit(fixture, edit);
    let error = decode_control_object::<T>(&edited, kind)
        .expect_err("unknown mutable payload field must be rejected");
    match error {
        EnvelopeCodecError::PayloadDecode(message) => message,
        other => panic!("unexpected error for {kind:?}: {other}"),
    }
}

#[test]
fn manifest_status_reading_is_fail_closed_on_unknown_statuses() {
    // Every manifest writes the field, active manifests included, and an active
    // manifest round-trips through the tagged object it writes.
    let active = sample_manifest_payload();
    let encoded = serde_json::to_string(&active).expect("encode active manifest");
    assert!(
        encoded.contains("\"status\":{\"kind\":\"active\"}"),
        "an active manifest writes its status: {encoded}"
    );
    let round_tripped = serde_json::from_str::<NamespaceManifestPayload>(&encoded)
        .expect("an active manifest round-trips");
    assert_eq!(round_tripped, active);

    // A status this build does not know must fail decode, never default:
    // serving a namespace in an unrecognized status is the one mistake the
    // field exists to prevent.
    let future = encoded.replacen(
        "\"status\":{\"kind\":\"active\"}",
        "\"status\":{\"kind\":\"frozen\"}",
        1,
    );
    serde_json::from_str::<NamespaceManifestPayload>(&future)
        .expect_err("an unknown status must fail closed");

    let deleted = serde_json::to_string(&sample_deleted_manifest()).expect("encode deleted");
    assert!(deleted.contains("\"status\":{\"kind\":\"deleted\",\"deleted_at_ms\":1500000}"));
}

#[test]
fn manifest_without_required_fields_is_rejected() {
    for field in ["status", "created_by", "pool_id"] {
        let mut document = serde_json::to_value(sample_manifest_payload())
            .expect("encode active manifest as a document");
        document
            .as_object_mut()
            .expect("manifest document")
            .remove(field);
        let error = serde_json::from_value::<NamespaceManifestPayload>(document)
            .expect_err("a manifest without a required field must be rejected");
        assert!(
            error
                .to_string()
                .contains(&format!("missing field `{field}`")),
            "the rejection should name the field: {error}"
        );
    }
}

/// Checks that a segment descriptor and a layout extent are rejected without
/// the stored checksum of their object, or with one that isn't well formed.
#[test]
fn descriptors_and_extents_require_a_well_formed_object_checksum() {
    let malformed = [
        serde_json::json!({"algorithm": "crc64nvme", "value": "abc"}),
        serde_json::json!({"algorithm": "crc64nvme", "value": "00112233"}),
        serde_json::json!({"algorithm": "crc64nvme", "value": "5D0C9E2B7A41F386"}),
        serde_json::json!({"algorithm": "sha256", "value": "5d0c9e2b7a41f386"}),
        serde_json::json!({"algorithm": "crc64nvme"}),
        serde_json::json!("5d0c9e2b7a41f386"),
    ];
    let MetadataRow::ContentLayout(layout_row) = sample_content_layout_row() else {
        panic!("the sample layout row should be a layout row");
    };
    let cases = [
        (
            serde_json::to_value(sample_manifest_payload()).expect("encode manifest"),
            "/runs/0/segments/0",
            "checksum",
        ),
        (
            serde_json::to_value(&layout_row.layout).expect("encode layout"),
            "/extents/1",
            "object_checksum",
        ),
    ];
    for (document, path, field) in cases {
        let decode = |document: serde_json::Value| {
            if field == "checksum" {
                serde_json::from_value::<NamespaceManifestPayload>(document).map(drop)
            } else {
                serde_json::from_value::<loonfs_types::ContentLayout>(document).map(drop)
            }
        };
        decode(document.clone()).expect("the sample should decode");
        let mut missing = document.clone();
        missing
            .pointer_mut(path)
            .and_then(serde_json::Value::as_object_mut)
            .expect("the object that records the checksum")
            .remove(field);
        let error = decode(missing).expect_err("a missing checksum should be rejected");
        assert!(
            error
                .to_string()
                .contains(&format!("missing field `{field}`")),
            "{path}: {error}"
        );
        for checksum in &malformed {
            let mut edited = document.clone();
            edited.pointer_mut(path).expect("the object")[field] = checksum.clone();
            decode(edited).expect_err("a malformed checksum should be rejected");
        }
    }
}

#[test]
fn manifest_status_rejects_unknown_fields_as_corruption() {
    let mut document = serde_json::to_value(sample_manifest_payload())
        .expect("encode active manifest as a document");
    document["status"]["field_from_the_future"] = serde_json::Value::from(true);

    let error = serde_json::from_value::<NamespaceManifestPayload>(document)
        .expect_err("a status carrying an unknown field must be rejected");
    assert!(
        error.to_string().contains("field_from_the_future"),
        "the rejection should name the field: {error}"
    );
}

#[test]
fn control_objects_match_golden_bytes() {
    check_control_golden(
        "control_snapshot.v1.json",
        ControlObjectKind::Snapshot,
        SnapshotPayload {
            snapshot_id: snapshot_id("snp_00000000000010000000000002"),
            namespace_id: namespace_id(),
            head_seq: (sample_manifest_ref(2)).head_seq,
            payload_digest: (sample_manifest_ref(2)).payload_digest.clone(),
            created_at_ms: 3_000,
            owner: SnapshotOwner::User {
                name: Some("nightly".to_owned()),
                expires_at_ms: Some(10_000),
                deleted_at_ms: Some(4_000),
            },
        },
    );
    check_control_golden(
        "control_snapshot_unnamed.v1.json",
        ControlObjectKind::Snapshot,
        SnapshotPayload {
            snapshot_id: snapshot_id("snp_0000000000001g000000000003"),
            namespace_id: namespace_id(),
            head_seq: (sample_manifest_ref(3)).head_seq,
            payload_digest: (sample_manifest_ref(3)).payload_digest.clone(),
            created_at_ms: 3_000,
            owner: SnapshotOwner::User {
                name: None,
                expires_at_ms: None,
                deleted_at_ms: None,
            },
        },
    );
    check_control_golden(
        "control_snapshot_fork.v1.json",
        ControlObjectKind::Snapshot,
        SnapshotPayload {
            snapshot_id: snapshot_id("snp_00000000000020000000000004"),
            namespace_id: namespace_id(),
            head_seq: (sample_manifest_ref(4)).head_seq,
            payload_digest: (sample_manifest_ref(4)).payload_digest.clone(),
            created_at_ms: 3_000,
            owner: SnapshotOwner::Fork {
                target_namespace_id: NamespaceId::parse("clone").expect("valid namespace id"),
            },
        },
    );
    check_control_golden(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        UploadSessionPayload {
            namespace_id: namespace_id(),
            upload_id: UploadId::parse("upl_014d2pf2dbsqqg28t5cy4tqkff").expect("valid upload id"),
            content_id: content_id("con_014d2pf2dbsqqg28t5cy4tqkff"),
            created_by: actor(),
            mode: UploadSessionMode::ServiceProxied {},
            expires_at_ms: 87_400_000,
        },
    );
    check_control_golden(
        "control_upload_session_direct_put.v1.json",
        ControlObjectKind::UploadSession,
        UploadSessionPayload {
            namespace_id: namespace_id(),
            upload_id: UploadId::parse("upl_5bsqqg28t5cy4tqkff04hmasw9").expect("valid upload id"),
            content_id: content_id("con_014d2pf2dbsqqg28t5cy4tqkff"),
            created_by: actor(),
            mode: UploadSessionMode::DirectPut {
                checksum_algorithm: ChecksumAlgorithm::Crc64nvme,
            },
            expires_at_ms: 87_400_000,
        },
    );
    // The one session shape that includes a provider handle, and the one
    // that claims nothing at all: a multipart session is opened before its
    // payload is known, so it records identity, the provider upload, and
    // the geometry, and learns what it assembled only at completion.
    check_control_golden(
        "control_upload_session_direct_multipart.v1.json",
        ControlObjectKind::UploadSession,
        UploadSessionPayload {
            namespace_id: namespace_id(),
            upload_id: UploadId::parse("upl_1248h248h248h248h248h248h2").expect("valid upload id"),
            content_id: content_id("con_1248h248h248h248h248h248h2"),
            created_by: actor(),
            mode: UploadSessionMode::DirectMultipart {
                provider_upload_id: "provider-upload-id".to_owned(),
                part_size_bytes: NonZeroU64::new(8 * 1024 * 1024).expect("part size"),
                checksum_algorithm: ChecksumAlgorithm::Crc64nvme,
            },
            expires_at_ms: 87_400_000,
        },
    );
    check_control_golden(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        UploadOutcomePayload {
            namespace_id: namespace_id(),
            upload_id: UploadId::parse("upl_014d2pf2dbsqqg28t5cy4tqkff").expect("valid upload id"),
            outcome: UploadOutcome::Completed {
                completed_at_ms: 2_000,
                content_ref: sample_content_ref(),
            },
        },
    );
    check_control_golden(
        "control_upload_outcome_aborted.v1.json",
        ControlObjectKind::UploadOutcome,
        UploadOutcomePayload {
            namespace_id: namespace_id(),
            upload_id: UploadId::parse("upl_0h248h248h248h248h248h248h").expect("valid upload id"),
            outcome: UploadOutcome::Aborted {
                aborted_at_ms: 5_000,
            },
        },
    );
    check_control_golden(
        "control_pool_member.v1.json",
        ControlObjectKind::PoolMember,
        PoolMemberPayload {
            pool_id: loonfs_types::PoolId::parse("pool_3s0drmj8em84yb4mnetqkz2j0x")
                .expect("valid pool id"),
            namespace_id: namespace_id(),
        },
    );
    check_control_golden(
        "control_boundary.v1.json",
        ControlObjectKind::Boundary,
        BoundaryPayload {
            namespace_id: namespace_id(),
            boundary: ManifestBoundary::Manifest {
                manifest_no: ManifestNo(44),
            },
        },
    );
    check_control_golden(
        "control_boundary_retired.v1.json",
        ControlObjectKind::Boundary,
        BoundaryPayload {
            namespace_id: namespace_id(),
            boundary: ManifestBoundary::Retired(Box::new(sample_retired_namespace())),
        },
    );
}

/// The fields that a retired boundary keeps, for a namespace with a 30-day
/// retention window, no fork basis, and committed files.
fn sample_retired_namespace() -> RetiredNamespace {
    RetiredNamespace {
        created_at_ms: 1_000,
        created_by: actor(),
        retention_window_ms: loonfs_types::RetentionWindow::new(2_592_000_000).ok(),
        fork_basis: None,
        pool_id: loonfs_types::PoolId::parse("pool_3s0drmj8em84yb4mnetqkz2j0x")
            .expect("valid pool id"),
        head_seq: CommitSeq(42),
        retention_floor_seq: CommitSeq(40),
        activity: loonfs_types::format::manifest::ManifestActivity {
            content_bytes: loonfs_types::format::manifest::ActivityCounter::parse(73_400_320)
                .expect("valid counter"),
            file_revisions: loonfs_types::format::manifest::ActivityCounter::parse(1_920)
                .expect("valid counter"),
            mutations: loonfs_types::format::manifest::ActivityCounter::parse(2_511)
                .expect("valid counter"),
        },
        inode_count: 1_304,
        deleted_at_ms: 9_000,
    }
}

#[test]
fn a_retired_boundary_rejects_a_stray_field_and_a_missing_field() {
    let message = assert_control_payload_edit_is_corrupt::<BoundaryPayload>(
        "control_boundary_retired.v1.json",
        ControlObjectKind::Boundary,
        |payload| payload["boundary"]["field_from_the_future"] = serde_json::Value::from(true),
    );
    assert!(
        message.contains("unknown field `field_from_the_future`"),
        "unexpected refusal: {message}"
    );
    for field in ["created_by", "activity", "inode_count", "deleted_at_ms"] {
        let message = assert_control_payload_edit_is_corrupt::<BoundaryPayload>(
            "control_boundary_retired.v1.json",
            ControlObjectKind::Boundary,
            |payload| {
                payload["boundary"]
                    .as_object_mut()
                    .expect("boundary object")
                    .remove(field)
                    .expect("the fixture writes the field");
            },
        );
        assert!(
            message.contains(&format!("missing field `{field}`")),
            "unexpected refusal: {message}"
        );
    }
    let message = assert_control_payload_edit_is_corrupt::<BoundaryPayload>(
        "control_boundary_retired.v1.json",
        ControlObjectKind::Boundary,
        |payload| payload["boundary"] = serde_json::json!({ "kind": "retired" }),
    );
    assert!(
        message.contains("missing field"),
        "unexpected refusal: {message}"
    );
}

#[test]
fn every_durable_status_is_a_kind_tagged_object() {
    let fixtures = [
        ("manifest.v1.json", "status"),
        ("manifest.deleted.v1.json", "status"),
        ("manifest.initializing.v1.json", "status"),
        ("control_upload_outcome_completed.v1.json", "outcome"),
        ("control_upload_outcome_aborted.v1.json", "outcome"),
        ("control_boundary.v1.json", "boundary"),
        ("control_boundary_retired.v1.json", "boundary"),
    ];
    for (fixture, field) in fixtures {
        let document: serde_json::Value =
            serde_json::from_slice(&read_golden(fixture)).expect("decode control fixture");
        let payload = document["payload"]
            .as_object()
            .unwrap_or_else(|| panic!("`{fixture}` has an object payload"));
        let status = payload
            .get(field)
            .unwrap_or_else(|| panic!("`{fixture}` writes a `{field}`"));
        let tag = status
            .as_object()
            .unwrap_or_else(|| panic!("`{fixture}` writes `{field}` as an object"))
            .get("kind")
            .unwrap_or_else(|| panic!("`{fixture}` tags its `{field}` with `kind`"));
        assert!(
            tag.is_string(),
            "`{fixture}` tags its `{field}` with a string, got {tag}"
        );
    }
}

#[test]
fn every_control_payload_rejects_unknown_fields_as_corruption() {
    let add_unknown = |payload: &mut serde_json::Value| {
        payload["field_from_the_future"] = serde_json::Value::from(true);
    };
    assert_control_payload_edit_is_corrupt::<SnapshotPayload>(
        "control_snapshot.v1.json",
        ControlObjectKind::Snapshot,
        add_unknown,
    );
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        add_unknown,
    );
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        add_unknown,
    );
    assert_control_payload_edit_is_corrupt::<BoundaryPayload>(
        "control_boundary.v1.json",
        ControlObjectKind::Boundary,
        add_unknown,
    );
}

#[test]
fn mutable_control_nested_structs_reject_unknown_fields_as_corruption() {
    assert_control_payload_edit_is_corrupt::<SnapshotPayload>(
        "control_snapshot.v1.json",
        ControlObjectKind::Snapshot,
        |payload| payload["owner"]["field_from_the_future"] = serde_json::Value::from(true),
    );
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| payload["outcome"]["field_from_the_future"] = serde_json::Value::from(true),
    );
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| {
            payload["outcome"]["content_ref"]["field_from_the_future"] =
                serde_json::Value::from(true);
        },
    );
    let message = assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        |payload| {
            payload["mode"]["staging"] = serde_json::json!({ "kind": "idle" });
        },
    );
    assert!(
        message.contains("unknown field `staging`"),
        "unexpected refusal: {message}"
    );
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session_direct_multipart.v1.json",
        ControlObjectKind::UploadSession,
        |payload| {
            payload["mode"]["field_from_the_future"] = serde_json::Value::from(true);
        },
    );
}

#[test]
fn snapshot_records_reject_an_untagged_or_unknown_owner() {
    assert_control_payload_edit_is_corrupt::<SnapshotPayload>(
        "control_snapshot.v1.json",
        ControlObjectKind::Snapshot,
        |payload| payload["owner"]["kind"] = serde_json::Value::from("unknown_owner"),
    );
    assert_control_payload_edit_is_corrupt::<SnapshotPayload>(
        "control_snapshot.v1.json",
        ControlObjectKind::Snapshot,
        |payload| payload["owner"] = serde_json::Value::from("user"),
    );
}

#[test]
fn upload_outcomes_reject_an_untagged_or_incomplete_outcome() {
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| payload["outcome"] = serde_json::Value::from("completed"),
    );
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| payload["outcome"]["kind"] = serde_json::Value::from("open"),
    );
    // Every outcome is defined by its own stamp: without one it cannot be
    // aged, so it is not that outcome.
    for tagged_without_its_stamp in ["completed", "aborted"] {
        assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
            "control_upload_outcome_completed.v1.json",
            ControlObjectKind::UploadOutcome,
            |payload| {
                payload["outcome"] = serde_json::json!({ "kind": tagged_without_its_stamp });
            },
        );
    }
    // A session record carries its lease, so it can't be aged without one.
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        |payload| {
            payload
                .as_object_mut()
                .expect("payload object")
                .remove("expires_at_ms");
        },
    );
}

#[test]
fn mutable_control_enums_fail_closed_on_unknown_variants() {
    assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| {
            payload["outcome"]["content_ref"]["kind"] =
                serde_json::Value::from("future_content_kind");
        },
    );
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session_direct_multipart.v1.json",
        ControlObjectKind::UploadSession,
        |payload| payload["mode"]["kind"] = serde_json::Value::from("future_mode"),
    );
}

#[test]
fn upload_sessions_require_a_tagged_mode_and_reject_unknown_fields() {
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        |payload| payload["unknown_field"] = serde_json::Value::from(true),
    );
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        |payload| payload["mode"] = serde_json::Value::from("direct_put"),
    );
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session.v1.json",
        ControlObjectKind::UploadSession,
        |payload| {
            payload
                .as_object_mut()
                .expect("payload object")
                .remove("mode");
        },
    );
}

#[test]
fn upload_outcomes_reject_a_reference_that_records_a_namespace() {
    let message = assert_control_payload_edit_is_corrupt::<UploadOutcomePayload>(
        "control_upload_outcome_completed.v1.json",
        ControlObjectKind::UploadOutcome,
        |payload| {
            payload["outcome"]["content_ref"]["owner_namespace_id"] =
                serde_json::Value::from("demo");
        },
    );
    assert!(
        message.contains("unknown field `owner_namespace_id`"),
        "unexpected refusal: {message}"
    );
}

#[test]
fn upload_sessions_reject_a_mode_missing_its_own_fields() {
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session_direct_put.v1.json",
        ControlObjectKind::UploadSession,
        |payload| {
            payload["mode"]
                .as_object_mut()
                .expect("mode object")
                .remove("checksum_algorithm");
        },
    );
    for missing in [
        "provider_upload_id",
        "part_size_bytes",
        "checksum_algorithm",
    ] {
        assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
            "control_upload_session_direct_multipart.v1.json",
            ControlObjectKind::UploadSession,
            |payload| {
                payload["mode"]
                    .as_object_mut()
                    .expect("mode object")
                    .remove(missing);
            },
        );
    }
    // A mode cannot contain fields from another variant.
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session_direct_multipart.v1.json",
        ControlObjectKind::UploadSession,
        |payload| payload["mode"]["kind"] = serde_json::Value::from("service_proxied"),
    );
}

#[test]
fn upload_sessions_reject_a_zero_multipart_part_size() {
    assert_control_payload_edit_is_corrupt::<UploadSessionPayload>(
        "control_upload_session_direct_multipart.v1.json",
        ControlObjectKind::UploadSession,
        |payload| payload["mode"]["part_size_bytes"] = serde_json::Value::from(0),
    );
}

#[test]
fn mutable_control_envelope_rejects_unknown_fields_as_corruption() {
    let mut document: serde_json::Value =
        serde_json::from_slice(&read_golden("control_boundary.v1.json"))
            .expect("decode control fixture");
    document["field_from_the_future"] = serde_json::Value::from(true);
    let edited = serde_json::to_vec(&document).expect("encode edited envelope");

    let error = decode_control_object::<BoundaryPayload>(&edited, ControlObjectKind::Boundary)
        .expect_err("unknown mutable envelope field must be rejected");
    assert_matches!(
        error,
        EnvelopeCodecError::EnvelopeDecode(_),
        "unexpected error: {error}"
    );
}

#[test]
fn control_object_decoders_reject_wrong_format_version_without_fallback() {
    let golden = String::from_utf8(read_golden("control_snapshot.v1.json")).expect("UTF-8");
    let wrong_version = golden.replacen("\"format_version\":1", "\"format_version\":7", 1);
    assert_matches!(
        decode_control_object::<SnapshotPayload>(
            wrong_version.as_bytes(),
            ControlObjectKind::Snapshot
        ),
        Err(EnvelopeCodecError::UnsupportedFormatVersion {
            found: 7,
            supported: 1,
            ..
        })
    );
}

#[test]
fn metadata_row_family_wire_tags_are_pinned() {
    let tags: Vec<String> = MetadataRowFamily::ALL
        .iter()
        .map(|family| serde_json::to_string(family).expect("family tag"))
        .collect();
    assert_eq!(
        tags,
        [
            "\"inodes\"",
            "\"direntry_bindings\"",
            "\"direntry_bindings_by_child\"",
            "\"file_revisions\"",
            "\"tombstones\"",
            "\"trash\"",
            "\"commit_receipts\"",
            "\"commits\"",
            "\"content_layouts\"",
            "\"chain_bytes\"",
            "\"attributes_revisions\"",
            "\"access_revisions\"",
            "\"merges\"",
        ],
        "family tags are durable bytes in every manifest descriptor"
    );
}

#[test]
fn metadata_family_group_members_are_pinned() {
    let members: Vec<(&str, Vec<&str>)> = MetadataFamilyGroup::ALL
        .iter()
        .map(|group| {
            (
                group.as_str(),
                group
                    .families()
                    .iter()
                    .map(|family| family.as_str())
                    .collect(),
            )
        })
        .collect();
    assert_eq!(
        members,
        [
            (
                "bindings",
                vec!["direntry_bindings", "direntry_bindings_by_child"]
            ),
            ("file_revisions", vec!["file_revisions"]),
            ("inodes", vec!["inodes"]),
            ("tombstones", vec!["tombstones"]),
            ("trash", vec!["trash"]),
            ("commits", vec!["commits", "commit_receipts", "merges"]),
            ("content_layouts", vec!["content_layouts", "chain_bytes"]),
            ("attributes_revisions", vec!["attributes_revisions"]),
            ("access_revisions", vec!["access_revisions"]),
        ],
        "the format's compaction family groups table lists these members"
    );
}

/// Edits a WAL payload and updates its checksum.
fn wal_document_with_payload_edit(
    payload: &WalObjectPayload,
    edit: impl FnOnce(&mut ciborium::Value),
) -> Vec<u8> {
    let document = unzstd(
        &encode_wal_object_envelope_zstd(payload.clone())
            .expect("wal")
            .into_bytes(),
    );
    let document_value: ciborium::Value =
        ciborium::de::from_reader(document.as_slice()).expect("decode document map");
    let payload_bytes = document_value
        .as_map()
        .expect("document is a map")
        .iter()
        .find(|(key, _)| key.as_text() == Some("payload"))
        .and_then(|(_, value)| value.as_bytes())
        .expect("payload is a byte string")
        .clone();
    let mut payload: ciborium::Value =
        ciborium::de::from_reader(payload_bytes.as_slice()).expect("decode payload");
    edit(&mut payload);
    let mut edited = Vec::new();
    ciborium::ser::into_writer(&payload, &mut edited).expect("encode edited payload");

    let with_payload = with_cbor_document_entry(&document, "payload", |value| {
        *value = ciborium::Value::Bytes(edited.clone());
    });
    let restated = with_cbor_document_entry(&with_payload, "payload_digest", |value| {
        *value = ciborium::Value::from(sha256_digest(&edited).as_str());
    });
    rezstd(&restated)
}

/// Adds an unknown field to a CBOR map.
fn with_future_field(value: &mut ciborium::Value) {
    cbor_map_of(value).push((
        ciborium::Value::from("field_from_the_future"),
        ciborium::Value::from(true),
    ));
}

/// Returns the sample WAL payload's only commit.
fn payload_commit(payload: &mut ciborium::Value) -> &mut ciborium::Value {
    cbor_entry(payload, "records")
        .as_array_mut()
        .expect("records is an array")
        .first_mut()
        .expect("the sample carries one commit")
}

/// Returns the delta at `position` in the sample commit.
fn commit_delta(payload: &mut ciborium::Value, position: usize) -> &mut ciborium::Value {
    let delta = cbor_entry(payload_commit(payload), "deltas")
        .as_array_mut()
        .expect("deltas is an array")
        .get_mut(position)
        .expect("the commit carries this delta");
    cbor_entry(delta, "delta")
}

/// Returns the commits of a data WAL object for a test to edit.
fn commits_mut(payload: &mut WalObjectPayload) -> &mut WalCommits {
    match &mut payload.body {
        WalObjectBody::Commits(commits) => commits,
        other => panic!("expected a data WAL object, got {other:?}"),
    }
}

/// Builds a sample WAL object payload with the supplied deltas.
fn wal_payload_with_deltas(deltas: Vec<WalCommitDelta>) -> WalObjectPayload {
    let mut payload = sample_wal_payload();
    commits_mut(&mut payload)[0].deltas = deltas;
    payload
}

/// Rewrites one top-level entry of a CBOR document map.
fn with_cbor_document_entry(
    document: &[u8],
    key: &str,
    edit: impl FnOnce(&mut ciborium::Value),
) -> Vec<u8> {
    let mut value: ciborium::Value =
        ciborium::de::from_reader(document).expect("decode document map");
    let entries = value.as_map_mut().expect("document is a map");
    let entry = entries
        .iter_mut()
        .find(|(entry_key, _)| entry_key.as_text() == Some(key))
        .unwrap_or_else(|| panic!("document has `{key}` entry"));
    edit(&mut entry.1);
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(&value, &mut encoded).expect("encode document map");
    encoded
}

#[test]
fn wal_delta_decode_rejects_invalid_name_key() {
    // The WAL delta's `name_key` field is a typed `NameKey`, so the wire
    // decode boundary is where malformed keys are rejected, and nothing
    // downstream re-validates. Encode a valid bind delta, corrupt the key
    // in the CBOR map, and require the decode to fail.
    let valid = WalDelta::BindDirentry {
        parent_inode_id: ROOT_INODE_ID,
        name_key: name_key("docs"),
        display_name: loonfs_types::DisplayName::parse("Docs").expect("valid display name"),
        child_inode_id: InodeId(2),
        child_kind: loonfs_types::InodeKind::Directory,
        child_created_by: actor(),
        child_created_at_ms: 4_000,
        revision: None,
    };
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(&valid, &mut encoded).expect("encode delta");
    let corrupted = with_cbor_document_entry(&encoded, "name_key", |value| {
        *value = ciborium::Value::from("bad/key");
    });

    ciborium::de::from_reader::<WalDelta, _>(corrupted.as_slice())
        .expect_err("invalid name key must fail wire decode");

    let round_tripped: WalDelta =
        ciborium::de::from_reader(encoded.as_slice()).expect("valid delta round-trips");
    assert_eq!(round_tripped, valid);
}

#[test]
fn wal_decode_rejects_wrong_format_version_cleanly() {
    let document = unzstd(
        &encode_wal_object_envelope_zstd(sample_wal_payload())
            .expect("wal")
            .into_bytes(),
    );
    let wrong_version = with_cbor_document_entry(&document, "format_version", |value| {
        *value = ciborium::Value::from(7);
    });

    let err = decode_wal_object_envelope_zstd(&rezstd(&wrong_version))
        .expect_err("wrong version must be rejected");
    assert_matches!(
        err,
        WalCodecError::Envelope(EnvelopeCodecError::UnsupportedFormatVersion {
            found: 7,
            supported: 1,
            ..
        }),
        "unexpected error: {err}"
    );
}

#[test]
fn wal_decode_rejects_unknown_kind_cleanly() {
    let document = unzstd(
        &encode_wal_object_envelope_zstd(sample_wal_payload())
            .expect("wal")
            .into_bytes(),
    );
    let rekinded = with_cbor_document_entry(&document, "kind", |value| {
        *value = ciborium::Value::from("namespace_wal_index");
    });

    let err = decode_wal_object_envelope_zstd(&rezstd(&rekinded))
        .expect_err("unknown kind must be rejected");
    assert_matches!(
        err,
        WalCodecError::Envelope(EnvelopeCodecError::KindMismatch { .. }),
        "unexpected error: {err}"
    );
}

#[test]
fn wal_decode_rejects_tampered_payload_bytes_as_checksum_mismatch() {
    let document = unzstd(
        &encode_wal_object_envelope_zstd(sample_wal_payload())
            .expect("wal")
            .into_bytes(),
    );
    let tampered = with_cbor_document_entry(&document, "payload", |value| {
        let bytes = match value {
            ciborium::Value::Bytes(bytes) => bytes,
            other => panic!("payload should be a CBOR byte string, got {other:?}"),
        };
        let last = bytes.last_mut().expect("payload is non-empty");
        *last ^= 0xff;
    });

    let err = decode_wal_object_envelope_zstd(&rezstd(&tampered))
        .expect_err("tampered payload must be rejected");
    assert_matches!(
        err,
        WalCodecError::Envelope(EnvelopeCodecError::ChecksumMismatch { .. }),
        "unexpected error: {err}"
    );
}

#[test]
fn wal_decode_rejects_unknown_payload_fields() {
    // A valid checksum does not authorize unknown payload fields.
    let envelope = sample_wal_payload();
    let document = wal_document_with_payload_edit(&envelope, with_future_field);

    let error = decode_wal_object_envelope_zstd(&document)
        .expect_err("unknown durable fields must be rejected");
    assert_matches!(
        error,
        WalCodecError::Envelope(EnvelopeCodecError::PayloadDecode(message))
            if message.contains("unknown field") && message.contains("field_from_the_future")
    );
}

#[test]
fn wal_decode_rejects_unknown_fields_inside_tombstone_deltas() {
    let envelope = wal_payload_with_deltas(vec![
        WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::TombstoneSubtree {
                root_inode_id: InodeId(9),
                root_kind: InodeKind::File,
                deleted_binding: DeletedBinding {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: name_key("old.txt"),
                    display_name: loonfs_types::DisplayName::parse("Old.txt")
                        .expect("valid display name"),
                },
            },
        },
        WalCommitDelta {
            semantic_operation_index: 1,
            delta_index: 1,
            delta: WalDelta::RevokeSubtreeTombstone {
                root_inode_id: InodeId(9),
                target: DeltaPosition {
                    committed_seq: CommitSeq(1),
                    delta_index: 0,
                },
            },
        },
    ]);
    for (position, field) in [(0, "deleted_binding"), (1, "target")] {
        let document = wal_document_with_payload_edit(&envelope, |payload| {
            with_future_field(cbor_entry(commit_delta(payload, position), field));
        });

        let error = decode_wal_object_envelope_zstd(&document)
            .expect_err("unknown durable fields must be rejected");
        assert_matches!(
            error,
            WalCodecError::Envelope(EnvelopeCodecError::PayloadDecode(message))
                if message.contains("unknown field") && message.contains("field_from_the_future"),
            "delta {position}, field `{field}`"
        );
    }
}

#[test]
fn wal_decode_rejects_unknown_fields_inside_a_merge_record() {
    let document = wal_document_with_payload_edit(&sample_wal_merge_payload(), |payload| {
        with_future_field(cbor_entry(payload_commit(payload), "merge"));
    });
    let error = decode_wal_object_envelope_zstd(&document)
        .expect_err("unknown durable fields must be rejected");
    assert_matches!(
        error,
        WalCodecError::Envelope(EnvelopeCodecError::PayloadDecode(message))
            if message.contains("unknown field") && message.contains("field_from_the_future")
    );
}

#[test]
fn wal_decode_rejects_a_tombstone_delta_without_the_root_kind() {
    let envelope = wal_payload_with_deltas(vec![WalCommitDelta {
        semantic_operation_index: 0,
        delta_index: 0,
        delta: WalDelta::TombstoneSubtree {
            root_inode_id: InodeId(9),
            root_kind: InodeKind::File,
            deleted_binding: DeletedBinding {
                parent_inode_id: ROOT_INODE_ID,
                name_key: name_key("old.txt"),
                display_name: loonfs_types::DisplayName::parse("Old.txt")
                    .expect("valid display name"),
            },
        },
    }]);
    let document = wal_document_with_payload_edit(&envelope, |payload| {
        cbor_map_of(commit_delta(payload, 0)).retain(|(key, _)| key.as_text() != Some("root_kind"));
    });

    let error = decode_wal_object_envelope_zstd(&document)
        .expect_err("a tombstone delta states the deleted root's kind");
    assert_matches!(
        &error,
        WalCodecError::Envelope(EnvelopeCodecError::PayloadDecode(message))
            if message.contains("missing field `root_kind`"),
        "unexpected corruption error: {error}"
    );
}

#[test]
fn wal_decode_rejects_a_version_one_commit_without_committed_by() {
    let document = wal_document_with_payload_edit(&sample_wal_payload(), |payload| {
        cbor_map_of(payload_commit(payload))
            .retain(|(key, _)| key.as_text() != Some("committed_by"));
    });

    let error = decode_wal_object_envelope_zstd(&document)
        .expect_err("version-one WAL commits require an actor");
    assert_matches!(
        &error,
        WalCodecError::Envelope(EnvelopeCodecError::PayloadDecode(message))
            if message.contains("committed_by"),
        "unexpected corruption error: {error}"
    );
}

#[test]
fn control_object_decode_rejects_tampered_payload_as_checksum_mismatch() {
    let envelope = BoundaryPayload {
        namespace_id: namespace_id(),
        boundary: ManifestBoundary::Manifest {
            manifest_no: ManifestNo(2),
        },
    };
    let encoded =
        loonfs_types::format::control::encode_control_state(ControlObjectKind::Boundary, &envelope)
            .expect("encode control object");
    let mut document: serde_json::Value =
        serde_json::from_slice(&encoded).expect("decode document");
    document["payload"]["boundary"]["manifest_no"] = serde_json::Value::from(999);
    let tampered = serde_json::to_vec(&document).expect("encode tampered document");

    let err = decode_control_object::<BoundaryPayload>(&tampered, ControlObjectKind::Boundary)
        .expect_err("tampered payload must be rejected");
    assert_matches!(
        err,
        EnvelopeCodecError::ChecksumMismatch { .. },
        "unexpected error: {err}"
    );
}

#[test]
fn namespace_manifest_requires_every_activity_counter() {
    for field in ["activity", "content_bytes", "file_revisions", "mutations"] {
        let encoded = control_document_with_payload_edit("manifest.v1.json", |payload| {
            if field == "activity" {
                payload.as_object_mut().expect("object").remove(field);
            } else {
                payload["activity"]
                    .as_object_mut()
                    .expect("activity")
                    .remove(field);
            }
        });
        assert_matches!(
            decode_namespace_manifest_json(&rezstd(&encoded)),
            Err(EnvelopeCodecError::PayloadDecode(message)) if message.contains("missing field")
        );
    }
}

#[test]
fn namespace_manifest_decode_rejects_wrong_format_version_cleanly() {
    let encoded = encode_namespace_manifest_json(sample_manifest_payload())
        .expect("manifest")
        .into_bytes();
    let mut document: serde_json::Value =
        serde_json::from_slice(&unzstd(&encoded)).expect("decode document");
    for version in [0, 2, 3, 7] {
        document["format_version"] = serde_json::Value::from(version);
        let wrong_version = serde_json::to_vec(&document).expect("encode document");
        let err = decode_namespace_manifest_json(&rezstd(&wrong_version))
            .expect_err("wrong version must be rejected");
        assert_matches!(
            err,
            EnvelopeCodecError::UnsupportedFormatVersion {
                found,
                supported: 1,
                ..
            } if found == version,
            "unexpected error: {err}"
        );
    }
}

#[test]
fn namespace_manifest_decode_rejects_tampered_payload_as_checksum_mismatch() {
    let encoded = encode_namespace_manifest_json(sample_manifest_payload())
        .expect("manifest")
        .into_bytes();
    let mut document: serde_json::Value =
        serde_json::from_slice(&unzstd(&encoded)).expect("decode document");
    document["payload"]["head_seq"] = serde_json::Value::from(999);
    let tampered = serde_json::to_vec(&document).expect("encode tampered document");

    let err = decode_namespace_manifest_json(&rezstd(&tampered))
        .expect_err("tampered payload must be rejected");
    assert_matches!(
        err,
        EnvelopeCodecError::ChecksumMismatch { .. },
        "unexpected error: {err}"
    );
}

#[test]
fn namespace_manifest_decode_rejects_unknown_fields_at_every_level() {
    let payload = sample_manifest_payload();
    let encoded = encode_namespace_manifest_json(payload)
        .expect("manifest")
        .into_bytes();
    for path in [
        "",
        "/activity",
        "/runs/0",
        "/runs/0/segments/0",
        "/runs/0/segments/0/checksum",
        "/runs/0/segments/0/index_block",
        "/runs/0/segments/0/filter_block",
    ] {
        let mut document: serde_json::Value =
            serde_json::from_slice(&unzstd(&encoded)).expect("document");
        document["payload"]
            .pointer_mut(path)
            .expect("fixture object")["field_from_the_future"] = serde_json::Value::from(true);
        let payload = serde_json::to_string(&document["payload"]).expect("payload");
        let checksum = serde_json::to_string(&sha256_digest(payload.as_bytes())).expect("checksum");
        let future_document = format!(
            "{{\"kind\":{},\"format_version\":{},\"payload_digest\":{},\"payload\":{}}}",
            document["kind"], document["format_version"], checksum, payload,
        );
        let error = decode_namespace_manifest_json(&rezstd(future_document.as_bytes()))
            .expect_err("unknown durable fields must be rejected");
        assert_matches!(
            error,
            EnvelopeCodecError::PayloadDecode(message)
            if message.contains("unknown field") && message.contains("field_from_the_future"),
            "path {path}"
        );
    }
}

#[test]
fn immutable_envelopes_reject_unknown_fields() {
    let mut manifest = unzstd(
        &encode_namespace_manifest_json(sample_manifest_payload())
            .expect("manifest")
            .into_bytes(),
    );
    assert_eq!(manifest.pop(), Some(b'}'));
    manifest.extend_from_slice(br#", "field_from_the_future": true}"#);
    assert_matches!(
        decode_namespace_manifest_json(&rezstd(&manifest)),
        Err(EnvelopeCodecError::EnvelopeDecode(message))
            if message.contains("field_from_the_future")
    );

    let encoded = unzstd(
        &encode_wal_object_envelope_zstd(sample_wal_payload())
            .expect("wal")
            .into_bytes(),
    );
    let mut document: ciborium::Value =
        ciborium::de::from_reader(encoded.as_slice()).expect("document");
    with_future_field(&mut document);
    let mut future = Vec::new();
    ciborium::ser::into_writer(&document, &mut future).expect("encode document");
    assert_matches!(
        decode_wal_object_envelope_zstd(&rezstd(&future)),
        Err(WalCodecError::Envelope(EnvelopeCodecError::EnvelopeDecode(message)))
            if message.contains("field_from_the_future")
    );
}

// Pins the durable delta and precondition wire names from format.md 6.6
// ("Operations and WAL deltas") and B.3 ("Preconditions").

#[test]
fn wal_delta_wire_tags_match_spec_names() {
    let cases = [
        (
            serde_json::to_value(WalDelta::CreateInode {
                inode_id: ROOT_INODE_ID,
                inode_kind: InodeKind::Directory,
            }),
            "create_inode",
        ),
        (
            serde_json::to_value(WalDelta::BindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("a").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("a").expect("valid display name"),
                child_inode_id: InodeId(2),
                child_kind: loonfs_types::InodeKind::File,
                child_created_by: actor(),
                child_created_at_ms: 4_000,
                revision: Some(sample_revision_summary()),
            }),
            "bind_direntry",
        ),
        (
            serde_json::to_value(WalDelta::UnbindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("a").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("a").expect("valid display name"),
                child_inode_id: InodeId(2),
                child_kind: loonfs_types::InodeKind::File,
                child_created_by: actor(),
                child_created_at_ms: 4_000,
                target: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: CommitSeq(1),
                    delta_index: 0,
                },
            }),
            "unbind_direntry",
        ),
        (
            serde_json::to_value(WalDelta::AppendFileRevision {
                inode_id: InodeId(2),
                parent_inode_id: loonfs_types::ROOT_INODE_ID,
                name_key: loonfs_types::NameKey::parse("file.txt").expect("name key"),
                display_name: loonfs_types::DisplayName::parse("file.txt").expect("display name"),
                bind_position: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: loonfs_types::CommitSeq(1),
                    delta_index: 0,
                },
                child_created_by: loonfs_types::ActorId::loonfs(),
                child_created_at_ms: 0,
                revision_no: RevisionNo(1),
                content_ref: sample_content_ref(),
                layout: None,
                append_offset: None,
            }),
            "append_file_revision",
        ),
        (
            serde_json::to_value(WalDelta::TombstoneSubtree {
                root_inode_id: InodeId(2),
                root_kind: InodeKind::File,
                deleted_binding: DeletedBinding {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: name_key("a"),
                    display_name: loonfs_types::DisplayName::parse("a")
                        .expect("valid display name"),
                },
            }),
            "tombstone_subtree",
        ),
        (
            serde_json::to_value(WalDelta::RevokeSubtreeTombstone {
                root_inode_id: InodeId(2),
                target: DeltaPosition {
                    committed_seq: CommitSeq(1),
                    delta_index: 1,
                },
            }),
            "revoke_subtree_tombstone",
        ),
        (
            serde_json::to_value(WalDelta::AppendAttributesRevision {
                inode_id: InodeId(2),
                attributes_revision_no: AttributesRevisionNo(1),
                attributes: Attributes::default(),
            }),
            "append_attributes_revision",
        ),
        (
            serde_json::to_value(WalDelta::AppendAccessRevision {
                inode_id: InodeId(2),
                access_revision_no: AccessRevisionNo(1),
                boundary: false,
                grants: AccessGrants::default(),
            }),
            "append_access_revision",
        ),
    ];
    for (value, expected_tag) in cases {
        let value = value.expect("serialize delta");
        assert_eq!(value["kind"], expected_tag, "in {value}");
    }
}

/// A delete by path: the tombstone records the binding it removed.
fn sample_tombstone_set_row() -> MetadataRow {
    MetadataRow::Tombstone(loonfs_types::format::manifest::SubtreeTombstoneRecord {
        root_inode_id: InodeId(5),
        committed_seq: CommitSeq(8),
        delta_index: 0,
        commit_id: commit_id(),
        action: TombstoneRowAction::Set {
            root_kind: InodeKind::Directory,
            deleted_binding: DeletedBinding {
                parent_inode_id: ROOT_INODE_ID,
                name_key: name_key("docs-archive"),
                display_name: loonfs_types::DisplayName::parse("Docs-Archive")
                    .expect("valid display name"),
            },
        },
        committed_at_ms: 4_000,
        committed_by: actor(),
    })
}

/// The restore that cancels it, naming the exact position it revokes.
fn sample_tombstone_revoke_row() -> MetadataRow {
    MetadataRow::Tombstone(loonfs_types::format::manifest::SubtreeTombstoneRecord {
        root_inode_id: InodeId(5),
        committed_seq: CommitSeq(9),
        delta_index: 0,
        commit_id: commit_id(),
        action: TombstoneRowAction::Revoke {
            target: DeltaPosition {
                committed_seq: CommitSeq(8),
                delta_index: 0,
            },
        },
        committed_at_ms: 4_100,
        committed_by: actor(),
    })
}

/// A second deletion of the same root, after the restore above.
fn sample_tombstone_reset_row() -> MetadataRow {
    MetadataRow::Tombstone(loonfs_types::format::manifest::SubtreeTombstoneRecord {
        root_inode_id: InodeId(5),
        committed_seq: CommitSeq(10),
        delta_index: 0,
        commit_id: commit_id(),
        action: TombstoneRowAction::Set {
            root_kind: InodeKind::Directory,
            deleted_binding: DeletedBinding {
                parent_inode_id: ROOT_INODE_ID,
                name_key: name_key("docs-archive"),
                display_name: loonfs_types::DisplayName::parse("Docs-Archive")
                    .expect("valid display name"),
            },
        },
        committed_at_ms: 4_200,
        committed_by: actor(),
    })
}

/// One root's tombstone events in key order, which is newest first.
fn sample_tombstone_rows() -> [MetadataRow; 3] {
    [
        sample_tombstone_reset_row(),
        sample_tombstone_revoke_row(),
        sample_tombstone_set_row(),
    ]
}

/// The trash row the materializer derives from the set above. It
/// carries the deletion's stamp and the binding the trash entry renders, both
/// copied from the tombstone event.
fn sample_trash_listed_row() -> MetadataRow {
    MetadataRow::Trash(loonfs_types::format::manifest::TrashRecord {
        root_inode_id: InodeId(5),
        deletion_seq: CommitSeq(8),
        action: TrashRowAction::Listed {
            root_kind: loonfs_types::InodeKind::Directory,
            deleted_at_ms: 4_000,
            deleted_by: actor(),
            deleted_binding: DeletedBinding {
                parent_inode_id: ROOT_INODE_ID,
                name_key: name_key("docs-archive"),
                display_name: loonfs_types::DisplayName::parse("Docs-Archive")
                    .expect("valid display name"),
            },
        },
    })
}

/// The trash row the materializer derives from the revoke above. It
/// repeats the deletion's sequence rather than the restore's, so the two rows
/// share a key prefix, and its rank sorts it ahead of the row it removes.
fn sample_trash_removed_row() -> MetadataRow {
    MetadataRow::Trash(loonfs_types::format::manifest::TrashRecord {
        root_inode_id: InodeId(5),
        deletion_seq: CommitSeq(8),
        action: TrashRowAction::Removed {
            removed_seq: CommitSeq(9),
        },
    })
}

/// An attribute revision that cleared the map. The empty map has an encoding
/// of its own, so the sample carries a row that states it.
fn sample_cleared_attributes_row() -> MetadataRow {
    MetadataRow::AttributesRevision(loonfs_types::format::manifest::AttributesRevisionRecord {
        inode_id: InodeId(2),
        attributes_revision_no: AttributesRevisionNo(3),
        committed_seq: CommitSeq(7),
        commit_id: commit_id(),
        delta_index: 1,
        committed_by: actor(),
        committed_at_ms: 7_000,
        attributes: Attributes::default(),
    })
}

/// An attribute revision that states a populated map.
fn sample_populated_attributes_row() -> MetadataRow {
    MetadataRow::AttributesRevision(loonfs_types::format::manifest::AttributesRevisionRecord {
        inode_id: InodeId(5),
        attributes_revision_no: AttributesRevisionNo(2),
        committed_seq: CommitSeq(5),
        commit_id: commit_id(),
        delta_index: 0,
        committed_by: actor(),
        committed_at_ms: 5_000,
        attributes: sample_attributes(),
    })
}

fn sample_cleared_access_row() -> MetadataRow {
    MetadataRow::AccessRevision(loonfs_types::format::manifest::AccessRevisionRecord {
        inode_id: InodeId(2),
        access_revision_no: AccessRevisionNo(3),
        committed_seq: CommitSeq(7),
        commit_id: commit_id(),
        delta_index: 1,
        committed_by: actor(),
        committed_at_ms: 7_000,
        boundary: true,
        grants: AccessGrants::default(),
    })
}

fn sample_populated_access_row() -> MetadataRow {
    MetadataRow::AccessRevision(loonfs_types::format::manifest::AccessRevisionRecord {
        inode_id: InodeId(5),
        access_revision_no: AccessRevisionNo(2),
        committed_seq: CommitSeq(5),
        commit_id: commit_id(),
        delta_index: 0,
        committed_by: actor(),
        committed_at_ms: 5_000,
        boundary: false,
        grants: sample_grants(),
    })
}

fn sample_commit_receipt_row() -> MetadataRow {
    MetadataRow::CommitReceipt(loonfs_types::format::manifest::CommitReceiptRecord {
        commit_id: commit_id(),
        committed_seq: CommitSeq(9),
    })
}

fn sample_commit_row() -> MetadataRow {
    MetadataRow::Commit(WalCommitPayload {
        committed_seq: CommitSeq(9),
        commit_id: commit_id(),
        committed_by: actor(),
        semantic_commit_fingerprint: CommitFingerprint::parse(format!(
            "v1:sha256:{}",
            loonfs_types::sha256_hex(b"golden")
        ))
        .expect("fingerprint"),
        committed_at_ms: 9_000,
        message: None,
        merge: None,
        deltas: vec![
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 0,
                delta: WalDelta::CreateInode {
                    inode_id: InodeId(2),
                    inode_kind: InodeKind::Directory,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 1,
                delta: WalDelta::BindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: name_key("reports"),
                    display_name: loonfs_types::DisplayName::parse("Reports")
                        .expect("valid display name"),
                    child_inode_id: InodeId(2),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 9_000,
                    revision: None,
                },
            },
        ],
        inline_content: Vec::new(),
    })
}

/// A commit row of a merge, whose merge record a fold copies from the WAL.
fn sample_merge_commit_row() -> MetadataRow {
    let MetadataRow::Commit(mut record) = sample_commit_row() else {
        panic!("the sample commit row is a commit row");
    };
    record.merge = Some(sample_merge());
    MetadataRow::Commit(record)
}

/// Merge index rows of two forks, in row-key order: one fork's two merges
/// newest first, the newer of them covered by a rebase's new fork, then the
/// other fork's merge.
fn sample_merge_index_rows() -> [MetadataRow; 3] {
    [
        ("demo-fork", 41, 30, 36, "demo-rebase"),
        ("demo-fork", 20, 12, 30, "demo-fork"),
        ("demo-other", 33, 5, 9, "demo-other"),
    ]
    .map(
        |(source, committed_seq, after_seq, through_seq, covered_by)| {
            MetadataRow::Merge(loonfs_types::format::manifest::MergeIndexRecord {
                source_namespace_id: NamespaceId::parse(source).expect("valid namespace id"),
                committed_seq: CommitSeq(committed_seq),
                source_after_seq: CommitSeq(after_seq),
                source_through_seq: CommitSeq(through_seq),
                covered_by_namespace_id: NamespaceId::parse(covered_by)
                    .expect("valid namespace id"),
            })
        },
    )
}

fn sample_inode_rows() -> [MetadataRow; 2] {
    [
        MetadataRow::Inode(loonfs_types::format::manifest::InodeRecord {
            inode_id: ROOT_INODE_ID,
            inode_kind: InodeKind::Directory,
            committed_seq: CommitSeq(1),
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 1_000,
        }),
        MetadataRow::Inode(loonfs_types::format::manifest::InodeRecord {
            inode_id: InodeId(2),
            inode_kind: InodeKind::File,
            committed_seq: CommitSeq(3),
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 3_000,
        }),
    ]
}

fn sample_revision_rows() -> [MetadataRow; 2] {
    [
        MetadataRow::FileRevision(loonfs_types::format::manifest::RevisionRecord {
            inode_id: InodeId(2),
            revision_no: RevisionNo(2),
            committed_seq: CommitSeq(4),
            commit_id: commit_id(),
            committed_at_ms: 4_000,
            committed_by: actor(),
            delta_index: 0,
            content_ref: sample_crc_content_ref(),
        }),
        MetadataRow::FileRevision(loonfs_types::format::manifest::RevisionRecord {
            inode_id: InodeId(2),
            revision_no: RevisionNo(1),
            committed_seq: CommitSeq(3),
            commit_id: commit_id(),
            committed_at_ms: 3_000,
            committed_by: actor(),
            delta_index: 0,
            content_ref: sample_content_ref(),
        }),
    ]
}

fn sample_segment_blocks() -> loonfs_types::format::segment_blocks::BuiltSegmentBlocks {
    use loonfs_types::format::segment_blocks::SegmentBlocksBuilder;
    // A tiny target block size forces several data blocks, so the fixture
    // pins block splitting, restart points, and the index shape at once.
    let mut builder = SegmentBlocksBuilder::new(
        std::num::NonZeroUsize::new(256).expect("target block size should be non-zero"),
    );
    let mut rows = vec![
        // `trash-` sorts after every other family prefix, so these two rows
        // close the segment in the last data block, which the fixture below
        // pins. The pair covers both actions: the removal that a restore
        // writes, and the listing it removes.
        sample_trash_removed_row(),
        sample_trash_listed_row(),
        // `attributes-revision-` sorts ahead of every other family prefix here, so the
        // attribute rows open the segment. The cleared state goes on the
        // lower inode so it is the smaller row that opens the family, and
        // pinning the empty map's encoding is the point of carrying two.
        sample_cleared_attributes_row(),
        sample_populated_attributes_row(),
        sample_commit_receipt_row(),
        MetadataRow::DirentryBinding(loonfs_types::format::manifest::DirentryBindingRecord {
            parent_inode_id: ROOT_INODE_ID,
            name_key: name_key("docs"),
            state: loonfs_types::format::manifest::DirentryBindingState::Bound {
                display_name: loonfs_types::DisplayName::parse("docs").expect("valid display name"),
                revision: Some(sample_revision_summary()),
            },
            child_inode_id: InodeId(2),
            child_kind: InodeKind::File,
            child_created_by: actor(),
            child_created_at_ms: 3_000,
            committed_seq: CommitSeq(3),
            delta_index: 0,
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 3_000,
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: CommitSeq(3),
                delta_index: 0,
            },
        }),
        MetadataRow::DirentryBinding(loonfs_types::format::manifest::DirentryBindingRecord {
            parent_inode_id: ROOT_INODE_ID,
            name_key: name_key("docs-archive"),
            state: loonfs_types::format::manifest::DirentryBindingState::Bound {
                display_name: loonfs_types::DisplayName::parse("docs-archive")
                    .expect("valid display name"),
                revision: None,
            },
            child_inode_id: InodeId(5),
            child_kind: loonfs_types::InodeKind::Directory,
            child_created_by: actor(),
            child_created_at_ms: 6_000,
            committed_seq: CommitSeq(6),
            delta_index: 0,
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 6_000,
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: CommitSeq(6),
                delta_index: 0,
            },
        }),
        MetadataRow::DirentryBinding(loonfs_types::format::manifest::DirentryBindingRecord {
            parent_inode_id: ROOT_INODE_ID,
            name_key: name_key("docs-archive"),
            child_inode_id: InodeId(5),
            child_kind: loonfs_types::InodeKind::Directory,
            child_created_by: actor(),
            child_created_at_ms: 6_000,
            committed_seq: CommitSeq(8),
            delta_index: 0,
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 8_000,
            bind_position: loonfs_types::format::manifest::DeltaPosition {
                committed_seq: CommitSeq(6),
                delta_index: 0,
            },
            state: loonfs_types::format::manifest::DirentryBindingState::Unbound {},
        }),
    ];
    rows.extend(sample_inode_rows());
    rows.extend(sample_revision_rows());
    rows.extend([sample_tombstone_set_row(), sample_tombstone_revoke_row()]);
    rows.push(sample_chain_bytes_row());
    rows.sort_by_key(MetadataRow::row_key);
    for row in &rows {
        let key = row.row_key();
        // Only a binding row's filter key depends on the family, and
        // `row_key` writes a binding row in `direntry_bindings`.
        let filter_key = row.filter_key_for_family(MetadataRowFamily::DirentryBindings);
        builder
            .push(&key, &filter_key, row)
            .expect("push sample row");
    }
    builder.build().expect("finish sample segment")
}

fn segment_section<'a>(
    bytes: &'a [u8],
    handle: &loonfs_types::format::segment_blocks::BlockHandle,
) -> &'a [u8] {
    let start = loonfs_types::usize_from_u64(handle.offset);
    &bytes[start..start + handle.stored_bytes as usize]
}

fn sample_segment_index(
    built: &loonfs_types::format::segment_blocks::BuiltSegmentBlocks,
) -> Vec<loonfs_types::format::segment_blocks::SegmentIndexEntry> {
    loonfs_types::format::segment_blocks::decode_index_block(
        segment_section(&built.bytes, &built.index),
        &built.index,
    )
    .expect("decode index")
}

/// Returns the index position of the block holding the first row of the family
/// `prefix` names. A guard locates its family this way rather than naming a
/// block position, because a family that starts sorting earlier pushes the
/// families after it into other blocks. A guard that named a position would
/// then read a block its family never reaches and assert nothing.
fn family_block_position(
    built: &loonfs_types::format::segment_blocks::BuiltSegmentBlocks,
    index: &[loonfs_types::format::segment_blocks::SegmentIndexEntry],
    prefix: &str,
) -> usize {
    use loonfs_types::format::segment_blocks::decode_data_block;
    for (position, entry) in index.iter().enumerate() {
        let block = decode_data_block(segment_section(&built.bytes, &entry.block), &entry.block)
            .expect("decode data block");
        if block.row_keys.iter().any(|key| key.starts_with(prefix)) {
            return position;
        }
    }
    panic!("the sample carries no row under `{prefix}`");
}

/// Counts the rows one block holds for the family `prefix` names, so a guard
/// can state that every row of the family was written to the block a fixture pins.
fn rows_under_prefix(
    block: &loonfs_types::format::segment_blocks::DecodedDataBlock,
    prefix: &str,
) -> usize {
    block
        .row_keys
        .iter()
        .filter(|key| key.starts_with(prefix))
        .count()
}

/// Reads back the block a fixture pins, so a decode test can state the rows it
/// expects to find there.
fn decode_golden_data_block(name: &str) -> loonfs_types::format::segment_blocks::DecodedDataBlock {
    use loonfs_types::format::segment_blocks::{decode_data_block, BlockHandle};
    let payload = read_golden(name);
    let stored = rezstd(&payload);
    let handle = BlockHandle {
        offset: 0,
        stored_bytes: u32::try_from(stored.len()).expect("the test value should fit u32"),
        decoded_bytes: u32::try_from(payload.len()).expect("the test value should fit u32"),
        crc32c: u32::try_from(crc_fast::checksum(
            crc_fast::CrcAlgorithm::Crc32Iscsi,
            &stored,
        ))
        .expect("a CRC-32 value should fit in 32 bits"),
    };
    decode_data_block(&stored, &handle).expect("decode golden data block")
}

fn assert_rows_match_single_block_golden(name: &str, rows: &[MetadataRow]) {
    use loonfs_types::format::segment_blocks::{decode_data_block, SegmentBlocksBuilder};

    let mut builder = SegmentBlocksBuilder::new(
        std::num::NonZeroUsize::new(4096).expect("target block size should be non-zero"),
    );
    for row in rows {
        let key = row.row_key();
        builder.push(&key, &key, row).expect("push golden row");
    }
    let built = builder.build().expect("finish golden segment");
    let index = sample_segment_index(&built);
    assert_eq!(index.len(), 1, "the row fixture should be one block");
    let entry = &index[0];
    let block = decode_data_block(segment_section(&built.bytes, &entry.block), &entry.block)
        .expect("decode golden block");
    assert_eq!(block.rows, rows);
    assert_matches_golden(name, &unzstd(segment_section(&built.bytes, &entry.block)));
}

#[test]
fn sst_block_data_payload_matches_golden_bytes() {
    let built = sample_segment_blocks();
    let index = sample_segment_index(&built);
    assert!(index.len() > 1, "sample should span several blocks");
    // Compare the decompressed block payload: zstd frames may differ across
    // zstd versions, the entry encoding (which the format defines) may not.
    assert_matches_golden(
        "sst_block_data.v1.bin",
        &unzstd(segment_section(&built.bytes, &index[index.len() - 1].block)),
    );
}

#[test]
fn sst_block_data_last_block_covers_the_trash_prefix() {
    let built = sample_segment_blocks();
    let index = sample_segment_index(&built);
    let last = index.len() - 1;
    let position = family_block_position(&built, &index, "trash-");
    assert_eq!(position, last, "the trash family closes the segment");
    let block = loonfs_types::format::segment_blocks::decode_data_block(
        segment_section(&built.bytes, &index[last].block),
        &index[last].block,
    )
    .expect("decode last block");
    assert_eq!(
        rows_under_prefix(&block, "trash-"),
        2,
        "both trash rows belong to the pinned last block: {:?}",
        block.row_keys
    );
}

#[test]
fn sst_block_data_golden_decodes_to_sample_rows() {
    let block = decode_golden_data_block("sst_block_data.v1.bin");
    assert_eq!(
        block.rows,
        [sample_trash_removed_row(), sample_trash_listed_row(),],
    );
    assert_eq!(block.row_keys[0], block.rows[0].row_key());
}

#[test]
fn sst_block_data_inode_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden("sst_block_data_inodes.v1.bin", &sample_inode_rows());
}

#[test]
fn sst_block_data_revision_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_file_revisions.v1.bin",
        &sample_revision_rows(),
    );
}

#[test]
fn sst_block_data_attribute_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_attributes_revisions.v1.bin",
        &[
            sample_cleared_attributes_row(),
            sample_populated_attributes_row(),
        ],
    );
}

#[test]
fn sst_block_data_access_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_access_revisions.v1.bin",
        &[sample_cleared_access_row(), sample_populated_access_row()],
    );
}

#[test]
fn sst_block_data_commit_receipt_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_commit_receipts.v1.bin",
        &[sample_commit_receipt_row()],
    );
}

#[test]
fn sst_block_data_commit_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden("sst_block_data_commits.v1.bin", &[sample_commit_row()]);
}

#[test]
fn sst_block_data_merge_commit_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_commits_merge.v1.bin",
        &[sample_merge_commit_row()],
    );
}

#[test]
fn sst_block_data_merge_index_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_merges.v1.bin",
        &sample_merge_index_rows(),
    );
}

#[test]
fn sst_block_data_merge_index_rows_reject_unknown_fields() {
    for row in &sample_merge_index_rows() {
        let mut encoded = row_cbor(row);
        with_future_field(&mut encoded);
        let refusal = assert_row_is_corrupt(&encoded, "a merge index row is strict");
        assert!(refusal.contains("field_from_the_future"), "{refusal}");
    }
}

#[test]
fn sst_block_data_tombstone_rows_match_golden_bytes() {
    assert_rows_match_single_block_golden(
        "sst_block_data_tombstones.v1.bin",
        &sample_tombstone_rows(),
    );
}

/// Re-encodes a row as the CBOR map another writer would have produced, so a
/// test can rewrite it entry by entry.
fn row_cbor(row: &MetadataRow) -> ciborium::Value {
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(row, &mut encoded).expect("encode row");
    ciborium::de::from_reader(encoded.as_slice()).expect("decode row map")
}

fn cbor_entry<'a>(value: &'a mut ciborium::Value, key: &str) -> &'a mut ciborium::Value {
    &mut value
        .as_map_mut()
        .unwrap_or_else(|| panic!("the value holding `{key}` is a map"))
        .iter_mut()
        .find(|(entry_key, _)| entry_key.as_text() == Some(key))
        .unwrap_or_else(|| panic!("map has `{key}` entry"))
        .1
}

fn cbor_map_of(value: &mut ciborium::Value) -> &mut Vec<(ciborium::Value, ciborium::Value)> {
    value.as_map_mut().expect("value is a map")
}

/// Returns the refusal an edited row produces, so the caller can pin which
/// rule fired rather than only that something did.
fn assert_row_is_corrupt(row: &ciborium::Value, why: &str) -> String {
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(row, &mut encoded).expect("encode edited row");
    match ciborium::de::from_reader::<MetadataRow, _>(encoded.as_slice()) {
        Ok(decoded) => panic!("{why}, but the row decoded as {decoded:?}"),
        Err(error) => error.to_string(),
    }
}

/// Decodes a row after applying an edit to its CBOR representation.
#[test]
fn tombstone_rows_reject_a_partial_deleted_binding() {
    for missing in ["parent_inode_id", "name_key", "display_name"] {
        let mut row = row_cbor(&sample_tombstone_set_row());
        let direntry = cbor_entry(cbor_entry(&mut row, "action"), "deleted_binding");
        cbor_map_of(direntry).retain(|(key, _)| key.as_text() != Some(missing));
        let refusal = assert_row_is_corrupt(&row, "two thirds of a binding is not a binding");
        assert!(
            refusal.contains(&format!("missing field `{missing}`")),
            "unexpected refusal: {refusal}"
        );
    }
}

#[test]
fn tombstone_set_rows_require_the_root_kind() {
    let mut row = row_cbor(&sample_tombstone_set_row());
    cbor_map_of(cbor_entry(&mut row, "action"))
        .retain(|(key, _)| key.as_text() != Some("root_kind"));
    let refusal = assert_row_is_corrupt(&row, "a `set` states the deleted root's kind");
    assert!(
        refusal.contains("missing field `root_kind`"),
        "unexpected refusal: {refusal}"
    );
}

#[test]
fn tombstone_rows_reject_unknown_fields_at_every_level() {
    let expected = sample_tombstone_set_row();
    let paths: [&[&str]; 3] = [&[], &["action"], &["action", "deleted_binding"]];

    for path in paths {
        let mut row = row_cbor(&expected);
        let mut target = &mut row;
        for key in path {
            target = cbor_entry(target, key);
        }
        with_future_field(target);
        let refusal = assert_row_is_corrupt(&row, "unknown durable fields must be rejected");
        assert!(
            refusal.contains("field_from_the_future"),
            "{path:?}: {refusal}"
        );
    }
}

#[test]
fn tombstone_revoke_rows_reject_a_deleted_binding() {
    let mut row = row_cbor(&sample_tombstone_revoke_row());
    cbor_map_of(cbor_entry(&mut row, "action")).push((
        ciborium::Value::from("deleted_binding"),
        sample_deleted_binding_cbor(),
    ));

    let refusal = assert_row_is_corrupt(&row, "a revoke carries no deleted binding");
    assert!(refusal.contains("deleted_binding"), "{refusal}");
}

#[test]
fn tombstone_rows_reject_flat_binding_fields() {
    let row = row_cbor(&sample_tombstone_set_row());
    let refusal = assert_row_is_corrupt(
        &with_flat_binding(row),
        "a `set` states its binding, even when it has none",
    );
    assert!(
        refusal.contains("missing field `deleted_binding`")
            || refusal.contains("unknown field `parent_inode_id`"),
        "unexpected refusal: {refusal}"
    );
}

#[test]
fn trash_rows_reject_missing_kind_or_binding() {
    let mut row = row_cbor(&sample_trash_listed_row());
    cbor_map_of(cbor_entry(&mut row, "action"))
        .retain(|(key, _)| key.as_text() != Some("root_kind"));
    let refusal = assert_row_is_corrupt(&row, "a listed action requires its root kind");
    assert!(
        refusal.contains("missing field `root_kind`"),
        "unexpected refusal: {refusal}"
    );

    for missing in ["parent_inode_id", "name_key", "display_name"] {
        let mut row = row_cbor(&sample_trash_listed_row());
        let direntry = cbor_entry(cbor_entry(&mut row, "action"), "deleted_binding");
        cbor_map_of(direntry).retain(|(key, _)| key.as_text() != Some(missing));
        let refusal = assert_row_is_corrupt(&row, "two thirds of a binding is not a binding");
        assert!(
            refusal.contains(&format!("missing field `{missing}`")),
            "unexpected refusal: {refusal}"
        );
    }

    let mut row = row_cbor(&sample_trash_listed_row());
    cbor_map_of(cbor_entry(&mut row, "action"))
        .retain(|(key, _)| key.as_text() != Some("deleted_binding"));
    let refusal =
        assert_row_is_corrupt(&row, "a `listed` states its binding, even when it has none");
    assert!(
        refusal.contains("missing field `deleted_binding`")
            || refusal.contains("unknown field `parent_inode_id`"),
        "unexpected refusal: {refusal}"
    );
}

#[test]
fn provenance_rows_reject_every_missing_required_field() {
    let cases = [
        (
            MetadataRow::Inode(loonfs_types::format::manifest::InodeRecord {
                inode_id: InodeId(2),
                inode_kind: InodeKind::File,
                committed_seq: CommitSeq(3),
                commit_id: commit_id(),
                committed_by: actor(),
                committed_at_ms: 3_000,
            }),
            &["commit_id", "committed_by", "committed_at_ms"][..],
        ),
        (
            MetadataRow::FileRevision(loonfs_types::format::manifest::RevisionRecord {
                inode_id: InodeId(2),
                revision_no: RevisionNo(1),
                committed_seq: CommitSeq(3),
                commit_id: commit_id(),
                committed_at_ms: 3_000,
                committed_by: actor(),
                delta_index: 0,
                content_ref: sample_content_ref(),
            }),
            &["commit_id", "committed_by"][..],
        ),
        (
            sample_tombstone_set_row(),
            &["commit_id", "committed_by"][..],
        ),
        (
            sample_binding_rows().remove(1),
            &[
                "commit_id",
                "committed_by",
                "committed_at_ms",
                "bind_position",
            ][..],
        ),
        (sample_trash_listed_row(), &["deleted_by"][..]),
        (
            sample_populated_attributes_row(),
            &["commit_id", "committed_by", "committed_at_ms"][..],
        ),
    ];

    for (row, required_fields) in cases {
        // The trash row states its attribution inside `action`;
        // every other row states it at the top level.
        let nested_in_action = matches!(
            row,
            MetadataRow::Trash(loonfs_types::format::manifest::TrashRecord { .. })
        );
        for required_field in required_fields {
            let mut encoded = row_cbor(&row);
            let map = if nested_in_action {
                cbor_map_of(cbor_entry(&mut encoded, "action"))
            } else {
                cbor_map_of(&mut encoded)
            };
            map.retain(|(key, _)| key.as_text() != Some(required_field));
            let refusal =
                assert_row_is_corrupt(&encoded, "version-one attributed row fields are required");
            assert!(
                refusal.contains(&format!("missing field `{required_field}`")),
                "unexpected refusal for `{required_field}`: {refusal}"
            );
        }
    }
}

#[test]
fn attribute_rows_reject_a_map_over_its_limits() {
    let mut row = row_cbor(&MetadataRow::AttributesRevision(
        loonfs_types::format::manifest::AttributesRevisionRecord {
            inode_id: InodeId(2),
            attributes_revision_no: AttributesRevisionNo(1),
            committed_seq: CommitSeq(5),
            commit_id: commit_id(),
            delta_index: 0,
            committed_by: actor(),
            committed_at_ms: 5_000,
            attributes: sample_attributes(),
        },
    ));
    let owner = cbor_entry(cbor_entry(&mut row, "attributes"), "owner");
    *owner = ciborium::Value::from("v".repeat(loonfs_types::MAX_ATTRIBUTE_VALUE_BYTES + 1));

    assert_row_is_corrupt(&row, "an oversized value is not a value this format stores");
}

/// The set row's binding, as the CBOR map another writer would have written.
fn sample_deleted_binding_cbor() -> ciborium::Value {
    let mut set = row_cbor(&sample_tombstone_set_row());
    cbor_entry(cbor_entry(&mut set, "action"), "deleted_binding").clone()
}

/// Moves binding fields out of `set` to test rejection of a malformed action.
fn with_flat_binding(mut row: ciborium::Value) -> ciborium::Value {
    cbor_map_of(cbor_entry(&mut row, "action"))
        .retain(|(key, _)| key.as_text() != Some("deleted_binding"));
    cbor_map_of(&mut row).append(cbor_map_of(&mut sample_deleted_binding_cbor()));
    row
}

#[test]
fn sst_block_filter_matches_golden_bytes_and_answers() {
    use loonfs_types::format::segment_blocks::decode_filter_block;
    let built = sample_segment_blocks();
    // The filter section is stored raw, so its bytes are pinned directly.
    let stored = segment_section(&built.bytes, &built.filter);
    assert_matches_golden("sst_block_filter.v1.bin", stored);
    let filter = decode_filter_block(stored, &built.filter).expect("decode filter");
    assert!(filter.may_contain(
        &MetadataRow::Inode(loonfs_types::format::manifest::InodeRecord {
            inode_id: ROOT_INODE_ID,
            inode_kind: InodeKind::Directory,
            committed_seq: CommitSeq(1),
            commit_id: commit_id(),
            committed_by: actor(),
            committed_at_ms: 1_000,
        })
        .row_key()
    ));
    assert!(!filter.may_contain("inode-99999999999999999999"));
    let MetadataRow::ChainBytes(chain_bytes) = sample_chain_bytes_row() else {
        panic!("the sample is a bytes row");
    };
    assert!(filter.may_contain(
        &loonfs_types::format::manifest::lookup_keys::chain_bytes_probe(&chain_bytes.content_id)
    ));
}

#[test]
fn sst_block_index_entry_schema_matches_golden_bytes() {
    use loonfs_types::format::segment_blocks::{BlockHandle, SegmentIndexEntry};
    // Fixed handle values: this fixture pins the index entry schema (field
    // names, order, integer widths) without coupling to zstd output.
    let entries = vec![SegmentIndexEntry {
        last_row_key: "inode-00000000000000000042".to_owned(),
        block: BlockHandle {
            offset: 7,
            stored_bytes: 512,
            decoded_bytes: 4096,
            crc32c: 0xdead_beef,
        },
    }];
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(&entries, &mut encoded).expect("encode index entries");
    assert_matches_golden("sst_block_index_entry.v1.cbor", &encoded);
    let decoded: Vec<SegmentIndexEntry> =
        ciborium::de::from_reader(encoded.as_slice()).expect("decode index entries");
    assert_eq!(decoded, entries);
}

#[test]
fn every_metadata_row_rejects_unknown_fields() {
    use loonfs_types::format::segment_blocks::decode_data_block;
    let built = sample_segment_blocks();
    for entry in sample_segment_index(&built) {
        let block = decode_data_block(segment_section(&built.bytes, &entry.block), &entry.block)
            .expect("decode fixture block");
        for row in block.rows {
            let mut encoded = row_cbor(&row);
            with_future_field(&mut encoded);
            let refusal = assert_row_is_corrupt(&encoded, "every durable row is strict");
            assert!(
                refusal.contains("field_from_the_future"),
                "{row:?}: {refusal}"
            );
        }
    }
}

/// Checks the two row values that have a variant without fields, an
/// `unbound` binding state and a `whole` extent object. Serde accepts and
/// drops an unknown field on a unit variant of a tagged enum, so each of
/// these variants has empty braces.
#[test]
fn row_variants_without_fields_reject_unknown_fields() {
    let mut unbound = row_cbor(&sample_binding_rows().remove(2));
    with_future_field(cbor_entry(&mut unbound, "state"));

    let mut whole = row_cbor(&sample_content_layout_row());
    let extent = cbor_entry(cbor_entry(&mut whole, "layout"), "extents")
        .as_array_mut()
        .expect("extents is an array")
        .first_mut()
        .expect("the sample's first extent is a whole object");
    with_future_field(cbor_entry(extent, "object"));

    for (row, why) in [
        (unbound, "an unbound state is strict"),
        (whole, "a whole extent object is strict"),
    ] {
        let refusal = assert_row_is_corrupt(&row, why);
        assert!(
            refusal.contains("field_from_the_future"),
            "{why}: {refusal}"
        );
    }
}

fn sample_content_layout_row() -> MetadataRow {
    let reference = sample_content_ref();
    MetadataRow::ContentLayout(loonfs_types::format::manifest::ContentLayoutRecord {
        content_id: reference.content_id.clone(),
        committed_seq: CommitSeq(2),
        size_bytes: 12,
        layout: loonfs_types::ContentLayout {
            creator_namespace_id: namespace_id(),
            rows_bytes: 0,
            extents: vec![
                loonfs_types::ContentExtent {
                    content_id: reference.content_id.clone(),
                    object: loonfs_types::ExtentObject::Whole {},
                    object_bytes: 8,
                    object_checksum: Checksum::crc64nvme(b"golden b"),
                    offset: 0,
                    length: 8,
                },
                loonfs_types::ContentExtent {
                    content_id: reference.content_id,
                    object: loonfs_types::ExtentObject::Span {
                        object_id: loonfs_types::SpanObjectId::parse(
                            "span_3fz8k1cm7d0q5wvbn2xh6atg9r",
                        )
                        .expect("span object id"),
                    },
                    object_bytes: 4,
                    object_checksum: Checksum::crc64nvme(b"ytes"),
                    offset: 0,
                    length: 4,
                },
            ],
        },
    })
}

#[test]
fn content_layout_rows_match_golden_bytes_and_lookup_grammar() {
    let row = sample_content_layout_row();
    let key = format!(
        "content-layout-{}-18446744073709551603-18446744073709551613",
        sample_content_ref().content_id.body()
    );
    assert_eq!(row.row_key(), key);
    assert_eq!(
        row.filter_key_for_family(MetadataRowFamily::ContentLayouts),
        format!("content-layout-{}", sample_content_ref().content_id.body())
    );
    assert_rows_match_single_block_golden(
        "sst_block_data_content_layouts.v1.bin",
        std::slice::from_ref(&row),
    );
    assert_eq!(
        decode_golden_data_block("sst_block_data_content_layouts.v1.bin").rows,
        std::slice::from_ref(&row)
    );
    let mut without_rows_bytes = row_cbor(&row);
    cbor_map_of(cbor_entry(&mut without_rows_bytes, "layout"))
        .retain(|(key, _)| key.as_text() != Some("rows_bytes"));
    let refusal = assert_row_is_corrupt(&without_rows_bytes, "a layout states its rows bytes");
    assert!(refusal.contains("missing field `rows_bytes`"), "{refusal}");
}

fn sample_chain_bytes_row() -> MetadataRow {
    MetadataRow::ChainBytes(loonfs_types::format::manifest::ChainBytesRecord {
        content_id: sample_content_ref().content_id,
        offset: 12,
        committed_seq: CommitSeq(3),
        bytes: b"golden tail".to_vec(),
    })
}

#[test]
fn chain_bytes_rows_match_golden_bytes_and_lookup_grammar() {
    let row = sample_chain_bytes_row();
    assert_eq!(
        row.row_key(),
        format!(
            "chain-bytes-{}-00000000000000000012",
            sample_content_ref().content_id.body()
        )
    );
    assert_eq!(
        row.filter_key_for_family(MetadataRowFamily::ChainBytes),
        format!("chain-bytes-{}", sample_content_ref().content_id.body())
    );
    // The bytes are a CBOR byte string, not an array of integers.
    assert_matches!(
        cbor_entry(&mut row_cbor(&row), "bytes"),
        ciborium::Value::Bytes(bytes) if bytes == b"golden tail"
    );
    assert_rows_match_single_block_golden(
        "sst_block_data_chain_bytes.v1.bin",
        std::slice::from_ref(&row),
    );
    assert_eq!(
        decode_golden_data_block("sst_block_data_chain_bytes.v1.bin").rows,
        [row]
    );
}

/// Checks the CBOR size of a bytes row that stores 1 KiB, which estimates
/// of a fold's segment bytes depend on. With the largest offset and
/// sequence number, the row's fields other than its bytes add 109 bytes.
#[test]
fn a_one_kib_bytes_row_round_trips_in_at_most_1133_bytes() {
    let MetadataRow::ChainBytes(record) = sample_chain_bytes_row() else {
        panic!("the sample is a bytes row");
    };
    let row = MetadataRow::ChainBytes(loonfs_types::format::manifest::ChainBytesRecord {
        offset: u64::MAX,
        committed_seq: CommitSeq(loonfs_types::MAX_PUBLIC_INTEGER),
        bytes: vec![0xa5; 1024],
        ..record
    });
    let mut encoded = Vec::new();
    ciborium::ser::into_writer(&row, &mut encoded).expect("encode row");
    assert_eq!(encoded.len(), 1_133);
    let decoded: MetadataRow = ciborium::de::from_reader(encoded.as_slice()).expect("decode row");
    assert_eq!(decoded, row);
}

#[test]
fn inline_commit_wire_bytes_match_golden() {
    use loonfs_types::{AbsolutePath, CreateCommitRequest, FilesystemOperation};
    let request = CreateCommitRequest {
        commit_id: CommitId::parse("inline-wire").expect("commit id"),
        message: None,
        content_tokens: Vec::new(),
        preconditions: Vec::new(),
        operations: vec![
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/binary").expect("path"),
                content: loonfs_types::FileContent::Inline(vec![0, 255, 128, 1]),
                behavior: loonfs_types::DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
            FilesystemOperation::CreateFileByInode {
                parent_inode_id: ROOT_INODE_ID,
                display_name: loonfs_types::DisplayName::parse("empty").expect("name"),
                content: loonfs_types::FileContent::Inline(Vec::new()),
            },
            FilesystemOperation::PutFileRevisionByInode {
                inode_id: InodeId(2),
                content: loonfs_types::FileContent::Inline(b"same".to_vec()),
                expected_revision_no: RevisionNo(1),
            },
        ],
    };
    let bytes = serde_json::to_vec_pretty(&request).expect("wire request");
    assert_matches_golden("commit_inline_content.v1.json", &bytes);
    assert_eq!(
        serde_json::from_slice::<CreateCommitRequest>(&bytes).expect("decode"),
        request
    );
}

#[test]
fn commit_precondition_wire_shapes_match_golden() {
    use loonfs_types::{
        AbsolutePath, CommitPrecondition, CreateCommitRequest, ErrorDetails, FilesystemOperation,
    };

    let request = CreateCommitRequest::single(
        CommitId::parse("preconditions").expect("commit id"),
        None,
        FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse("/docs").expect("path"),
            parents: false,
        },
    );
    let with_preconditions = request.clone().preconditions(vec![
        CommitPrecondition::NamespaceHead {
            expected_head_seq: CommitSeq(42),
        },
        CommitPrecondition::FileRevision {
            inode_id: InodeId(42),
            expected_revision_no: RevisionNo(3),
        },
        CommitPrecondition::PathBinding {
            path: AbsolutePath::parse("/docs/input").expect("path"),
            expected_inode_id: InodeId(42),
            expected_binding_version: Some(
                loonfs_types::BindingVersion::parse("aaaa").expect("version"),
            ),
        },
        CommitPrecondition::PathAbsence {
            path: AbsolutePath::parse("/docs/missing").expect("path"),
        },
        CommitPrecondition::InodeBinding {
            inode_id: InodeId(42),
            expected_binding_version: loonfs_types::BindingVersion::parse("aaaa").expect("version"),
        },
        CommitPrecondition::NameAbsence {
            parent_inode_id: InodeId(7),
            display_name: loonfs_types::DisplayName::parse("missing").expect("name"),
        },
        CommitPrecondition::AttributesRevision {
            inode_id: InodeId(42),
            expected_attributes_revision_no: loonfs_types::AttributesRevisionNo(2),
        },
    ]);
    let details = ErrorDetails {
        precondition_index: Some(0),
        expected_head_seq: Some(CommitSeq(42)),
        actual_head_seq: Some(CommitSeq(43)),
        expected_binding_version: Some(
            loonfs_types::BindingVersion::parse("aaaa").expect("version"),
        ),
        actual_binding_version: Some(loonfs_types::BindingVersion::parse("bbbb").expect("version")),
        ..ErrorDetails::default()
    };
    let bytes =
        serde_json::to_vec_pretty(&(request, &with_preconditions, details)).expect("wire shapes");
    assert_matches_golden("commit_preconditions.v1.json", &bytes);
    let (_, decoded, _): (CreateCommitRequest, CreateCommitRequest, ErrorDetails) =
        serde_json::from_slice(&bytes).expect("decode wire shapes");
    assert_eq!(decoded, with_preconditions);
}

#[test]
fn deleted_namespace_error_details_match_golden() {
    let details = loonfs_types::ErrorDetails {
        namespace_id: Some(NamespaceId::parse("deleted").expect("namespace id")),
        ..Default::default()
    };
    let bytes = serde_json::to_vec_pretty(&details).expect("error details");
    assert_matches_golden("namespace_deleted_details.v1.json", &bytes);
    let decoded: loonfs_types::ErrorDetails = serde_json::from_slice(&bytes).expect("details");
    assert_eq!(decoded, details);
}

#[test]
fn name_folding_matches_the_fixed_unicode_corpus() {
    #[derive(Serialize)]
    struct NameVector {
        display_name: &'static str,
        name_key: String,
    }

    let display_names = [
        "Cafe\u{301}.TXT",
        "CAFÉ.txt",
        "Straße",
        "STRASSE",
        "ẞ",
        "ﬀ",
        "ﬃ",
        "FFI",
        "Σ",
        "σ",
        "ς",
        "ΟΣ",
        "ΐ",
        "Ϊ\u{301}",
        "I",
        "i",
        "İ",
        "i\u{307}",
        "ı",
        "Kelvin",
        "Ångström",
        "A\u{30a}ngstro\u{308}m",
        "МОСКВА",
        "Αθήνα",
        "東京",
        "العربية",
        "שלום",
        "नमस्ते",
        "\u{1100}\u{1161}",
        "가",
        "𐐀",
        "Ა",
        "ა",
        "Ꞹ",
        "ꞹ",
        "Ɤ",
        "ɤ",
        "Ꭰ",
        "ꭰ",
        "readme-123.txt",
        "123_+-",
    ];
    let corpus: Vec<_> = display_names
        .into_iter()
        .map(|display_name| NameVector {
            display_name,
            name_key: loonfs_types::name_key_for_display_name(display_name),
        })
        .collect();
    let mut bytes = serde_json::to_vec_pretty(&corpus).expect("encode folding corpus");
    bytes.push(b'\n');
    assert_matches_golden("name_folding.v1.json", &bytes);
}

#[test]
fn namespace_manifest_lifecycle_variants_match_golden_bytes() {
    for (name, payload) in [
        ("manifest.deleted.v1.json", sample_deleted_manifest()),
        ("manifest.fork.v1.json", sample_fork_manifest()),
        (
            "manifest.initializing.v1.json",
            sample_initializing_manifest(),
        ),
        ("manifest.rebase.v1.json", sample_rebase_manifest()),
        (
            "manifest.retention_window.v1.json",
            sample_retention_window_manifest(),
        ),
        ("manifest.extensions.v1.json", sample_extensions_manifest()),
    ] {
        assert_manifest_matches_golden(name, payload);
    }
}

#[test]
fn an_extension_entry_keeps_the_members_core_does_not_interpret() {
    let encoded = control_document_with_payload_edit("manifest.extensions.v1.json", |payload| {
        payload["extensions"]["grep"]["reorganization"] = serde_json::json!({"output_run_no": 3});
    });
    let decoded = decode_namespace_manifest_json(&rezstd(&encoded))
        .expect("an entry's own members decode")
        .into_payload();
    let entry = &decoded.extensions[&ExtensionName::parse("grep").expect("valid name")];
    assert_eq!(
        entry.state()["reorganization"],
        serde_json::json!({"output_run_no": 3})
    );
    assert_eq!(
        entry.runs,
        sample_extensions_manifest()
            .extensions
            .into_values()
            .next()
            .expect("entry")
            .runs
    );

    // Core decodes the segments an entry lists, so a descriptor rejects an
    // unknown field, and an entry needs its version and a positive change
    // number (an entry written before entries had change numbers doesn't
    // decode, as the pre-release rule of "Strict decoding and evolution"
    // requires).
    for edit in [
        (|payload: &mut serde_json::Value| {
            payload["extensions"]["grep"]["runs"][0]["path"] = serde_json::Value::from("x");
        }) as fn(&mut serde_json::Value),
        |payload| {
            payload["extensions"]["grep"]
                .as_object_mut()
                .expect("entry")
                .remove("format_version");
        },
        |payload| {
            payload["extensions"]["grep"]
                .as_object_mut()
                .expect("entry")
                .remove("change_no");
        },
        |payload| {
            payload["extensions"]["grep"]["change_no"] = serde_json::Value::from(0);
        },
        |payload| {
            payload["extensions"]["Grep"] = payload["extensions"]["grep"].clone();
        },
    ] {
        let encoded = control_document_with_payload_edit("manifest.extensions.v1.json", edit);
        assert_matches!(
            decode_namespace_manifest_json(&rezstd(&encoded)),
            Err(EnvelopeCodecError::PayloadDecode(_))
        );
    }
}

/// Checks that a manifest whose retention window is zero or shorter than the
/// grace window doesn't decode.
#[test]
fn namespace_manifest_rejects_a_retention_window_shorter_than_the_grace_window() {
    for (window_ms, expected) in [
        (0, "nonzero"),
        (
            loonfs_types::limits::GC_GRACE_WINDOW_MS - 1,
            "shorter than the grace window",
        ),
    ] {
        let encoded =
            control_document_with_payload_edit("manifest.retention_window.v1.json", |payload| {
                payload["retention_window_ms"] = serde_json::Value::from(window_ms);
            });
        assert_matches!(
            decode_namespace_manifest_json(&rezstd(&encoded)),
            Err(EnvelopeCodecError::PayloadDecode(message)) if message.contains(expected),
            "{window_ms}"
        );
    }
}

/// The rows of one edge: the file's bind at sequence 3, the summary row that
/// its second revision wrote at sequence 4, and the unbind at sequence 5.
fn sample_binding_rows() -> Vec<MetadataRow> {
    use loonfs_types::format::manifest::DirentryBindingState;
    let bound = |revision_no: u64| DirentryBindingState::Bound {
        display_name: loonfs_types::DisplayName::parse("Report.txt").expect("display name"),
        revision: Some(loonfs_types::format::manifest::RevisionSummary {
            revision_no: RevisionNo(revision_no),
            ..sample_revision_summary()
        }),
    };
    vec![
        sample_binding_row(bound(1), 3, 1, (3, 1)),
        sample_binding_row(bound(2), 4, 0, (3, 1)),
        sample_binding_row(DirentryBindingState::Unbound {}, 5, 0, (3, 1)),
    ]
}

/// Checks the encoding of both binding indexes: the slot index stores the
/// edge's binding events and its summary row, the child index stores the
/// binding events alone, and both sort the edge newest first.
#[test]
fn binding_index_blocks_pin_both_slot_values_and_key_orders() {
    use loonfs_types::format::segment_blocks::SegmentBlocksBuilder;
    for (family, fixture) in [
        (
            MetadataRowFamily::DirentryBindings,
            "sst_block_data_direntry_bindings.v1.bin",
        ),
        (
            MetadataRowFamily::DirentryBindingsByChild,
            "sst_block_data_direntry_bindings_by_child.v1.bin",
        ),
    ] {
        let mut rows: Vec<MetadataRow> = sample_binding_rows()
            .into_iter()
            .filter(|row| {
                family == MetadataRowFamily::DirentryBindings
                    || matches!(row, MetadataRow::DirentryBinding(binding) if binding.is_binding_event())
            })
            .collect();
        rows.reverse();
        let mut builder =
            SegmentBlocksBuilder::new(std::num::NonZeroUsize::new(4096).expect("nonzero target"));
        for row in &rows {
            builder
                .push(
                    &row.row_key_for_family(family),
                    &row.filter_key_for_family(family),
                    row,
                )
                .expect("push row newest first");
        }
        let built = builder.build().expect("finish block");
        let index = sample_segment_index(&built);
        assert_eq!(index.len(), 1);
        assert_matches_golden(
            fixture,
            &unzstd(segment_section(&built.bytes, &index[0].block)),
        );
        let decoded = decode_golden_data_block(fixture);
        assert_eq!(decoded.rows, rows);
        assert_eq!(
            decoded.row_keys,
            rows.iter()
                .map(|row| row.row_key_for_family(family))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn mixed_family_block_pins_binding_values_beside_other_rows() {
    let mut rows = sample_binding_rows();
    rows.extend(sample_inode_rows());
    rows.extend(sample_revision_rows());
    rows.sort_by_key(MetadataRow::row_key);
    let fixture = "sst_block_data_mixed.v1.bin";
    assert_rows_match_single_block_golden(fixture, &rows);
    assert_eq!(decode_golden_data_block(fixture).rows, rows);
}
