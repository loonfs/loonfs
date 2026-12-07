//! Behavior tests for metadata materialization: WAL-delta application,
//! index maintenance, and seq-gated queries.

use super::*;
use crate::error::CoreError;
use crate::segment::VerifiedMetadataSegments;
use loonfs_test_support::stores::MemoryStore;
use loonfs_types::format::manifest::DeletedBinding;
use loonfs_types::format::wal::{WalCommitDelta, WalCommitPayload, WalDelta, WalInlineContent};
use loonfs_types::ChecksumAlgorithm;
use loonfs_types::ContentId;
use loonfs_types::ROOT_INODE_ID;
use loonfs_types::{
    AbsolutePath, AccessGrants, AccessRevisionNo, ActorId, AttributeKey, AttributeValue,
    Attributes, AttributesRevisionNo, CommitId, CommitSeq, ContentRef, InodeId, InodeKind, NameKey,
    RevisionNo,
};
use std::assert_matches;

fn actor() -> ActorId {
    loonfs_test_support::test_actor()
}

fn commit_id(seq: u64) -> CommitId {
    CommitId::parse(format!("c_metadata_{seq}")).expect("commit id")
}

fn name_key(value: &str) -> NameKey {
    NameKey::parse(value).expect("valid name key")
}

fn inode(inode_id: InodeId, inode_kind: InodeKind, seq: u64) -> InodeRecord {
    InodeRecord {
        inode_id,
        inode_kind,
        committed_seq: CommitSeq(seq),
        commit_id: commit_id(seq),
        committed_by: actor(),
        committed_at_ms: 4_200,
    }
}

/// A row that binds `child` at `name_key` under `parent`, written at `seq` and
/// `delta_index`. A file child carries a revision and a directory child doesn't.
fn bound(
    parent: InodeId,
    name_key: &str,
    display_name: &str,
    child: InodeId,
    kind: InodeKind,
    seq: u64,
    delta_index: u32,
) -> DirentryBindingRecord {
    DirentryBindingRecord {
        parent_inode_id: parent,
        name_key: NameKey::parse(name_key).expect("valid name key"),
        state: loonfs_types::format::manifest::DirentryBindingState::Bound {
            display_name: loonfs_types::DisplayName::parse(display_name)
                .expect("valid display name"),
            revision: (kind == InodeKind::File).then(crate::test_support::revision_summary),
        },
        child_inode_id: child,
        child_kind: kind,
        child_created_by: actor(),
        child_created_at_ms: 4_200,
        committed_seq: CommitSeq(seq),
        delta_index,
        commit_id: crate::test_support::binding_commit_id(),
        committed_by: loonfs_types::ActorId::loonfs(),
        committed_at_ms: 0,
        bind_position: loonfs_types::format::manifest::DeltaPosition {
            committed_seq: CommitSeq(seq),
            delta_index,
        },
    }
}

/// A row that unbinds `child` from `name_key` under `parent`, written at `seq`
/// and `delta_index`.
fn unbound(
    parent: InodeId,
    name_key: &str,
    child: InodeId,
    kind: InodeKind,
    seq: u64,
    delta_index: u32,
) -> DirentryBindingRecord {
    DirentryBindingRecord {
        state: loonfs_types::format::manifest::DirentryBindingState::Unbound {},
        ..bound(parent, name_key, name_key, child, kind, seq, delta_index)
    }
}

/// A row state of `inodes` and `binds` and no other rows.
fn state_from_rows(inodes: Vec<InodeRecord>, binds: Vec<DirentryBindingRecord>) -> MetadataState {
    MetadataState::from_rows(
        inodes,
        binds,
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    )
}

fn deleted_binding(parent_inode_id: InodeId, display_name: &str) -> DeletedBinding {
    DeletedBinding {
        parent_inode_id,
        name_key: name_key(display_name),
        display_name: loonfs_types::DisplayName::parse(display_name).expect("valid display name"),
    }
}

#[test]
fn commit_rows_reject_inline_content_and_decode_without_it() {
    let record = WalCommitPayload {
        committed_seq: CommitSeq(9),
        commit_id: commit_id(9),
        committed_by: actor(),
        semantic_commit_fingerprint: loonfs_test_support::ids::commit_fingerprint("commit-row"),
        committed_at_ms: 9_000,
        message: None,
        merge: None,
        deltas: Vec::new(),
        inline_content: Vec::new(),
    };
    assert_eq!(
        row_decode::commit_from_manifest_row(loonfs_types::format::manifest::MetadataRow::Commit(
            record.clone()
        ))
        .expect("decode commit row"),
        record
    );

    let mut invalid = record;
    invalid.inline_content.push(WalInlineContent {
        content_id: ContentId::generate(),
        offset: 0,
        bytes: b"inline".to_vec(),
    });
    let error = row_decode::commit_from_manifest_row(
        loonfs_types::format::manifest::MetadataRow::Commit(invalid),
    )
    .expect_err("commit rows must not carry inline content");
    assert_matches!(error, CoreError::NamespaceCorrupt(_));
    assert!(error.to_string().contains("sequence `9`"), "{error}");
}

#[test]
fn every_provenance_row_copies_the_wal_payload_commit_id() {
    let owning_commit_id = CommitId::parse("c_all_provenance_rows").expect("commit id");
    let deltas = [
        WalDelta::CreateInode {
            inode_id: InodeId(7),
            inode_kind: InodeKind::File,
        },
        crate::test_support::file_revision_delta(
            InodeId(7),
            RevisionNo(1),
            ContentRef::blob_v1(
                ContentId::generate(),
                b"revision",
                loonfs_types::ChecksumAlgorithm::Crc64nvme,
            ),
            None,
        ),
        WalDelta::TombstoneSubtree {
            root_inode_id: InodeId(7),
            root_kind: InodeKind::File,
            deleted_binding: deleted_binding(ROOT_INODE_ID, "deleted"),
        },
        WalDelta::AppendAttributesRevision {
            inode_id: InodeId(7),
            attributes_revision_no: AttributesRevisionNo(1),
            attributes: Attributes::default(),
        },
        WalDelta::AppendAccessRevision {
            inode_id: InodeId(7),
            access_revision_no: AccessRevisionNo(1),
            boundary: false,
            grants: AccessGrants::default(),
        },
    ]
    .into_iter()
    .enumerate()
    .map(|(index, delta)| {
        let index = u32::try_from(index).expect("operation index");
        WalCommitDelta {
            semantic_operation_index: index,
            delta_index: index,
            delta,
        }
    })
    .collect();
    let payload = WalCommitPayload {
        committed_seq: CommitSeq(9),
        commit_id: owning_commit_id.clone(),
        committed_by: actor(),
        semantic_commit_fingerprint: loonfs_test_support::ids::commit_fingerprint("test"),
        committed_at_ms: 4_200,
        message: None,
        merge: None,
        deltas,
        inline_content: Vec::new(),
    };

    let mut state = MetadataState::default();
    state.apply_committed_wal_record_mut(&payload);

    assert_eq!(state.inodes()[0].commit_id, owning_commit_id);
    assert_eq!(state.revisions()[0].commit_id, owning_commit_id);
    assert_eq!(state.subtree_tombstones()[0].commit_id, owning_commit_id);
    assert_eq!(state.attributes_revisions()[0].commit_id, owning_commit_id);
    assert_matches!(
        state.access_revisions(),
        [AccessRevisionRecord {
            inode_id: InodeId(7),
            access_revision_no: AccessRevisionNo(1),
            committed_seq: CommitSeq(9),
            ..
        }]
    );
}

#[test]
fn bind_direntry_replay_uses_persisted_name_key() {
    let applied = MetadataState::default().apply_committed_wal_deltas(
        CommitSeq(1),
        &commit_id(1),
        &actor(),
        4_200,
        &[WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 7,
            delta: WalDelta::BindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("persisted-key").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("Report.TXT")
                    .expect("valid display name"),
                child_inode_id: InodeId(2),
                child_kind: loonfs_types::InodeKind::File,
                child_created_by: actor(),
                child_created_at_ms: 4_200,
                revision: Some(crate::test_support::revision_summary()),
            },
        }],
    );

    assert_eq!(applied.direntry_bindings().len(), 1);
    let bind = &applied.direntry_bindings()[0];
    assert_eq!(bind.name_key.as_str(), "persisted-key");
    assert_eq!(
        bind.display_name().expect("bound value").as_str(),
        "Report.TXT"
    );
    assert_eq!(bind.delta_index, 7);
}

#[test]
fn child_lookup_uses_persisted_name_key_without_recanonicalizing() {
    let metadata_state = state_from_rows(
        vec![
            inode(ROOT_INODE_ID, InodeKind::Directory, 1),
            inode(InodeId(2), InodeKind::File, 1),
        ],
        vec![bound(
            ROOT_INODE_ID,
            "persisted-key",
            "Report.TXT",
            InodeId(2),
            InodeKind::File,
            1,
            0,
        )],
    );

    assert!(metadata_state
        .visible_child(ROOT_INODE_ID, &name_key("persisted-key"), CommitSeq(1))
        .is_some());
    assert!(metadata_state
        .visible_child(ROOT_INODE_ID, &name_key("Report.TXT"), CommitSeq(1))
        .is_none());
}

#[test]
fn maintained_indexes_track_bind_unbind_rename_and_tombstone() {
    let metadata_state = state_from_rows(
        vec![
            inode(ROOT_INODE_ID, InodeKind::Directory, 0),
            inode(InodeId(2), InodeKind::Directory, 1),
            inode(InodeId(3), InodeKind::File, 2),
        ],
        vec![
            bound(
                ROOT_INODE_ID,
                "docs",
                "docs",
                InodeId(2),
                InodeKind::Directory,
                1,
                0,
            ),
            bound(
                InodeId(2),
                "report.txt",
                "report.txt",
                InodeId(3),
                InodeKind::File,
                2,
                0,
            ),
        ],
    );

    assert_eq!(metadata_state.indexed_seq(), CommitSeq(2));
    assert!(metadata_state
        .inode_at_seq(InodeId(2), metadata_state.indexed_seq())
        .is_some());
    assert_eq!(
        metadata_state
            .visible_child(
                ROOT_INODE_ID,
                &name_key("docs"),
                metadata_state.indexed_seq(),
            )
            .expect("docs visible")
            .child_inode_id,
        InodeId(2)
    );
    assert_eq!(
        metadata_state
            .current_parent_binding_for_child(InodeId(2), metadata_state.indexed_seq())
            .expect("parent binding")
            .parent_inode_id,
        ROOT_INODE_ID
    );

    let metadata_state = metadata_state.apply_committed_wal_deltas(
        CommitSeq(3),
        &commit_id(3),
        &actor(),
        4_200,
        &[WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::UnbindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("docs").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("docs").expect("valid display name"),
                child_inode_id: InodeId(2),
                child_kind: loonfs_types::InodeKind::Directory,
                child_created_by: actor(),
                child_created_at_ms: 4_200,
                target: loonfs_types::format::manifest::DeltaPosition {
                    committed_seq: CommitSeq(1),
                    delta_index: 0,
                },
            },
        }],
    );
    assert!(metadata_state
        .visible_child(
            ROOT_INODE_ID,
            &name_key("docs"),
            metadata_state.indexed_seq(),
        )
        .is_none());
    assert!(metadata_state
        .current_parent_binding_for_child(InodeId(2), metadata_state.indexed_seq())
        .is_none());

    let metadata_state = metadata_state.apply_committed_wal_deltas(
        CommitSeq(4),
        &commit_id(4),
        &actor(),
        4_200,
        &[WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::BindDirentry {
                parent_inode_id: ROOT_INODE_ID,
                name_key: NameKey::parse("renamed").expect("valid name key"),
                display_name: loonfs_types::DisplayName::parse("renamed")
                    .expect("valid display name"),
                child_inode_id: InodeId(2),
                child_kind: loonfs_types::InodeKind::Directory,
                child_created_by: actor(),
                child_created_at_ms: 4_200,
                revision: None,
            },
        }],
    );
    assert!(metadata_state
        .visible_child(
            ROOT_INODE_ID,
            &name_key("docs"),
            metadata_state.indexed_seq(),
        )
        .is_none());
    assert_eq!(
        metadata_state
            .visible_child(
                ROOT_INODE_ID,
                &name_key("renamed"),
                metadata_state.indexed_seq(),
            )
            .expect("renamed visible")
            .child_inode_id,
        InodeId(2)
    );

    let metadata_state = metadata_state.apply_committed_wal_deltas(
        CommitSeq(5),
        &commit_id(5),
        &actor(),
        4_200,
        &[WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::TombstoneSubtree {
                root_inode_id: InodeId(2),
                root_kind: InodeKind::Directory,
                deleted_binding: deleted_binding(ROOT_INODE_ID, "renamed"),
            },
        }],
    );
    assert!(metadata_state
        .visible_child(
            ROOT_INODE_ID,
            &name_key("renamed"),
            metadata_state.indexed_seq(),
        )
        .is_none());
    assert_matches!(
        super::visibility::resolve_in_memory_read(super::visibility::ancestry(
            &mut metadata_state.reads_at_seq(metadata_state.indexed_seq()),
            InodeId(3),
        )),
        Ok(super::visibility::Ancestry::Hidden)
    );
}

#[test]
fn stale_binding_is_not_active_after_newer_bind_claims_same_name() {
    let metadata_state = state_from_rows(
        vec![
            inode(ROOT_INODE_ID, InodeKind::Directory, 0),
            inode(InodeId(2), InodeKind::File, 1),
            inode(InodeId(3), InodeKind::File, 2),
        ],
        vec![
            bound(
                ROOT_INODE_ID,
                "report",
                "report",
                InodeId(2),
                InodeKind::File,
                1,
                0,
            ),
            unbound(ROOT_INODE_ID, "report", InodeId(2), InodeKind::File, 2, 0),
            bound(
                ROOT_INODE_ID,
                "report",
                "report",
                InodeId(3),
                InodeKind::File,
                2,
                1,
            ),
        ],
    );

    assert_eq!(
        metadata_state
            .visible_child(
                ROOT_INODE_ID,
                &name_key("report"),
                metadata_state.indexed_seq(),
            )
            .expect("latest child")
            .child_inode_id,
        InodeId(3)
    );
    assert!(metadata_state
        .current_parent_binding_for_child(InodeId(2), metadata_state.indexed_seq())
        .is_none());
}

#[test]
fn resolve_visible_path_folds_names_and_uses_stored_display_name() {
    let metadata_state = state_from_rows(
        vec![
            inode(ROOT_INODE_ID, InodeKind::Directory, 1),
            inode(InodeId(2), InodeKind::File, 1),
        ],
        vec![bound(
            ROOT_INODE_ID,
            "report.txt",
            "Report.TXT",
            InodeId(2),
            InodeKind::File,
            1,
            0,
        )],
    );

    let resolved = metadata_state
        .resolve_visible_path(
            &AbsolutePath::parse("/REPORT.txt").expect("path"),
            CommitSeq(1),
        )
        .expect("resolve path");

    assert_eq!(resolved.inode_id, InodeId(2));
    assert_eq!(resolved.absolute_path, "/Report.TXT");
    assert_eq!(resolved.display_name.as_str(), "Report.TXT");
}

#[test]
fn find_commit_receipt_returns_latest_matching_receipt() {
    let commit_id = CommitId::parse("same-commit").expect("valid commit id");
    let metadata_state = MetadataState::from_rows(
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
        vec![
            CommitReceiptRecord {
                commit_id: commit_id.clone(),
                committed_seq: CommitSeq(1),
            },
            CommitReceiptRecord {
                commit_id: CommitId::parse("other-commit").expect("valid commit id"),
                committed_seq: CommitSeq(3),
            },
            CommitReceiptRecord {
                commit_id: commit_id.clone(),
                committed_seq: CommitSeq(2),
            },
        ],
        Vec::new(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    );

    let receipt = metadata_state
        .find_commit_receipt(&commit_id)
        .expect("receipt");
    assert_eq!(receipt.committed_seq, CommitSeq(2));
}

#[test]
fn metadata_builder_tracks_the_highest_row_sequence() {
    let content_ref = ContentRef::blob_v1(
        ContentId::generate(),
        b"first revision bytes",
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let replacement_ref = ContentRef::blob_v1(
        ContentId::generate(),
        b"second revision bytes",
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );

    let mut builder = MetadataStateBuilder::default();
    builder.push_inode(inode(InodeId(7), InodeKind::File, 1));
    builder.push_revision(RevisionRecord {
        inode_id: InodeId(7),
        revision_no: RevisionNo(1),
        committed_seq: CommitSeq(2),
        commit_id: commit_id(2),
        committed_at_ms: 4_200,
        committed_by: actor(),
        delta_index: 0,
        content_ref,
    });
    builder.push_revision(RevisionRecord {
        inode_id: InodeId(7),
        revision_no: RevisionNo(2),
        committed_seq: CommitSeq(3),
        commit_id: commit_id(3),
        committed_at_ms: 4_200,
        committed_by: actor(),
        delta_index: 0,
        content_ref: replacement_ref,
    });
    builder.push_commit_receipt(CommitReceiptRecord {
        commit_id: CommitId::parse("indexed-commit").expect("valid commit id"),
        committed_seq: CommitSeq(3),
    });
    let metadata_state = builder.build();

    assert_eq!(metadata_state.row_count(), 4);
    assert_eq!(metadata_state.indexed_seq(), CommitSeq(3));
}

fn attribute_map(entries: &[(&str, &str)]) -> Attributes {
    Attributes::new(
        entries
            .iter()
            .map(|(key, value)| {
                (
                    AttributeKey::parse(key).expect("valid attribute key"),
                    AttributeValue::parse(value).expect("valid attribute value"),
                )
            })
            .collect(),
    )
    .expect("valid attribute map")
}

fn append_attributes(
    delta_index: u32,
    inode_id: InodeId,
    revision: u64,
    attributes: Attributes,
) -> WalCommitDelta {
    WalCommitDelta {
        semantic_operation_index: 0,
        delta_index,
        delta: WalDelta::AppendAttributesRevision {
            inode_id,
            attributes_revision_no: AttributesRevisionNo(revision),
            attributes,
        },
    }
}

#[test]
fn attribute_deltas_replay_in_delta_order_and_a_clear_keeps_its_row() {
    let mut metadata_state = MetadataState::default();
    metadata_state.apply_committed_wal_deltas_mut(
        CommitSeq(4),
        &commit_id(4),
        &actor(),
        4_200,
        &[
            append_attributes(0, InodeId(7), 1, attribute_map(&[("owner", "ada")])),
            append_attributes(1, InodeId(7), 2, attribute_map(&[("owner", "grace")])),
            append_attributes(2, InodeId(7), 3, Attributes::default()),
        ],
    );

    assert_eq!(
        metadata_state
            .attributes_revisions()
            .iter()
            .map(|record| (record.attributes_revision_no.0, record.delta_index))
            .collect::<Vec<_>>(),
        vec![(1, 0), (2, 1), (3, 2)]
    );
    let cleared = metadata_state
        .attributes_revisions()
        .last()
        .expect("attribute rows");
    assert!(cleared.attributes.is_empty());
    assert_eq!(cleared.committed_seq, CommitSeq(4));
    assert_eq!(metadata_state.indexed_seq(), CommitSeq(4));
}

#[tokio::test]
async fn attribute_reads_answer_at_the_sequence_they_ask_for() {
    let store = MemoryStore::new(ChecksumAlgorithm::Crc64nvme);
    let manifest = VerifiedMetadataSegments::initial(&store);
    let mut state = MetadataState::default();
    state.apply_committed_wal_deltas_mut(
        CommitSeq(2),
        &commit_id(2),
        &actor(),
        4_200,
        &[append_attributes(
            0,
            InodeId(7),
            1,
            attribute_map(&[("owner", "ada")]),
        )],
    );
    state.apply_committed_wal_deltas_mut(
        CommitSeq(5),
        &commit_id(5),
        &actor(),
        4_200,
        &[append_attributes(
            0,
            InodeId(7),
            2,
            attribute_map(&[("owner", "grace")]),
        )],
    );

    let base = crate::wal::ProjectedWalTail::from_rows(state);
    for (visible_seq, expected_revision, expected) in [
        (5_u64, 2_u64, Some("grace")),
        (4, 1, Some("ada")),
        (2, 1, Some("ada")),
        (1, 0, None),
    ] {
        let view = MetadataView::in_memory(&manifest, &base, None, CommitSeq(visible_seq));
        let projection = view.attributes(InodeId(7)).await.expect("read attributes");
        assert_eq!(
            projection.attributes_revision_no,
            AttributesRevisionNo(expected_revision),
            "at seq {visible_seq}"
        );
        assert_eq!(
            projection.attributes,
            expected
                .map(|owner| attribute_map(&[("owner", owner)]))
                .unwrap_or_default(),
            "at seq {visible_seq}"
        );
    }

    // An inode that never had attributes is at the concrete empty state.
    let view = MetadataView::in_memory(&manifest, &base, None, CommitSeq(5));
    let projection = view.attributes(InodeId(8)).await.expect("read attributes");
    assert_eq!(
        (projection.attributes_revision_no, projection.attributes),
        (AttributesRevisionNo(0), Attributes::default())
    );
}

#[test]
fn attribute_row_accounting_counts_key_and_value_bytes() {
    let small = MetadataState::default().apply_committed_wal_deltas(
        CommitSeq(1),
        &commit_id(1),
        &actor(),
        4_200,
        &[append_attributes(
            0,
            InodeId(7),
            1,
            attribute_map(&[("k", "v")]),
        )],
    );
    let large_value = "v".repeat(4_096);
    let large = MetadataState::default().apply_committed_wal_deltas(
        CommitSeq(1),
        &commit_id(1),
        &actor(),
        4_200,
        &[append_attributes(
            0,
            InodeId(7),
            1,
            attribute_map(&[("k", large_value.as_str())]),
        )],
    );

    assert_eq!(small.row_count(), 1);
    assert_eq!(large.row_count(), 1);
    assert_eq!(
        large.decoded_bytes() - small.decoded_bytes(),
        2 * (large_value.len() - 1),
        "the row and the index's copy of the row each add exactly the extra value bytes"
    );
}

/// Binding churn under one parent:
/// - seq 1: child 2 bound at `contested`, child 4 bound at `deleted`
/// - seq 2: child 2 renamed to `renamed-away`, child 4 unbound for good
/// - seq 3: child 3 takes over `contested`
///
/// At head this leaves `contested` rebound, `renamed-away` active, and
/// `deleted` with only a dead binding.
fn churned_binding_state() -> MetadataState {
    let mut state = MetadataState::default();
    state.apply_committed_wal_deltas_mut(
        CommitSeq(0),
        &commit_id(0),
        &actor(),
        4_200,
        &[WalCommitDelta {
            semantic_operation_index: 0,
            delta_index: 0,
            delta: WalDelta::CreateInode {
                inode_id: ROOT_INODE_ID,
                inode_kind: InodeKind::Directory,
            },
        }],
    );
    state.apply_committed_wal_deltas_mut(
        CommitSeq(1),
        &commit_id(1),
        &actor(),
        4_200,
        &[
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
                    name_key: NameKey::parse("contested").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("contested")
                        .expect("valid display name"),
                    child_inode_id: InodeId(2),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    revision: None,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 2,
                delta: WalDelta::CreateInode {
                    inode_id: InodeId(4),
                    inode_kind: InodeKind::Directory,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 3,
                delta: WalDelta::BindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("deleted").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("deleted")
                        .expect("valid display name"),
                    child_inode_id: InodeId(4),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    revision: None,
                },
            },
        ],
    );
    state.apply_committed_wal_deltas_mut(
        CommitSeq(2),
        &commit_id(2),
        &actor(),
        4_200,
        &[
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 0,
                delta: WalDelta::UnbindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("contested").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("contested")
                        .expect("valid display name"),
                    child_inode_id: InodeId(2),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    target: loonfs_types::format::manifest::DeltaPosition {
                        committed_seq: CommitSeq(1),
                        delta_index: 1,
                    },
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 1,
                delta: WalDelta::BindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("renamed-away").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("renamed-away")
                        .expect("valid display name"),
                    child_inode_id: InodeId(2),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    revision: None,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 2,
                delta: WalDelta::UnbindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("deleted").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("deleted")
                        .expect("valid display name"),
                    child_inode_id: InodeId(4),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    target: loonfs_types::format::manifest::DeltaPosition {
                        committed_seq: CommitSeq(1),
                        delta_index: 3,
                    },
                },
            },
        ],
    );
    state.apply_committed_wal_deltas_mut(
        CommitSeq(3),
        &commit_id(3),
        &actor(),
        4_200,
        &[
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 0,
                delta: WalDelta::CreateInode {
                    inode_id: InodeId(3),
                    inode_kind: InodeKind::Directory,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 1,
                delta: WalDelta::BindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: NameKey::parse("contested").expect("valid name key"),
                    display_name: loonfs_types::DisplayName::parse("contested")
                        .expect("valid display name"),
                    child_inode_id: InodeId(3),
                    child_kind: loonfs_types::InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    revision: None,
                },
            },
        ],
    );
    state
}

/// Rebuilds the churned state from its rows, so the `from_rows` index
/// construction path is pinned against the incremental one.
fn churned_binding_state_rebuilt() -> MetadataState {
    let incremental = churned_binding_state();
    MetadataState::from_rows(
        incremental.inodes().to_vec(),
        incremental.direntry_bindings().to_vec(),
        incremental.revisions().to_vec(),
        incremental.subtree_tombstones().to_vec(),
        incremental.commit_receipts().to_vec(),
        incremental.commits().to_vec(),
        Vec::new(),
        Vec::new(),
        Vec::new(),
    )
}

#[test]
fn bound_child_at_head_sees_latest_bind_including_dead_bindings() {
    let state = churned_binding_state();
    let head = state.indexed_seq();
    assert_eq!(head, CommitSeq(3));

    // The latest bind at the contested name is child 3.
    let head_bind = state
        .bound_child_at_seq(ROOT_INODE_ID, &name_key("contested"), head)
        .expect("bind at head");
    assert_eq!(head_bind.child_inode_id, InodeId(3));
    assert_eq!(head_bind.committed_seq, CommitSeq(3));

    // The deleted name still answers with its dead binding: the bind is
    // unbound but tombstone-ancestry walks must see it.
    let dead_bind = state
        .bound_child_at_seq(ROOT_INODE_ID, &name_key("deleted"), head)
        .expect("dead binding visible at head");
    assert_eq!(dead_bind.child_inode_id, InodeId(4));
    assert!(!dead_bind.is_bound());
    assert!(state
        .visible_child(ROOT_INODE_ID, &name_key("deleted"), head)
        .is_none());
}

#[test]
fn bound_child_below_indexed_seq_still_scans_history() {
    let state = churned_binding_state();

    let historical = state
        .bound_child_at_seq(ROOT_INODE_ID, &name_key("contested"), CommitSeq(2))
        .expect("historical bind");
    assert_eq!(historical.child_inode_id, InodeId(2));
    assert_eq!(historical.committed_seq, CommitSeq(2));
    assert!(!historical.is_bound());
}

#[test]
fn incremental_and_rebuilt_indexes_agree_on_latest_binds() {
    let incremental = churned_binding_state();
    let rebuilt = churned_binding_state_rebuilt();

    for name_key_value in ["contested", "renamed-away", "deleted", "never-bound"] {
        assert_eq!(
            rebuilt.bound_child_at_seq(ROOT_INODE_ID, &name_key(name_key_value), CommitSeq(3)),
            incremental.bound_child_at_seq(ROOT_INODE_ID, &name_key(name_key_value), CommitSeq(3),),
            "latest bind for `{name_key_value}` diverges between construction paths"
        );
    }
}

#[test]
fn queries_above_indexed_seq_match_at_head_results() {
    let state = churned_binding_state();
    let beyond_head = CommitSeq(state.indexed_seq().0 + 1);

    assert_eq!(
        state.bound_child_at_seq(ROOT_INODE_ID, &name_key("contested"), beyond_head),
        state
            .indexes
            .latest_bind(ROOT_INODE_ID, &name_key("contested")),
    );
    assert_eq!(
        state.visible_child(ROOT_INODE_ID, &name_key("contested"), beyond_head),
        state.visible_child(ROOT_INODE_ID, &name_key("contested"), state.indexed_seq(),),
    );
    assert_eq!(
        state.current_parent_binding_for_child(InodeId(2), beyond_head),
        state.current_parent_binding_for_child(InodeId(2), state.indexed_seq()),
    );
    assert_eq!(
        state.visible_inode(InodeId(3), beyond_head),
        state.visible_inode(InodeId(3), state.indexed_seq()),
    );
}

/// A view reads a row state's newest binding from the state's index when
/// every row of the state is visible, and scans the state's rows otherwise.
/// Either way, the view has to return the same binding as a scan of all the
/// rows at every sequence.
#[tokio::test]
async fn view_binding_lookups_match_a_row_scan_at_every_seq() {
    let store = MemoryStore::new(ChecksumAlgorithm::Crc64nvme);
    let manifest = VerifiedMetadataSegments::initial(&store);
    let tail = churned_binding_state();
    let mut overlay = MetadataState::default();
    overlay.apply_committed_wal_deltas_mut(
        CommitSeq(4),
        &commit_id(4),
        &actor(),
        4_200,
        &[
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 0,
                delta: WalDelta::CreateInode {
                    inode_id: InodeId(5),
                    inode_kind: InodeKind::Directory,
                },
            },
            WalCommitDelta {
                semantic_operation_index: 0,
                delta_index: 1,
                delta: WalDelta::BindDirentry {
                    parent_inode_id: ROOT_INODE_ID,
                    name_key: name_key("deleted"),
                    display_name: loonfs_types::DisplayName::parse("deleted")
                        .expect("valid display name"),
                    child_inode_id: InodeId(5),
                    child_kind: InodeKind::Directory,
                    child_created_by: actor(),
                    child_created_at_ms: 4_200,
                    revision: None,
                },
            },
        ],
    );
    let mut all_rows = tail.clone();
    for binding in overlay.direntry_bindings() {
        all_rows.push_direntry_binding_record(binding.clone());
    }
    let base = crate::wal::ProjectedWalTail::from_rows(tail);

    for seq in (0..=4).map(CommitSeq) {
        let view = MetadataView::in_memory(&manifest, &base, Some(&overlay), seq);
        for name in ["contested", "renamed-away", "deleted", "never-bound"] {
            assert_eq!(
                view.bound_child(ROOT_INODE_ID, &name_key(name))
                    .await
                    .expect("bound child"),
                all_rows.bound_child_at_seq_scan(ROOT_INODE_ID, &name_key(name), seq),
                "`{name}` at {seq:?}"
            );
        }
        for child in (2..=5).map(InodeId) {
            assert_eq!(
                view.latest_parent_binding_for_child(child)
                    .await
                    .expect("parent binding"),
                all_rows.latest_parent_binding_for_child_at_seq(child, seq),
                "{child:?} at {seq:?}"
            );
        }
    }
}

fn file_revision(inode_id: u128, revision_no: u64, content: u64, size_bytes: usize) -> WalDelta {
    crate::test_support::file_revision_delta(
        InodeId(inode_id),
        RevisionNo(revision_no),
        ContentRef::blob_v1(
            ContentId::parse(format!("con_{content:026}")).expect("content id"),
            &vec![0; size_bytes],
            ChecksumAlgorithm::Crc64nvme,
        ),
        None,
    )
}

fn attributes_revision(inode_id: u128, revision_no: u64, owner: &str) -> WalDelta {
    WalDelta::AppendAttributesRevision {
        inode_id: InodeId(inode_id),
        attributes_revision_no: AttributesRevisionNo(revision_no),
        attributes: attribute_map(&[("owner", owner)]),
    }
}

fn access_revision(inode_id: u128, revision_no: u64, boundary: bool) -> WalDelta {
    WalDelta::AppendAccessRevision {
        inode_id: InodeId(inode_id),
        access_revision_no: AccessRevisionNo(revision_no),
        boundary,
        grants: AccessGrants::default(),
    }
}

fn numbered_deltas(deltas: Vec<WalDelta>) -> Vec<WalCommitDelta> {
    (0..)
        .zip(deltas)
        .map(|(delta_index, delta)| WalCommitDelta {
            semantic_operation_index: delta_index,
            delta_index,
            delta,
        })
        .collect()
}

/// Returns a tail of three chunks (commits 1 and 2, commits 3 and 4, and
/// commit 5), the batch's earlier commit 6, and the validated commit 7. An
/// inode's revisions, attribute rows and access rows spread across the
/// chunks and repeat within one chunk and within one commit.
fn revision_row_sources() -> (crate::wal::ProjectedWalTail, MetadataState, MetadataState) {
    use loonfs_types::format::wal::{WalCommits, WalObjectBody};
    let commits = [
        vec![
            file_revision(7, 1, 1, 3),
            attributes_revision(7, 1, "a"),
            access_revision(7, 1, false),
        ],
        vec![
            file_revision(7, 2, 1, 6),
            file_revision(8, 1, 2, 4),
            attributes_revision(7, 2, "b"),
            attributes_revision(7, 3, "c"),
            access_revision(8, 1, true),
        ],
        vec![
            file_revision(7, 3, 1, 3),
            file_revision(9, 1, 3, 2),
            access_revision(7, 2, true),
        ],
        vec![
            file_revision(9, 1, 3, 5),
            attributes_revision(8, 1, "d"),
            access_revision(7, 3, false),
        ],
        vec![file_revision(8, 2, 2, 1), attributes_revision(7, 4, "e")],
    ]
    .map(numbered_deltas);
    let record = |seq: u64, deltas: &[WalCommitDelta]| WalCommitPayload {
        committed_seq: CommitSeq(seq),
        commit_id: commit_id(seq),
        committed_by: actor(),
        semantic_commit_fingerprint: loonfs_test_support::ids::commit_fingerprint("rows"),
        committed_at_ms: 4_200,
        message: None,
        merge: None,
        deltas: deltas.to_vec(),
        inline_content: Vec::new(),
    };
    let namespace = loonfs_types::NamespaceId::parse("demo").expect("namespace");
    let mut tail = crate::wal::ProjectedWalTail::default();
    for chunk in [&[1_u64, 2][..], &[3, 4], &[5]] {
        let records = chunk
            .iter()
            .map(|seq| record(*seq, &commits[usize::try_from(*seq).expect("seq") - 1]))
            .collect();
        let body = WalObjectBody::Commits(WalCommits::new(records).expect("commits"));
        tail.push_object(&namespace, &body, 100).expect("chunk");
    }
    let mut batch = MetadataState::default();
    let mut overlay = MetadataState::default();
    for (state, seq, deltas) in [
        (
            &mut batch,
            6,
            vec![file_revision(7, 4, 1, 8), access_revision(9, 1, true)],
        ),
        (
            &mut overlay,
            7,
            vec![
                file_revision(9, 2, 3, 9),
                attributes_revision(9, 1, "f"),
                file_revision(8, 3, 4, 1),
            ],
        ),
    ] {
        state.apply_committed_wal_deltas_mut(
            CommitSeq(seq),
            &commit_id(seq),
            &actor(),
            4_200,
            &numbered_deltas(deltas),
        );
    }
    (tail, batch, overlay)
}

/// A view reads a row state's newest revision, attribute row and access row
/// of an inode, and the largest revision size of a content ID, from the
/// state's index when every row of the state is visible, and scans the
/// state's rows otherwise. Either way, the view has to return what a scan
/// of every row returns, at every sequence from below the first chunk to
/// the validated commit.
#[tokio::test]
async fn view_revision_lookups_match_a_row_scan_at_every_seq() {
    let store = MemoryStore::new(ChecksumAlgorithm::Crc64nvme);
    let manifest = VerifiedMetadataSegments::initial(&store);
    let (tail, batch, overlay) = revision_row_sources();
    let states: Vec<&MetadataState> = tail
        .row_states(CommitSeq(7))
        .chain([&batch, &overlay])
        .collect();
    for seq in (0..=7).map(CommitSeq) {
        let base = MetadataView::in_memory(&manifest, &tail, None, seq);
        let view = base.with_overlay(Some(&overlay), &batch, seq);
        let all_rows = || states.iter().copied();
        let revisions = || {
            all_rows()
                .flat_map(MetadataState::revisions)
                .filter(move |row| row.committed_seq <= seq)
        };
        for inode_id in (7..=10).map(InodeId) {
            let rows = || revisions().filter(move |row| row.inode_id == inode_id);
            assert_eq!(
                view.latest_revision_record(inode_id)
                    .await
                    .expect("revision"),
                rows()
                    .max_by_key(|row| super::indexes::revision_order_key(row))
                    .cloned(),
                "{inode_id:?} at {seq:?}"
            );
            for revision_no in (0..=4).map(RevisionNo) {
                assert_eq!(
                    view.revision_at_head(inode_id, revision_no)
                        .await
                        .expect("revision"),
                    rows()
                        .filter(|row| row.revision_no == revision_no)
                        .max_by_key(|row| super::indexes::revision_order_key(row))
                        .cloned(),
                    "{inode_id:?} {revision_no:?} at {seq:?}"
                );
            }
            assert_eq!(
                view.latest_attributes_revision(inode_id)
                    .await
                    .expect("attributes"),
                all_rows()
                    .flat_map(MetadataState::attributes_revisions)
                    .filter(|row| row.inode_id == inode_id && row.committed_seq <= seq)
                    .max_by_key(|row| super::indexes::attributes_order_key(row))
                    .cloned(),
                "{inode_id:?} at {seq:?}"
            );
            assert_eq!(
                view.latest_access_revision(inode_id).await.expect("access"),
                all_rows()
                    .flat_map(MetadataState::access_revisions)
                    .filter(|row| row.inode_id == inode_id && row.committed_seq <= seq)
                    .max_by_key(|row| super::indexes::access_order_key(row))
                    .cloned(),
                "{inode_id:?} at {seq:?}"
            );
        }
        for content in 1..=5_u64 {
            let content_id = ContentId::parse(format!("con_{content:026}")).expect("content id");
            let size = revisions()
                .filter(|row| row.content_ref.content_id == content_id)
                .map(|row| row.content_ref.size_bytes)
                .max();
            assert_eq!(
                view.content_head(&content_id)
                    .await
                    .expect("content head")
                    .map(|head| head.size_bytes),
                size,
                "{content_id} at {seq:?}"
            );
            assert_eq!(
                view.content_published(&content_id)
                    .await
                    .expect("content published"),
                size.is_some(),
                "{content_id} at {seq:?}"
            );
        }
    }
}

#[test]
fn has_visible_children_sees_through_unbinds() {
    let store = MemoryStore::new(ChecksumAlgorithm::Crc64nvme);
    let manifest = VerifiedMetadataSegments::initial(&store);
    let dir = ROOT_INODE_ID;
    let state = state_from_rows(
        vec![
            inode(dir, InodeKind::Directory, 1),
            inode(InodeId(2), InodeKind::File, 2),
        ],
        vec![bound(
            dir,
            "doc.txt",
            "doc.txt",
            InodeId(2),
            InodeKind::File,
            2,
            0,
        )],
    );
    let base = crate::wal::ProjectedWalTail::from_rows(state.clone());
    let view = MetadataView::in_memory(&manifest, &base, None, CommitSeq(2));
    assert!(
        visibility::resolve_in_memory_read(view.has_visible_children(dir))
            .expect("probe bound child")
    );
    // The file inode is not a directory: probing it reports no children.
    assert!(
        !visibility::resolve_in_memory_read(view.has_visible_children(InodeId(2)))
            .expect("probe non-directory")
    );

    let emptied = state_from_rows(
        state.inodes().to_vec(),
        [
            state.direntry_bindings().to_vec(),
            vec![unbound(dir, "doc.txt", InodeId(2), InodeKind::File, 3, 0)],
        ]
        .concat(),
    );
    let emptied = crate::wal::ProjectedWalTail::from_rows(emptied);
    let view = MetadataView::in_memory(&manifest, &emptied, None, CommitSeq(3));
    assert!(
        !visibility::resolve_in_memory_read(view.has_visible_children(dir))
            .expect("probe emptied directory")
    );
}
