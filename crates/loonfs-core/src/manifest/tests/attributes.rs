//! The attribute family: its row keys, the compaction that drops superseded
//! revisions, and the sequence-correct lookup over published segments.

use super::*;
use crate::metadata::{AttributesRevisionRecord, MetadataStateBuilder, MetadataView};
use loonfs_types::{AttributeKey, AttributeValue, Attributes, AttributesRevisionNo};
use std::assert_matches;
use std::collections::BTreeMap;

fn attributes(entries: &[(&str, &str)]) -> Attributes {
    Attributes::new(
        entries
            .iter()
            .map(|(key, value)| {
                (
                    AttributeKey::parse(key).expect("attribute key"),
                    AttributeValue::parse(value).expect("attribute value"),
                )
            })
            .collect(),
    )
    .expect("attribute map")
}

fn attributes_record(
    inode_id: InodeId,
    revision: u64,
    seq: u64,
    entries: &[(&str, &str)],
) -> AttributesRevisionRecord {
    AttributesRevisionRecord {
        inode_id,
        attributes_revision_no: AttributesRevisionNo(revision),
        committed_seq: CommitSeq(seq),
        commit_id: CommitId::parse(format!("c_attributes_{seq}")).expect("commit id"),
        delta_index: 0,
        committed_by: loonfs_types::ActorId::loonfs(),
        committed_at_ms: 1_000 + seq,
        attributes: attributes(entries),
    }
}

fn state_from_attributes(records: Vec<AttributesRevisionRecord>) -> MetadataState {
    let mut builder = MetadataStateBuilder::default();
    for record in records {
        builder.push_attributes_revision(record);
    }
    builder.build()
}

fn attribute_rows(state: &MetadataState) -> BTreeMap<ApiMetadataRowFamily, Vec<MetadataRow>> {
    BTreeMap::from([(
        ApiMetadataRowFamily::AttributesRevisions,
        manifest_rows_for_family(state, ApiMetadataRowFamily::AttributesRevisions),
    )])
}

fn kept_revisions(
    rows_by_family: &BTreeMap<ApiMetadataRowFamily, Vec<MetadataRow>>,
) -> Vec<(u128, u64)> {
    rows_by_family
        .get(&ApiMetadataRowFamily::AttributesRevisions)
        .expect("family rows")
        .iter()
        .map(|row| match row {
            MetadataRow::AttributesRevision(crate::metadata::AttributesRevisionRecord {
                inode_id,
                attributes_revision_no,
                ..
            }) => (inode_id.0, attributes_revision_no.0),
            other => panic!("unexpected row: {other:?}"),
        })
        .collect()
}

#[test]
fn attribute_rows_sort_newest_first_per_inode() {
    let state = state_from_attributes(vec![
        attributes_record(InodeId(7), 1, 4, &[("owner", "ada")]),
        attributes_record(InodeId(7), 2, 6, &[("owner", "grace")]),
        attributes_record(InodeId(8), 1, 5, &[("owner", "ada")]),
    ]);

    assert_eq!(
        kept_revisions(&attribute_rows(&state)),
        vec![(7, 2), (7, 1), (8, 1)]
    );
}

#[test]
fn the_compaction_keeps_every_revision_above_the_floor_and_the_newest_at_it() {
    let state = state_from_attributes(vec![
        attributes_record(InodeId(7), 1, 3, &[("owner", "ada")]),
        attributes_record(InodeId(7), 2, 5, &[("owner", "grace")]),
        attributes_record(InodeId(7), 3, 9, &[("owner", "hopper")]),
        attributes_record(InodeId(8), 1, 4, &[("owner", "ada")]),
    ]);
    let mut rows_by_family = attribute_rows(&state);

    compact_rows_with_retention(
        MetadataFamilyGroup::AttributesRevisions,
        &mut rows_by_family,
        CommitSeq(6),
    )
    .expect("compact attributes");

    assert_eq!(
        kept_revisions(&rows_by_family),
        vec![(7, 3), (7, 2), (8, 1)],
        "revision 1 of inode 7 is superseded at the floor and goes; \
         the newest at the floor and everything above it stay"
    );
}

#[test]
fn the_compaction_keeps_a_latest_empty_revision() {
    let state = state_from_attributes(vec![
        attributes_record(InodeId(7), 1, 3, &[("owner", "ada")]),
        AttributesRevisionRecord {
            inode_id: InodeId(7),
            attributes_revision_no: AttributesRevisionNo(2),
            committed_seq: CommitSeq(4),
            commit_id: CommitId::parse("c_attributes_4").expect("commit id"),
            delta_index: 0,
            committed_by: loonfs_types::ActorId::loonfs(),
            committed_at_ms: 1_004,
            attributes: Attributes::default(),
        },
    ]);
    let mut rows_by_family = attribute_rows(&state);

    compact_rows_with_retention(
        MetadataFamilyGroup::AttributesRevisions,
        &mut rows_by_family,
        CommitSeq(9),
    )
    .expect("compact attributes");

    let kept = rows_by_family
        .remove(&ApiMetadataRowFamily::AttributesRevisions)
        .expect("family rows");
    assert_matches!(
        kept.as_slice(),
        [MetadataRow::AttributesRevision (crate::metadata::AttributesRevisionRecord {
            attributes_revision_no: AttributesRevisionNo(2),
            attributes,
            ..
        })] if attributes.is_empty(),
        "only the cleared revision survives: {kept:?}"
    );
}

#[tokio::test]
async fn a_published_segment_answers_at_the_sequence_the_read_asks_for() {
    let temp_dir = tempdir().expect("tempdir");
    let store = LocalFsStore::new(temp_dir.path()).expect("store");
    let namespace_id = NamespaceId::parse("demo").expect("namespace id");
    let state = state_from_attributes(vec![
        attributes_record(InodeId(7), 1, 3, &[("owner", "ada")]),
        attributes_record(InodeId(7), 2, 6, &[("owner", "grace")]),
        attributes_record(InodeId(7), 3, 9, &[("owner", "hopper")]),
    ]);

    let segments = crate::NamespaceStore {
        run_policy: MetadataRunPolicy {
            max_rows_per_segment: NonZeroUsize::new(64).expect("segment row budget"),
            ..MetadataRunPolicy::default()
        },
        ..crate::test_support::namespace_store(&store, &namespace_id)
    }
    .build_manifest_segments(&state, &Default::default())
    .await
    .expect("build segments");
    let attribute_segments = segments
        .iter()
        .find(|family_segments| family_segments.family == ApiMetadataRowFamily::AttributesRevisions)
        .expect("the fold writes the attribute family")
        .segments
        .clone();
    assert_eq!(
        attribute_segments
            .iter()
            .map(|descriptor| descriptor.row_count)
            .sum::<u64>(),
        3,
        "every attribute revision is published"
    );

    let manifest = publish_manifest_with_segments(
        &store,
        &namespace_id,
        ManifestNo(1),
        CommitSeq(9),
        flatten_manifest_segments(segments),
    )
    .await;
    let verified = load_manifest_segments_for_inspection(&store, None, &namespace_id, &manifest)
        .await
        .expect("load manifest segments");

    for (visible_seq, expected_revision, expected_owner) in [
        (9_u64, 3_u64, "hopper"),
        (8, 2, "grace"),
        (6, 2, "grace"),
        (5, 1, "ada"),
    ] {
        let view = MetadataView::over_manifest_segments(&verified, CommitSeq(visible_seq));
        let projection = view.attributes(InodeId(7)).await.expect("read attributes");
        assert_eq!(
            projection.attributes_revision_no,
            AttributesRevisionNo(expected_revision)
        );
        assert_eq!(
            projection.attributes,
            attributes(&[("owner", expected_owner)]),
            "at seq {visible_seq}"
        );
    }

    // Below every row, and for an inode that has none: the concrete empty
    // state, not a missing answer.
    let view = MetadataView::over_manifest_segments(&verified, CommitSeq(2));
    let projection = view.attributes(InodeId(7)).await.expect("read attributes");
    assert_eq!(
        (projection.attributes_revision_no, projection.attributes),
        (AttributesRevisionNo(0), Attributes::default())
    );
    let view = MetadataView::over_manifest_segments(&verified, CommitSeq(9));
    let projection = view.attributes(InodeId(8)).await.expect("read attributes");
    assert_eq!(
        (projection.attributes_revision_no, projection.attributes),
        (AttributesRevisionNo(0), Attributes::default())
    );
}

#[tokio::test]
async fn wide_attribute_rows_roll_segments_by_bytes_and_preserve_every_row() {
    let directory = tempfile::tempdir().expect("tempdir");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace = NamespaceId::parse("wide-rows").expect("namespace");
    let value = "x".repeat(4_000);
    let keys: Vec<String> = (0..16).map(|index| format!("key{index}")).collect();
    let entries: Vec<(&str, &str)> = keys
        .iter()
        .map(|key| (key.as_str(), value.as_str()))
        .collect();
    let state = state_from_attributes(
        (1..=30)
            .map(|inode| attributes_record(InodeId(inode), 1, 1, &entries))
            .collect(),
    );
    let expected = manifest_rows_for_family(&state, ApiMetadataRowFamily::AttributesRevisions);

    for target_bytes in [1, 128 * 1024] {
        let policy = MetadataRunPolicy {
            target_segment_bytes: NonZeroUsize::new(target_bytes).expect("target"),
            ..MetadataRunPolicy::default()
        };
        let families = crate::NamespaceStore {
            run_policy: policy,
            ..crate::test_support::namespace_store(&store, &namespace)
        }
        .build_manifest_segments(&state, &Default::default())
        .await
        .expect("write byte-bounded segments");
        let family = families
            .iter()
            .find(|family| family.family == ApiMetadataRowFamily::AttributesRevisions)
            .expect("attribute family");
        assert!(
            family.segments.len() >= 10,
            "byte target must roll well before the row limit"
        );
        let mut actual = Vec::new();
        for descriptor in &family.segments {
            assert!(descriptor.row_count > 0 && descriptor.row_count <= 3);
            let rows = super::inspection_state::load_manifest_segment_rows(
                &store,
                CommitSeq(1),
                descriptor,
            )
            .await
            .expect("read segment");
            actual.extend(rows.rows().cloned());
        }
        assert_eq!(actual, expected);
    }
}
