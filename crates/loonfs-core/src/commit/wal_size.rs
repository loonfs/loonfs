//! Bounds the WAL records produced by a request before metadata planning.

use crate::path::write::CommitIntent;
use crate::storage::inline_content::InlineContent;
use loonfs_types::format::wal::{
    cbor_map_bytes, cbor_string_bytes, ForkRange, MergeRecord, WalCommitDelta, WalInlineContent,
    MAX_WAL_OBJECT_BYTES,
};
use loonfs_types::{
    AbsolutePath, AccessRight, ActorId, CommitId, ContentRef, FilesystemOperation, MergeConflict,
    NamespaceId, MAX_ACCESS_GRANTS_PRINCIPAL_BYTES, MAX_ACCESS_GRANT_ENTRIES, MAX_ACTOR_ID_BYTES,
    MAX_ATTRIBUTES_TOTAL_BYTES, MAX_ATTRIBUTE_ENTRIES, MAX_DISPLAY_NAME_BYTES, MAX_ID_BYTES,
    MAX_NAME_KEY_BYTES,
};

// CBOR u64 values use at most nine bytes; u32 values use five.
const INTEGER_BYTES: usize = 9;
const INDEX_BYTES: usize = 5;
// An inode ID is a 16-byte CBOR byte string behind a one-byte header.
const INODE_ID_BYTES: usize = 1 + 16;
const NAMES_BYTES: usize =
    cbor_string_bytes(MAX_NAME_KEY_BYTES) + cbor_string_bytes(MAX_DISPLAY_NAME_BYTES);
const CREATE_INODE_BYTES: usize = delta_bytes(
    "create_inode",
    &[
        ("inode_id", INODE_ID_BYTES),
        ("inode_kind", cbor_string_bytes("file".len())),
    ],
);
const BIND_BYTES: usize = delta_bytes(
    "bind_direntry",
    &[
        ("parent_inode_id", INODE_ID_BYTES),
        ("name_key", 0),
        ("display_name", 0),
        ("child_inode_id", INODE_ID_BYTES),
        ("child_kind", cbor_string_bytes("file".len())),
        ("child_created_by", cbor_string_bytes(MAX_ACTOR_ID_BYTES)),
        ("child_created_at_ms", INTEGER_BYTES),
    ],
);
const UNBIND_BYTES: usize = delta_bytes(
    "unbind_direntry",
    &[
        ("parent_inode_id", INODE_ID_BYTES),
        ("name_key", 0),
        ("display_name", 0),
        ("child_inode_id", INODE_ID_BYTES),
        ("child_kind", cbor_string_bytes("file".len())),
        ("child_created_by", cbor_string_bytes(MAX_ACTOR_ID_BYTES)),
        ("child_created_at_ms", INTEGER_BYTES),
        ("target", POSITION_BYTES),
    ],
) + NAMES_BYTES;
const TOMBSTONE_BYTES: usize = delta_bytes(
    "tombstone_subtree",
    &[
        ("root_inode_id", INODE_ID_BYTES),
        ("root_kind", cbor_string_bytes("file".len())),
        (
            "deleted_binding",
            cbor_map_bytes(&[
                ("parent_inode_id", INODE_ID_BYTES),
                ("name_key", 0),
                ("display_name", 0),
            ]) + NAMES_BYTES,
        ),
    ],
);
const DELETE_BYTES: usize = UNBIND_BYTES + TOMBSTONE_BYTES;
/// The longest checksum: CRC-64/NVME, whose value is 16 hexadecimal characters.
const CHECKSUM_BYTES: usize = cbor_map_bytes(&[
    ("algorithm", cbor_string_bytes("crc64nvme".len())),
    ("value", cbor_string_bytes(16)),
]);
const CONTENT_REF_BYTES: usize = cbor_map_bytes(&[
    ("kind", cbor_string_bytes("blob_v1".len())),
    ("content_id", cbor_string_bytes(MAX_ID_BYTES)),
    ("size_bytes", INTEGER_BYTES),
    ("checksum", CHECKSUM_BYTES),
]);
const POSITION_BYTES: usize = cbor_map_bytes(&[
    ("committed_seq", INTEGER_BYTES),
    ("delta_index", INDEX_BYTES),
]);
/// A revision delta, with the file's current edge, whose summary row replay
/// writes under that edge.
const REVISION_BYTES: usize = delta_bytes(
    "append_file_revision",
    &[
        ("inode_id", INODE_ID_BYTES),
        ("parent_inode_id", INODE_ID_BYTES),
        ("name_key", 0),
        ("display_name", 0),
        ("bind_position", POSITION_BYTES),
        ("child_created_by", cbor_string_bytes(MAX_ACTOR_ID_BYTES)),
        ("child_created_at_ms", INTEGER_BYTES),
        ("revision_no", INTEGER_BYTES),
        ("content_ref", CONTENT_REF_BYTES),
    ],
) + NAMES_BYTES;
/// The revision summary that a bind of a file includes.
const BIND_REVISION_BYTES: usize = cbor_string_bytes("revision".len())
    + cbor_map_bytes(&[
        ("revision_no", INTEGER_BYTES),
        ("content_ref", CONTENT_REF_BYTES),
        (
            "revision_committed_by",
            cbor_string_bytes(MAX_ACTOR_ID_BYTES),
        ),
        ("revision_committed_at_ms", INTEGER_BYTES),
    ]);
const FILE_BIND_BYTES: usize = BIND_BYTES + BIND_REVISION_BYTES;
const APPEND_OFFSET_BYTES: usize = cbor_string_bytes("append_offset".len()) + INTEGER_BYTES;
const APPEND_PIECE_BYTES: usize = cbor_map_bytes(&[
    ("content_id", cbor_string_bytes(MAX_ID_BYTES)),
    ("offset", INTEGER_BYTES),
    ("bytes", cbor_string_bytes(0)),
]);
/// A layout without its extents: the creator, the extent array's header, and
/// the length of the inline extent.
const LAYOUT_BYTES: usize = cbor_map_bytes(&[
    ("creator_namespace_id", cbor_string_bytes(MAX_ID_BYTES)),
    ("extents", 9),
    ("inline_extent_bytes", INTEGER_BYTES),
]);
const EXTENT_BYTES: usize = cbor_map_bytes(&[
    ("content_id", cbor_string_bytes(MAX_ID_BYTES)),
    (
        "object",
        cbor_map_bytes(&[
            ("kind", cbor_string_bytes("whole".len())),
            ("object_id", cbor_string_bytes(MAX_ID_BYTES)),
        ]),
    ),
    ("object_bytes", INTEGER_BYTES),
    ("object_checksum", CHECKSUM_BYTES),
    ("offset", INTEGER_BYTES),
    ("length", INTEGER_BYTES),
]);

fn carried_layout_bytes(deltas: &[WalCommitDelta]) -> usize {
    deltas
        .iter()
        .fold(0_usize, |bytes, delta| match &delta.delta {
            loonfs_types::format::wal::WalDelta::AppendFileRevision {
                layout: Some(layout),
                ..
            } => bytes.saturating_add(layout_bytes(layout.extents.len())),
            _ => bytes,
        })
}

/// Bounds a layout of `extents` extents that a revision delta records, with
/// its field name.
pub(crate) fn layout_bytes(extents: usize) -> usize {
    cbor_string_bytes("layout".len())
        .saturating_add(LAYOUT_BYTES)
        .saturating_add(extents.saturating_mul(EXTENT_BYTES))
}

const ATTRIBUTES_BYTES: usize = delta_bytes(
    "append_attributes_revision",
    &[
        ("inode_id", INODE_ID_BYTES),
        ("attributes_revision_no", INTEGER_BYTES),
        (
            "attributes",
            9 + MAX_ATTRIBUTES_TOTAL_BYTES + MAX_ATTRIBUTE_ENTRIES * (2 + 3),
        ),
    ],
);
/// The longest encoded rights list: every right name with its framing,
/// plus the array header.
const fn rights_list_bytes() -> usize {
    let mut bytes = 1;
    let mut index = 0;
    while index < AccessRight::ALL.len() {
        bytes += AccessRight::ALL[index].as_str().len() + 2;
        index += 1;
    }
    bytes
}
const ACCESS_BYTES: usize = delta_bytes(
    "append_access_revision",
    &[
        ("inode_id", INODE_ID_BYTES),
        ("access_revision_no", INTEGER_BYTES),
        ("boundary", 1),
        (
            "grants",
            9 + MAX_ACCESS_GRANTS_PRINCIPAL_BYTES
                + MAX_ACCESS_GRANT_ENTRIES * (2 + 3 + rights_list_bytes()),
        ),
    ],
);
const REVOKE_BYTES: usize = delta_bytes(
    "revoke_subtree_tombstone",
    &[
        ("root_inode_id", INODE_ID_BYTES),
        ("target", POSITION_BYTES),
    ],
);

const fn delta_bytes(kind: &str, fields: &[(&str, usize)]) -> usize {
    cbor_map_bytes(&[
        ("semantic_operation_index", INDEX_BYTES),
        ("delta_index", INDEX_BYTES),
        (
            "delta",
            cbor_map_bytes(&[("kind", cbor_string_bytes(kind.len()))]),
        ),
    ]) + cbor_map_bytes(fields)
        - 9
}

/// The smallest bound of an operation that a merge plans: a directory
/// create, a revision, a delete, or an attribute or access update. (A move
/// and a file create bound more than a delete and a directory create.)
pub(crate) const MIN_MERGE_OPERATION_BYTES: usize = smaller(
    smaller(
        CREATE_INODE_BYTES + BIND_BYTES + NAMES_BYTES,
        REVISION_BYTES,
    ),
    smaller(DELETE_BYTES, smaller(ATTRIBUTES_BYTES, ACCESS_BYTES)),
);

/// The most inodes that a merge can change and still fit one WAL object,
/// because each inode in a merge's change needs at least one operation.
pub(crate) const MAX_MERGED_INODES: usize = MAX_WAL_OBJECT_BYTES / MIN_MERGE_OPERATION_BYTES;

const fn smaller(left: usize, right: usize) -> usize {
    if left < right {
        left
    } else {
        right
    }
}

/// Bounds a commit record's fields other than its deltas and pieces.
pub(crate) fn commit_fields_bytes(
    commit_id: &CommitId,
    actor_id: &ActorId,
    message: Option<&str>,
    merge: Option<&MergeRecord>,
) -> usize {
    cbor_map_bytes(&[
        ("committed_seq", INTEGER_BYTES),
        ("commit_id", cbor_string_bytes(commit_id.as_str().len())),
        ("committed_by", cbor_string_bytes(actor_id.as_str().len())),
        (
            "semantic_commit_fingerprint",
            cbor_string_bytes("v1:sha256:".len() + 64),
        ),
        ("committed_at_ms", INTEGER_BYTES),
        ("message", cbor_string_bytes(message.map_or(0, str::len))),
        ("deltas", 9),
    ]) + merge.map_or(0, merge_bytes)
}

/// Bounds a merge record and its field name in the commit record, with the
/// ranges of other forks that it covers and a replay commit's conflict
/// report.
fn merge_bytes(merge: &MergeRecord) -> usize {
    let conflicts_bytes = if merge.conflict_report.is_empty() {
        0
    } else {
        cbor_string_bytes("conflict_report".len())
            .saturating_add(cbor_string_bytes(merge.conflict_report.len()))
    };
    (cbor_string_bytes("merge".len()) + fork_range_bytes(&merge.source_namespace_id))
        .saturating_add(covered_ranges_bytes(&merge.covered_ranges))
        .saturating_add(conflicts_bytes)
}

/// Bounds a merge record's `covered_ranges` and its field name, which a
/// record leaves out when the list is empty. The merge planner's running
/// bound and its split hint add it to the bound of the record's other fields
/// as they learn the list, so every size check of a merge counts the list
/// as [`merge_bytes`] does.
pub(crate) fn covered_ranges_bytes(covered_ranges: &[ForkRange]) -> usize {
    if covered_ranges.is_empty() {
        return 0;
    }
    // The field name, the array header, which a u64 bounds, and each range.
    covered_ranges.iter().fold(
        cbor_string_bytes("covered_ranges".len()) + INTEGER_BYTES,
        |bytes, range| bytes.saturating_add(fork_range_bytes(&range.source_namespace_id)),
    )
}

/// Bounds the map of one range of `source_namespace_id`'s commits.
fn fork_range_bytes(source_namespace_id: &NamespaceId) -> usize {
    cbor_map_bytes(&[
        (
            "source_namespace_id",
            cbor_string_bytes(source_namespace_id.as_str().len()),
        ),
        ("source_after_seq", INTEGER_BYTES),
        ("source_through_seq", INTEGER_BYTES),
    ])
}

/// Bounds one entry of a replay commit's conflict report, with the report's
/// field name when the entry is the report's first, for the merge planner's
/// running bound. The entries added up this way bound at least what
/// [`merge_bytes`] counts for the whole report.
pub(crate) fn conflict_bytes(conflict: &MergeConflict, first: bool) -> usize {
    // The report is one byte string. Each entry counts as a report of that
    // entry alone, whose two brackets cover the entry's comma in the whole
    // report.
    let field_bytes = if first {
        cbor_string_bytes("conflict_report".len()).saturating_add(cbor_string_bytes(0))
    } else {
        0
    };
    let entry = MergeRecord::encode_conflict_report(std::slice::from_ref(conflict));
    field_bytes.saturating_add(entry.len())
}

/// The record's `inline_content` field without its pieces: the field's name
/// and the array's header.
const INLINE_CONTENT_FIELD_BYTES: usize = cbor_string_bytes("inline_content".len()) + 9;

/// Returns whether `request` itself puts pieces in its WAL record: inline
/// values or appended bytes.
fn request_carries_pieces(request: &CommitIntent, inline_content: &[InlineContent]) -> bool {
    !inline_content.is_empty()
        || request
            .operations
            .iter()
            .any(|operation| operation.appended_content().is_some())
}

/// Returns whether `operation` is a copy or a restore, whose plan can add a
/// piece of the source's bytes to the commit (format spec, "Copies and
/// restores").
pub(crate) fn copies_content(operation: &FilesystemOperation) -> bool {
    matches!(
        operation,
        FilesystemOperation::CopyPath { .. }
            | FilesystemOperation::CopyByInode { .. }
            | FilesystemOperation::RestoreRevision { .. }
            | FilesystemOperation::RestoreRevisionByInode { .. }
    )
}

/// Bounds the bytes that the copies and restores of `request` can add to
/// its WAL record before planning: for each one, a piece of
/// `inline_content_threshold_bytes` bytes, and the record's `inline_content`
/// field when the request puts no pieces of its own.
pub(crate) fn copied_pieces_bytes_upper_bound(
    request: &CommitIntent,
    inline_content: &[InlineContent],
    inline_content_threshold_bytes: usize,
) -> usize {
    let copies = request
        .operations
        .iter()
        .filter(|operation| copies_content(operation))
        .count();
    if copies == 0 {
        return 0;
    }
    let field_bytes = if request_carries_pieces(request, inline_content) {
        0
    } else {
        INLINE_CONTENT_FIELD_BYTES
    };
    copies
        .saturating_mul(APPEND_PIECE_BYTES.saturating_add(inline_content_threshold_bytes))
        .saturating_add(field_bytes)
}

pub(crate) fn estimated_wal_record_bytes(
    request: &CommitIntent,
    merge: Option<&MergeRecord>,
    inline_content: &[InlineContent],
) -> usize {
    let fixed_bytes = commit_fields_bytes(
        &request.commit_id,
        &request.actor_id,
        request.message.as_deref(),
        merge,
    );
    let inline_bytes = if !request_carries_pieces(request, inline_content) {
        0
    } else {
        inline_content
            .iter()
            .fold(INLINE_CONTENT_FIELD_BYTES, |bytes, value| {
                bytes.saturating_add(cbor_map_bytes(&[
                    (
                        "content_id",
                        cbor_string_bytes(value.content_ref().content_id.as_str().len()),
                    ),
                    ("offset", INTEGER_BYTES),
                    ("bytes", cbor_string_bytes(value.bytes().len())),
                ]))
            })
    };
    request.operations.iter().fold(
        fixed_bytes.saturating_add(inline_bytes),
        |bytes, operation| bytes.saturating_add(operation_bytes(operation)),
    )
}

/// Bounds a merge's WAL record: its fields, and each operation with the
/// layout that the operation's revision delta records. `layout_extents`
/// returns the number of extents in a content reference's layout. A merge
/// has no inline content or appended bytes, so this is the bound that
/// [`planned_wal_record_bytes`] computes for the merge, without the deltas.
pub(crate) fn merge_wal_record_bytes(
    request: &CommitIntent,
    merge: &MergeRecord,
    layout_extents: impl Fn(&ContentRef) -> Option<usize>,
) -> usize {
    request.operations.iter().fold(
        commit_fields_bytes(
            &request.commit_id,
            &request.actor_id,
            request.message.as_deref(),
            Some(merge),
        ),
        |bytes, operation| {
            let extents = operation.content_ref().and_then(&layout_extents);
            bytes.saturating_add(merge_operation_bytes(operation, extents))
        },
    )
}

/// Bounds one operation of a merge, with the layout of `layout_extents`
/// extents that its revision delta records. The merge planner's running
/// bound and [`merge_wal_record_bytes`] both add operations up with it, so
/// the two agree.
pub(crate) fn merge_operation_bytes(
    operation: &FilesystemOperation,
    layout_extents: Option<usize>,
) -> usize {
    operation_bytes(operation).saturating_add(layout_extents.map_or(0, layout_bytes))
}

pub(crate) fn planned_wal_record_bytes(
    request: &CommitIntent,
    merge: Option<&MergeRecord>,
    inline_content: &[InlineContent],
    deltas: &[WalCommitDelta],
    appended: &[WalInlineContent],
) -> usize {
    let requested = request
        .operations
        .iter()
        .filter_map(FilesystemOperation::appended_content)
        .fold(0_usize, |total, bytes| {
            total.saturating_add(APPEND_PIECE_BYTES + bytes.len())
        });
    // A copy or a restore can put the record's first piece, and then the
    // record has an `inline_content` field that the request didn't start.
    let field_bytes = if appended.is_empty() || request_carries_pieces(request, inline_content) {
        0
    } else {
        INLINE_CONTENT_FIELD_BYTES
    };
    let planned = appended.iter().fold(field_bytes, |total, piece| {
        total.saturating_add(APPEND_PIECE_BYTES + piece.bytes.len())
    });
    estimated_wal_record_bytes(request, merge, inline_content)
        .saturating_sub(requested)
        .saturating_add(planned)
        .saturating_add(carried_layout_bytes(deltas))
}

fn operation_bytes(operation: &FilesystemOperation) -> usize {
    match operation {
        FilesystemOperation::CreateDirectory { path, parents } => {
            if *parents {
                create_path_bytes(path)
            } else {
                CREATE_INODE_BYTES + BIND_BYTES + NAMES_BYTES
            }
        }
        FilesystemOperation::CreateDirectoryByInode { .. } => {
            CREATE_INODE_BYTES + BIND_BYTES + NAMES_BYTES
        }
        FilesystemOperation::PutFile { path, .. } => {
            create_path_bytes(path) + BIND_REVISION_BYTES + REVISION_BYTES
        }
        FilesystemOperation::CreateFileByInode { .. } => {
            CREATE_INODE_BYTES + FILE_BIND_BYTES + NAMES_BYTES + REVISION_BYTES
        }
        FilesystemOperation::PutFileRevisionByInode { .. }
        | FilesystemOperation::RestoreRevision { .. }
        | FilesystemOperation::RestoreRevisionByInode { .. } => REVISION_BYTES,
        FilesystemOperation::AppendFile { inline_content, .. }
        | FilesystemOperation::AppendFileByInode { inline_content, .. } => {
            REVISION_BYTES + APPEND_OFFSET_BYTES + APPEND_PIECE_BYTES + inline_content.len()
        }
        FilesystemOperation::DeletePath { .. } | FilesystemOperation::DeleteByInode { .. } => {
            DELETE_BYTES
        }
        FilesystemOperation::MovePath { .. } | FilesystemOperation::MoveByInode { .. } => {
            DELETE_BYTES + UNBIND_BYTES + FILE_BIND_BYTES + NAMES_BYTES
        }
        FilesystemOperation::CopyPath { .. } | FilesystemOperation::CopyByInode { .. } => {
            CREATE_INODE_BYTES + FILE_BIND_BYTES + NAMES_BYTES + REVISION_BYTES + ATTRIBUTES_BYTES
        }
        FilesystemOperation::RestoreDeleted { .. } => REVOKE_BYTES + FILE_BIND_BYTES + NAMES_BYTES,
        FilesystemOperation::UpdateAttributes { .. }
        | FilesystemOperation::UpdateAttributesByInode { .. } => ATTRIBUTES_BYTES,
        FilesystemOperation::UpdateAccess { .. }
        | FilesystemOperation::UpdateAccessByInode { .. } => ACCESS_BYTES,
    }
}

fn create_path_bytes(path: &AbsolutePath) -> usize {
    path.components().iter().fold(0_usize, |bytes, component| {
        let display_name = component.as_str();
        let name_key_bytes = loonfs_types::name_key_for_display_name(display_name).len();
        bytes.saturating_add(
            CREATE_INODE_BYTES
                + BIND_BYTES
                + cbor_string_bytes(display_name.len())
                + cbor_string_bytes(name_key_bytes),
        )
    })
}

#[cfg(test)]
mod tests;
