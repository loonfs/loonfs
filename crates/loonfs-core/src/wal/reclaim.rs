//! The rule for a WAL number that no fold has covered.

use loonfs_types::WalNo;

/// Returns whether `wal_no` is above `folded_wal_no`, the folded WAL number
/// of the newest manifest, so that no fold has covered it.
///
/// A collection deletes WAL objects only at or below a published manifest's
/// `folded_wal_no`, so a WAL object above the newest manifest's
/// `folded_wal_no` is still needed for replay, and a collection keeps it.
pub(crate) fn wal_no_is_unfolded(wal_no: WalNo, folded_wal_no: WalNo) -> bool {
    wal_no > folded_wal_no
}
