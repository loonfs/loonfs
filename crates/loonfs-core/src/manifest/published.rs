//! The rule that moves a head held above one manifest onto a later one, and
//! the report of a maintenance call's publication.

use crate::namespace::basis::{MetadataBasis, ReadBasis};
use crate::namespace::control::LoadedManifest;
use crate::namespace::held::Held;
use crate::namespace::state::NamespaceReadState;
use crate::wal::ProjectedWalTail;
use std::sync::Arc;

/// Whether `manifest`, a manifest above `basis`, is at the basis's head: an
/// active manifest with the same writer epoch that folds the WAL through
/// the same number, to the same commit. `head` is a head above `basis`, so
/// it has the basis's folded WAL number and writer epoch.
///
/// Such a manifest is a compaction, a retention window change, an
/// extension's publication, or a fold's manifest that folds nothing and
/// publishes a retention advance's floor, over `basis`, or several of them.
/// None of the other publications is at the basis's head, because a claim
/// changes the writer epoch, a fold of a tail changes the folded WAL number,
/// and a tombstone changes the status. Those four publications copy every field of their predecessor
/// that replay reads (`head_seq` and `folded_wal_no`), and they keep
/// whether the manifest lists runs. Replay adds the root directory above a
/// manifest that lists no runs. So the WAL tail projected above `basis` is
/// also the tail above `manifest`. (A compaction needs runs to compact, and
/// it keeps every live row, including the root directory's.)
pub(crate) fn same_head(
    basis: &MetadataBasis,
    head: &NamespaceReadState,
    manifest: &LoadedManifest,
) -> bool {
    let payload = manifest.payload();
    payload.status.is_active()
        && payload.writer_epoch == head.writer_epoch
        && payload.folded_wal_no == head.folded_wal_no
        && payload.head_seq == basis.manifest().head_seq
}

/// Moves `held`, a head and its basis, and `tail`, the WAL tail projected
/// above the basis, onto `manifest`, and returns `false` when the head can't
/// move there.
///
/// A manifest at or below the basis's number leaves the head and the tail
/// where they are. After a move, and for such a manifest, `held` merges
/// `manifest`'s check (see [`Held::merge`]).
///
/// A manifest at the basis's head (see [`same_head`]) keeps the tail. A fold
/// moves the head when it's active, has the head's writer epoch, folds a WAL
/// number above the head's folded number and at most its head's, and its
/// `head_seq` is the last commit of a chunk of the tail. The tail above the
/// fold's manifest is then the chunks after its `head_seq`, because a fold
/// folds whole WAL objects, oldest first. For example, if a fold read the
/// WAL through the commit at sequence 10, and a session then wrote the
/// commits at 11 and 12, the tail above the fold's manifest is those two
/// commits. A fold's manifest lists runs, so the cut also drops the root
/// directory that replay adds above a manifest without runs. A manifest at
/// the basis's head keeps that directory, which is why it keeps the tail
/// instead of cutting it. The head that moves has the manifest's retention
/// floor, because a view's floor is its manifest's.
///
/// The head is a writer position, which moves here only through
/// `WriterPosition::move_to`, from the session status's `follow`. `follow`
/// drops a position whose writer epoch isn't the session's, and the manifest
/// that it moves the position onto is the session's recorded manifest,
/// which is an active manifest of the session's epoch. Only the session
/// publishes under its epoch, so every manifest between the basis and the
/// recorded manifest is a publication of the session too, and the recorded
/// manifest's folded WAL number and `head_seq` are enough to find the tail
/// above it.
///
/// The head can't move onto a manifest in these cases:
///
/// - A tombstone, which the session's own deletion publishes, or a manifest
///   of another writer epoch, which follows another writer's claim. The
///   session records no tombstone (recording a tombstone ends the session),
///   and `follow` drops a position of another epoch, so `follow` never moves
///   a position onto either one.
/// - A manifest of the head's epoch that isn't at the basis's head and folds
///   no WAL number above the head's folded one.
/// - A fold past the head's WAL number. That fold covered a WAL object that
///   the head hasn't read, and moving onto it would leave the head's WAL
///   number below its folded WAL number, which the tail and the head's count
///   of unfolded WAL objects assume never happens. The format spec requires
///   that a writer not keep "a position whose manifest folds past the
///   position's tip" (format spec, "Replaying the visible WAL").
/// - A fold whose `head_seq` isn't the last commit of a chunk of the tail.
///
/// No publication of the session matches the last three cases, and the
/// recorded manifest is always a manifest that this process put, so those
/// checks protect against a fault in this process (a wrong manifest that it
/// built, or a stale copy of a position that it moves), not against the
/// store.
pub(crate) fn move_read_basis(
    held: &mut Held<ReadBasis>,
    tail: &mut Arc<ProjectedWalTail>,
    manifest: &Held<LoadedManifest>,
) -> bool {
    if manifest.manifest_no() > held.manifest_no() {
        let ReadBasis { head, basis } = held.read_basis_mut();
        let loaded = manifest.manifest();
        let payload = loaded.payload();
        if !same_head(basis, head, loaded) {
            if !payload.status.is_active()
                || payload.writer_epoch != head.writer_epoch
                || payload.folded_wal_no <= head.folded_wal_no
                || payload.folded_wal_no > head.wal_no
            {
                return false;
            }
            let Some(after) = tail.after_seq(payload.head_seq, head.seq) else {
                return false;
            };
            head.folded_wal_no = payload.folded_wal_no;
            *tail = Arc::new(after);
        }
        *basis = MetadataBasis::new(loaded.manifest());
    }
    held.merge(manifest);
    true
}
