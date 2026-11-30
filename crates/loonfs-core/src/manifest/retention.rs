//! The plan of a retention floor advance and the manifest that raises the
//! floor, and the namespace's retention window through a verified successor
//! manifest.

use crate::commit::publication_lane::{LaneGuard, LaneTurn};
use crate::commit::publish_view::WriterPosition;
use crate::commit::unit_report::{UnitBasis, UnitReport};
use crate::error::{CoreError, Result};
use crate::limits::GC_GRACE_WINDOW_MS;
use crate::metadata::manifest_index::commits_after_page;
use crate::namespace::control::LoadedManifest;
use crate::namespace::store::NamespaceStore;
use crate::time::OperationClock;
use loonfs_objectstore::ObjectStore;
use loonfs_types::{CommitSeq, RetentionAdvanceDue, RetentionWindow, SetRetentionWindowResponse};
use std::num::NonZeroU64;

/// Where a retention advance moves the floor.
///
/// The floor never moves down and never passes the folded manifest head.
/// Whatever the target, the advance also treats the grace window
/// ([`GC_GRACE_WINDOW_MS`]) before its clock as a cutoff, so the floor stops
/// at or below the last commit at or before that time, found by the same walk as a
/// [`Self::Cutoff`] target (format spec, "Advancing the retention floor"). A
/// target at or below the current floor leaves the floor where it is.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RetentionTarget {
    /// The folded manifest head.
    #[default]
    Head,
    /// This sequence.
    Seq(CommitSeq),
    /// The last commit committed at or before `cutoff_at_ms`.
    ///
    /// Commit times come from writers' clocks and need not increase with
    /// sequence, so the advance reads commits upward from the floor and stops
    /// at the first one committed after the cutoff.
    Cutoff {
        /// A Unix time in milliseconds.
        cutoff_at_ms: u64,
    },
    /// The last commit committed at or before the current time minus the
    /// namespace's retention window. When the namespace has no window, the
    /// floor stays where it is.
    ///
    /// The advance reads the namespace's window from the manifest it loads
    /// to find the target, so a host that advances floors on a schedule
    /// needs no extra request to read each namespace's window.
    Window,
}

/// What a retention advance does, planned from one manifest, and when an
/// advance toward [`RetentionTarget::Window`] next moves the floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionPlan {
    /// Where the advance moves the floor.
    pub floor: PlannedFloor,
    /// The earliest Unix time in milliseconds at which an advance toward
    /// [`RetentionTarget::Window`] would move the floor above the planned
    /// floor, by what the plan read (format spec, "Advancing the retention
    /// floor"). A time at or before the plan's clock means that such an
    /// advance can move the floor now. `None` when the manifest records no
    /// retention window, or when no such advance moves the floor before a
    /// commit that the plan didn't read is folded, such as a new commit.
    pub next_advance_at_ms: Option<u64>,
}

/// Where a retention advance moves the floor, planned from one manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlannedFloor {
    /// The floor stays at this sequence, the floor that the plan started
    /// from.
    Stays(CommitSeq),
    /// The floor moves up to this sequence.
    Moves(CommitSeq),
}

impl PlannedFloor {
    /// Returns the floor after the planned advance.
    pub fn seq(self) -> CommitSeq {
        match self {
            Self::Stays(seq) | Self::Moves(seq) => seq,
        }
    }
}

/// The earliest commit of the WAL tail above the manifest that a retention
/// plan plans from, when the caller has read that tail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionTail {
    /// The caller read the tail, such as a writer session's position, whose
    /// earliest commit was committed at `oldest_commit_at_ms`, or `None` for
    /// a tail without a commit, such as a tail of fences alone.
    Read { oldest_commit_at_ms: Option<u64> },
    /// The caller didn't read the tail.
    Unread,
}

/// Returns when an advance toward [`RetentionTarget::Window`] under
/// `retention_window_ms` can pass a folded commit committed at
/// `committed_at_ms`: once the commit is older than both the window and the
/// grace window ([`GC_GRACE_WINDOW_MS`]), because the advance's cutoff is the
/// earlier of the two cutoffs.
fn window_advance_due_at_ms(retention_window_ms: NonZeroU64, committed_at_ms: u64) -> u64 {
    committed_at_ms.saturating_add(retention_window_ms.get().max(GC_GRACE_WINDOW_MS))
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Plans where a retention advance toward `target` moves the floor of
    /// `current`, the manifest of a writer position or the current manifest
    /// of a live namespace, and publishes nothing (format spec, "Advancing
    /// the retention floor"). The plan uses the namespace's wall clock as the
    /// current time for the grace window's cutoff and for a
    /// [`RetentionTarget::Window`] cutoff.
    ///
    /// The plan makes no request when the target is at or below the
    /// manifest's floor. Otherwise, it reads commits upward from that floor
    /// once, and it stops at the target or at the first commit after the
    /// cutoff, which is the earlier of the target's own cutoff, if it has
    /// one, and the current time minus the grace window. A floor that isn't
    /// above the manifest's floor stays at the manifest's floor.
    ///
    /// The plan's time of the next advance toward the window target comes
    /// from the first commit above the planned floor, because that advance
    /// moves the floor once that commit is older than both the manifest's
    /// window and the grace window:
    ///
    /// - When the walk stopped at that commit, the time is exact.
    /// - When the manifest has that commit but the walk didn't read it (a
    ///   sequence target below the head, or a target at or below the floor),
    ///   the time is the plan's clock, so the next advance reads it.
    /// - When the manifest has no commit above the planned floor, the first
    ///   one is in `tail` or not yet written. The time comes from the tail's
    ///   earliest commit, which is at most as old as the first one. Without
    ///   a read of the tail, the time is the plan's clock when the advance
    ///   moves the floor, because the advance then folds the tail, and
    ///   `None` when it doesn't, because a plan reads folded commits only.
    pub async fn plan_retention_floor(
        &self,
        current: &LoadedManifest,
        tail: RetentionTail,
        target: RetentionTarget,
    ) -> Result<RetentionPlan> {
        let now_ms = self.start_clock().request_at_ms();
        let manifest = current.payload();
        let retention_floor_seq = manifest.retention_floor_seq;
        let age_cutoff_at_ms = now_ms.saturating_sub(GC_GRACE_WINDOW_MS);
        let (through, cutoff_at_ms) = match target {
            RetentionTarget::Head => (manifest.head_seq, age_cutoff_at_ms),
            RetentionTarget::Seq(seq) => (seq.min(manifest.head_seq), age_cutoff_at_ms),
            RetentionTarget::Cutoff { cutoff_at_ms } => {
                (manifest.head_seq, cutoff_at_ms.min(age_cutoff_at_ms))
            }
            RetentionTarget::Window => match manifest.retention_window_ms {
                Some(window_ms) => (
                    manifest.head_seq,
                    now_ms.saturating_sub(window_ms.get()).min(age_cutoff_at_ms),
                ),
                None => (manifest.retention_floor_seq, age_cutoff_at_ms),
            },
        };
        let walk = if through <= retention_floor_seq {
            CommitWalk {
                last: retention_floor_seq,
                stopped_at_ms: None,
            }
        } else {
            last_commit_at_or_before(self, current, through, cutoff_at_ms).await?
        };
        let floor = if walk.last <= retention_floor_seq {
            PlannedFloor::Stays(retention_floor_seq)
        } else {
            PlannedFloor::Moves(walk.last)
        };
        let next_advance_at_ms = manifest.retention_window_ms.and_then(|window_ms| {
            let due_at_ms = |committed_at_ms| window_advance_due_at_ms(window_ms, committed_at_ms);
            if let Some(stopped_at_ms) = walk.stopped_at_ms {
                return Some(due_at_ms(stopped_at_ms));
            }
            if floor.seq() < manifest.head_seq {
                return Some(now_ms);
            }
            match tail {
                RetentionTail::Read {
                    oldest_commit_at_ms,
                } => oldest_commit_at_ms.map(due_at_ms),
                RetentionTail::Unread => matches!(floor, PlannedFloor::Moves(_)).then_some(now_ms),
            }
        });
        Ok(RetentionPlan {
            floor,
            next_advance_at_ms,
        })
    }

    /// Returns when an advance toward [`RetentionTarget::Window`] next moves
    /// the floor of `current`, from at most one commit read, for a report of
    /// due work that plans no advance.
    ///
    /// The advance's walk stops at the first commit committed after its
    /// cutoff, so the first commit above the floor settles the state: the
    /// advance moves the floor once that commit is older than both the
    /// manifest's window and the grace window, whatever the ages of later
    /// commits. So the state is the one that [`Self::plan_retention_floor`]
    /// reports for that target (now when the plan moves the floor, and its
    /// next advance time otherwise), and its cost doesn't grow with the
    /// number of commits that an advance would pass:
    ///
    /// - Without a window in the manifest, no window.
    /// - With a commit above the floor in the manifest, the one read of the
    ///   `commits` family that the walk makes first, and now when that
    ///   commit is old enough, or the time at which it becomes old enough.
    /// - With no commit above the floor in the manifest, no read. The time
    ///   comes from `tail_oldest_commit_at_ms`, the earliest commit of the
    ///   WAL tail above `current`, which can be in the past because a fold
    ///   has to publish the commit first, and on-commit for a tail without a
    ///   commit.
    pub async fn retention_advance_due(
        &self,
        current: &LoadedManifest,
        tail_oldest_commit_at_ms: Option<u64>,
    ) -> Result<RetentionAdvanceDue> {
        let manifest = current.payload();
        let Some(window_ms) = manifest.retention_window_ms else {
            return Ok(RetentionAdvanceDue::NoWindow);
        };
        let now_ms = self.start_clock().request_at_ms();
        if manifest.head_seq <= manifest.retention_floor_seq {
            return Ok(
                tail_oldest_commit_at_ms.map_or(RetentionAdvanceDue::OnCommit, |at_ms| {
                    RetentionAdvanceDue::At {
                        due_at_ms: window_advance_due_at_ms(window_ms, at_ms),
                    }
                }),
            );
        }
        let basis = self.current_segments(current);
        let first =
            commits_after_page(&basis.segments, manifest.retention_floor_seq, 1, usize::MAX)
                .await?
                .pop();
        Ok(match first {
            Some(commit) => {
                let due_at_ms = window_advance_due_at_ms(window_ms, commit.committed_at_ms);
                if due_at_ms <= now_ms {
                    RetentionAdvanceDue::Now
                } else {
                    RetentionAdvanceDue::At { due_at_ms }
                }
            }
            // For a manifest whose head is above its floor without a commit
            // row above the floor, the plan reports its clock reading, so
            // the next advance reads the family again, and so does this.
            None => RetentionAdvanceDue::At { due_at_ms: now_ms },
        })
    }

    /// Checks that every segment of `planned`, the manifest that a retention
    /// advance planned its floor from, exists, before the advance ends the
    /// replay guarantee for the history below the new floor (format spec,
    /// "Advancing the retention floor"). The check sends one HEAD for each
    /// segment. A missing segment returns `manifest_replaced` when a newer
    /// manifest replaced `planned`, so the caller plans again from the
    /// newest manifest, and `namespace_corrupt` otherwise.
    pub async fn verify_planned_segments(&self, planned: &LoadedManifest) -> Result<()> {
        self.current_segments(planned)
            .segments
            .verify_segments_exist()
            .await
    }

    /// Folds the WAL tail of `position`, a writer session's position, and
    /// publishes one manifest that includes that fold and whose floor is the
    /// higher of the old floor and `target`, as one publication of the
    /// session's publication lane (format spec, "Advancing the retention
    /// floor"). It is a retention advance's last step, the fold of what
    /// arrived during the advance's ordinary fold.
    ///
    /// The caller keeps `lane`, the session's publication lane, and the
    /// session's commit queue for this whole step, after the WAL put in
    /// flight was settled, so every commit written before the manifest is in
    /// it, and every commit after it is validated against the new floor. The
    /// manifest is published even when nothing arrived, because the floor is
    /// in it, and nothing is published only when nothing arrived and the old
    /// floor is already at or above `target`. The report's value is the floor
    /// of the session's newest published manifest after the call. The report's
    /// basis is `UnitBasis::Store` when the call put a manifest, and otherwise
    /// `UnitBasis::Session` with the turn's writer epoch. A `target` above the
    /// position's head returns `invalid_request` and writes nothing, because
    /// readers refuse a manifest whose floor is above its head.
    pub(crate) async fn raise_retention_floor(
        &self,
        position: &WriterPosition,
        lane: &mut LaneGuard<'_>,
        target: CommitSeq,
        clock: &OperationClock,
    ) -> Result<UnitReport<CommitSeq>> {
        // The position is exact while the caller keeps both queues, so its
        // head is the head after the fold of what arrived. A planned target
        // is at most a head that the position has already passed.
        let head_seq = position.read_basis().head().seq;
        if target > head_seq {
            return Err(CoreError::InvalidRetentionTarget { target, head_seq });
        }
        let published = self
            .fold_while_paused(position, lane, clock, |payload| {
                payload.retention_floor_seq = payload.retention_floor_seq.max(target);
            })
            .await?;
        let turn = lane.acquired_turn();
        Ok(UnitReport {
            value: turn.basis().manifest().retention_floor_seq(),
            basis: match published {
                Some(_) => UnitBasis::Store,
                None => UnitBasis::Session {
                    writer_epoch: turn.writer_epoch(),
                },
            },
        })
    }

    /// Publishes the manifest after the turn's basis, the newest manifest
    /// that a writer session published, as a publication of the session's
    /// publication lane, whose turn is `turn`, with the retention window set
    /// to `retention_window_ms`, or cleared when it's `None`, and nothing
    /// else changed (format spec, "Advancing the retention floor").
    ///
    /// The manifest is put once (see [`Self::publish_manifest_in_turn`]).
    /// If the basis already has the requested window, the call publishes
    /// nothing, and the report's basis is `UnitBasis::Session` with the turn's
    /// writer epoch.
    /// Only a publication of the session's lane can call this, so the
    /// change is published only while the session has its epoch, it takes
    /// its turn with the session's other manifest publications, and the put
    /// doesn't wait for the session's commits.
    pub async fn set_retention_window_from(
        &self,
        turn: LaneTurn<'_>,
        retention_window_ms: Option<RetentionWindow>,
    ) -> Result<UnitReport<SetRetentionWindowResponse>> {
        let retention_window_ms = retention_window_ms.map(NonZeroU64::from);
        let clock = self.start_clock();
        let mut payload = turn.basis().manifest().payload().clone();
        let response = SetRetentionWindowResponse {
            namespace_id: self.namespace_id.clone(),
            retention_window_ms: retention_window_ms.map(NonZeroU64::get),
        };
        if payload.retention_window_ms == retention_window_ms {
            return Ok(UnitReport {
                value: response,
                basis: UnitBasis::Session {
                    writer_epoch: turn.writer_epoch(),
                },
            });
        }
        payload.retention_window_ms = retention_window_ms;
        self.publish_manifest_in_turn(
            turn,
            payload,
            super::publish::AddedSegments::WrittenUnderClock,
            &clock,
        )
        .await?;
        Ok(UnitReport::from_store(response))
    }
}

/// How a walk of the `commits` family upward from a manifest's floor ended.
struct CommitWalk {
    /// The last commit that the walk passed, or the floor when it passed
    /// none.
    last: CommitSeq,
    /// The `committed_at_ms` of the commit after `last` when that commit,
    /// dated after the cutoff, ended the walk, and `None` when the walk
    /// reached its end sequence or the manifest's last commit.
    stopped_at_ms: Option<u64>,
}

/// Walks the commits at or below `through` upward from `current`'s floor, and
/// returns the last commit at or before `cutoff_at_ms` that the walk passed.
///
/// The walk stops at the first commit committed after the cutoff, even if a
/// later commit is older, because commit times come from writers' clocks and
/// need not increase with sequence. If the first commit above the floor is
/// later than the cutoff, the walk returns the floor.
async fn last_commit_at_or_before<S: ObjectStore>(
    namespace: &NamespaceStore<S>,
    current: &LoadedManifest,
    through: CommitSeq,
    cutoff_at_ms: u64,
) -> Result<CommitWalk> {
    let basis = namespace.current_segments(current);
    let mut last = current.retention_floor_seq();
    // One commit per scan: a commit row can be large, and the memo keeps the
    // block for the next call within the caller's read budget.
    while last < through {
        let Some(commit) = commits_after_page(&basis.segments, last, 1, usize::MAX)
            .await?
            .pop()
        else {
            break;
        };
        if commit.committed_at_ms > cutoff_at_ms {
            return Ok(CommitWalk {
                last,
                stopped_at_ms: Some(commit.committed_at_ms),
            });
        }
        last = commit.committed_seq;
    }
    Ok(CommitWalk {
        last,
        stopped_at_ms: None,
    })
}
