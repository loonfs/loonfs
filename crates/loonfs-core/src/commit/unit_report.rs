//! [`UnitReport`], the value of one unit of a writer session with what the
//! value rests on, which says whether the session confirms its position
//! before it returns the value.

/// What the value of one unit of a writer session rests on: a commit batch,
/// a deletion, or a publication of the session's lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitBasis {
    /// The store, or no view at all. The unit loaded its view from the store
    /// (an acquisition's discovery or the writer's load), or it sent its put,
    /// which fails when another writer's fence or claim is at the put's
    /// number, or every result of its batch stands without confirmation (see
    /// [`stands_without_confirmation`]).
    Store,
    /// The session's own state alone. The unit computed its value from the
    /// session's kept position, or a publication of the lane from the
    /// session's newest published manifest, and sent no put, such as a batch
    /// whose commits were all refused. Another writer may have replaced that
    /// manifest since the session last checked it, so the session confirms
    /// its position before it returns the value (format spec, "Publication
    /// and group commit").
    Session,
}

/// Returns whether a commit's `result` stands without a confirmed view.
///
/// Nothing confirms the view that an attempt planned from when its WAL put
/// fails, when the view turns out replaced, or when the session's check
/// doesn't confirm the position. Only a preparation panic's error stands.
/// It says that the server hit a bug, which stays true whatever the view,
/// and the commit isn't prepared again, so the panic is recorded once. Every other result, a replay
/// included, came from the view, and after another writer's claim it could
/// be false.
pub fn stands_without_confirmation(result: &crate::Result<super::engine::RecordedCommit>) -> bool {
    matches!(result, Err(crate::CoreError::CommitPreparationPanicked(_)))
}

/// The value of one unit of a writer session, and what the value rests on.
#[derive(Debug)]
pub struct UnitReport<T> {
    pub value: T,
    pub basis: UnitBasis,
}

impl<T> UnitReport<T> {
    /// Returns `value` as the value of a unit that rests on the store.
    pub fn from_store(value: T) -> Self {
        Self {
            value,
            basis: UnitBasis::Store,
        }
    }
}
