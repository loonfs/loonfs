//! Store request concurrency for read and write operations.

/// Bounds the store reads that one fan-out (one `buffered` or
/// `buffer_unordered` window) keeps in flight. Fan-outs nest and run side by
/// side, so one operation can keep more reads in flight than this. The
/// runtime's `ExecutionBudget` bounds how many operations run at once, not
/// their requests.
pub(crate) const STORE_READS_IN_FLIGHT: usize = 16;

/// Bounds the store writes that one fan-out keeps in flight. A large object's
/// write inside the fan-out sends its parts several at a time, so one
/// operation can keep more writes in flight than this.
pub(crate) const STORE_WRITES_IN_FLIGHT: usize = 32;

/// Bounds the members whose roots one pool collection reads at once. Each
/// member's read keeps its own requests within [`STORE_READS_IN_FLIGHT`].
pub(crate) const POOL_MEMBER_READS_IN_FLIGHT: usize = STORE_READS_IN_FLIGHT;
