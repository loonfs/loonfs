//! The work in flight that one or more runtimes share.

use crate::metrics::{MetricsRecorder, NoopMetricsRecorder};
pub(crate) use loonfs_core::BudgetPermit;
use loonfs_core::{Permits, WritePermits};
use metrics::{AdmissionInstruments, ExecutionBudgetInstruments};
use std::fmt;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

mod metrics;
#[cfg(test)]
mod read_tests;
#[cfg(test)]
mod tests;

/// Default maximum WAL-tail folds that the runtimes sharing one budget run at
/// once.
pub const DEFAULT_MAX_CONCURRENT_FOLDS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
/// Default maximum metadata compaction units that the runtimes sharing one
/// budget run at once.
pub const DEFAULT_MAX_CONCURRENT_COMPACTIONS: NonZeroUsize = NonZeroUsize::new(2).unwrap();
/// Default maximum public reads that runtimes sharing one budget run at once.
pub const DEFAULT_MAX_CONCURRENT_READS: NonZeroUsize = NonZeroUsize::new(64).unwrap();
/// Default maximum publication batches that runtimes sharing one budget run
/// at once.
pub const DEFAULT_MAX_CONCURRENT_PUBLICATIONS: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// Default maximum garbage collections that the runtimes sharing one budget
/// run at once.
pub const DEFAULT_MAX_CONCURRENT_COLLECTIONS: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// Default maximum content object writes that the runtimes sharing one
/// budget run at once.
pub const DEFAULT_MAX_CONCURRENT_CONTENT_WRITES: NonZeroUsize = NonZeroUsize::new(32).unwrap();
/// Default maximum uploads that the runtimes sharing one budget write at
/// once.
pub const DEFAULT_MAX_CONCURRENT_UPLOAD_WRITES: NonZeroUsize = NonZeroUsize::new(32).unwrap();
const DEFAULT_MAX_ADMITTED_REQUESTS: NonZeroUsize = NonZeroUsize::new(8192).unwrap();
const DEFAULT_MAX_ADMITTED_BYTES: NonZeroUsize = NonZeroUsize::new(64 * 1024 * 1024).unwrap();
/// Default merge allowance, the estimated peak memory of the merges that
/// plan and publish at once.
///
/// Admission estimates a merge's peak as five times its planned WAL bytes.
/// A file create whose content has a layout of one extent plans 5,455
/// bytes, so the default admits a merge of about 19,700 file creates while
/// no other merge is admitted. One WAL object fits about 98,400 creates,
/// and an allowance of 2.5 GiB, five times the WAL object's 512 MiB,
/// admits every merge that fits one WAL object.
pub const DEFAULT_MAX_MERGE_BYTES: NonZeroUsize = NonZeroUsize::new(512 * 1024 * 1024).unwrap();

/// Work in flight that one or more runtimes share.
///
/// It covers admitted publication requests, running reads and publications, WAL
/// folds, metadata compactions, the decoded input one compaction may keep,
/// content writes, and upload writes.
///
/// Each [`LoonFs`](crate::LoonFs) built with the budget charges the
/// publication requests it admits to the budget's totals, and takes its
/// read, publication, fold, compaction, content write, and upload write permits from it, so the limits bound the
/// work of every runtime that shares it. Publication admission never waits: a request
/// past an admitted total fails at once with `commit_queue_full`. A merge
/// isn't charged to the byte total. Merges share the merge allowance by
/// their reservations, which grow while they plan to their estimates, five
/// times their planned WAL bytes or the memory that planning uses, whichever
/// is larger. A merge whose reservation doesn't fit beside the others fails
/// at once with `server_busy`, and a merge whose estimate exceeds the whole
/// allowance fails with `merge_too_large`. The estimate is required, and a
/// reservation's growth by the rows that the merge's plan keeps for the
/// writer is optional. Without room for that growth, the merge drops the
/// rows. Permit
/// waits are first come, first served, whichever runtime they belong to. No
/// runtime has a reserved share, so an idle runtime reserves nothing. A
/// host that wants to isolate runtimes from each other gives them separate
/// budgets. The per-namespace admission limits stay with each runtime (see
/// [`PublicationPolicy`](crate::PublicationPolicy)). Clones share the budget.
/// A runtime built without one creates a private budget with the
/// default limits.
#[derive(Clone)]
pub struct ExecutionBudget {
    inner: Arc<ExecutionBudgetInner>,
}

struct ExecutionBudgetInner {
    admission: AdmittedTotals,
    reads: Arc<Permits>,
    publications: Permits,
    folds: Permits,
    compactions: Arc<Permits>,
    collections: Permits,
    max_compaction_input_bytes: NonZeroUsize,
    write_permits: Arc<WritePermits>,
}

impl fmt::Debug for ExecutionBudget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ExecutionBudget")
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

impl Default for ExecutionBudget {
    fn default() -> Self {
        Self::builder().build()
    }
}

impl ExecutionBudget {
    /// Starts a budget builder with the default limits and no metrics
    /// recorder.
    pub fn builder() -> ExecutionBudgetBuilder {
        ExecutionBudgetBuilder {
            max_admitted_requests: DEFAULT_MAX_ADMITTED_REQUESTS,
            max_admitted_bytes: DEFAULT_MAX_ADMITTED_BYTES,
            max_merge_bytes: DEFAULT_MAX_MERGE_BYTES,
            max_concurrent_reads: DEFAULT_MAX_CONCURRENT_READS,
            max_concurrent_publications: DEFAULT_MAX_CONCURRENT_PUBLICATIONS,
            max_concurrent_folds: DEFAULT_MAX_CONCURRENT_FOLDS,
            max_concurrent_compactions: DEFAULT_MAX_CONCURRENT_COMPACTIONS,
            max_concurrent_collections: DEFAULT_MAX_CONCURRENT_COLLECTIONS,
            max_compaction_input_bytes:
                loonfs_types::format::segment_blocks::DEFAULT_MAX_COMPACTION_INPUT_BYTES,
            max_concurrent_content_writes: DEFAULT_MAX_CONCURRENT_CONTENT_WRITES,
            max_concurrent_upload_writes: DEFAULT_MAX_CONCURRENT_UPLOAD_WRITES,
            metrics_recorder: None,
        }
    }

    /// Snapshots the work admitted, running, and waiting under the budget,
    /// summed over every runtime that shares it.
    pub fn stats(&self) -> ExecutionBudgetStats {
        let admitted = *self.inner.admission.lock();
        let reads = self.inner.reads.counts();
        let publications = self.inner.publications.counts();
        let folds = self.inner.folds.counts();
        let compactions = self.inner.compactions.counts();
        let collections = self.inner.collections.counts();
        let content_writes = self.inner.write_permits.content_writes().counts();
        let upload_writes = self.inner.write_permits.upload_writes().counts();
        ExecutionBudgetStats {
            admitted_requests: admitted.requests,
            admitted_bytes: admitted.bytes,
            admitted_merges: admitted.merges,
            admitted_merge_bytes: admitted.merge_bytes,
            reads_running: reads.running,
            reads_waiting: reads.waiting,
            publications_running: publications.running,
            publications_waiting: publications.waiting,
            folds_running: folds.running,
            folds_waiting: folds.waiting,
            compactions_running: compactions.running,
            compactions_waiting: compactions.waiting,
            collections_running: collections.running,
            collections_waiting: collections.waiting,
            content_writes_running: content_writes.running,
            content_writes_waiting: content_writes.waiting,
            upload_writes_running: upload_writes.running,
            upload_writes_waiting: upload_writes.waiting,
        }
    }

    pub(crate) fn write_permits(&self) -> Arc<WritePermits> {
        Arc::clone(&self.inner.write_permits)
    }

    /// Charges one admitted publication request to the totals. A request
    /// past a total, or a merge whose reservation doesn't fit the merge
    /// allowance beside the other merges' reservations, is refused, and the
    /// change says so and charges nothing. Pass the change to
    /// [`Self::report_admission`] once the caller has unlocked every lock.
    pub(crate) fn charge_admission(&self, charge: AdmissionCharge) -> AdmissionChange {
        self.inner.admission.charge(charge)
    }

    /// Grows an admitted merge's reservation of the merge allowance from
    /// `from` bytes to `to` bytes. A growth past the allowance is refused,
    /// and the change says so and leaves the totals as they were. Pass the
    /// change to [`Self::report_admission`] once the caller has unlocked
    /// every lock.
    pub(crate) fn grow_merge_reservation(&self, from: usize, to: usize) -> AdmissionChange {
        self.inner.admission.grow_merge_reservation(from, to)
    }

    /// Grows an admitted request's charge to the byte total from `from`
    /// bytes to `to` bytes. A growth past the byte total is refused, so the
    /// change is [`AdmissionChange::Rejected`] and the totals stay as they
    /// were. Pass an admitted change to [`Self::report_admission`] once the
    /// caller has unlocked every lock.
    pub(crate) fn grow_request_charge(&self, from: usize, to: usize) -> AdmissionChange {
        self.inner.admission.grow_request_charge(from, to)
    }

    /// Returns what [`Self::charge_admission`] charged, once the request's
    /// work settles. Pass the change to [`Self::report_admission`] once the
    /// caller has unlocked every lock.
    pub(crate) fn refund_admission(&self, charge: AdmissionCharge) -> AdmissionChange {
        self.inner.admission.refund(charge)
    }

    /// Returns the merge allowance, the estimated peak memory that the merges
    /// planning and publishing at once may have.
    pub fn max_merge_bytes(&self) -> NonZeroUsize {
        self.inner.admission.max_merge_bytes
    }

    /// Reports a charge or a refund to the metrics recorder. The recorder is
    /// caller code, so it never runs under a lock.
    pub(crate) fn report_admission(&self, change: AdmissionChange) {
        let instruments = &self.inner.admission.instruments;
        match change {
            AdmissionChange::Admitted(totals) => {
                instruments.report(
                    totals.requests,
                    totals.bytes,
                    totals.merges,
                    totals.merge_bytes,
                );
            }
            AdmissionChange::Rejected => instruments.rejection(),
            AdmissionChange::MergeAllowanceInUse => {}
        }
    }

    pub(crate) async fn read_permit(&self) -> BudgetPermit<'_> {
        self.inner.reads.acquire().await
    }

    /// Takes a read permit if one is free now, and otherwise returns `None`
    /// without waiting.
    pub(crate) fn try_read_permit(&self) -> Option<BudgetPermit<'_>> {
        self.inner.reads.try_acquire()
    }

    /// Waits for a read permit, as [`Self::read_permit`] does, in a form
    /// that read views can share.
    pub(crate) async fn owned_read_permit(&self) -> loonfs_core::OwnedBudgetPermit {
        self.inner.reads.acquire_owned().await
    }

    /// Waits for a publication permit. A namespace's worker has one while
    /// it publishes a batch.
    pub(crate) async fn publication_permit(&self) -> BudgetPermit<'_> {
        self.inner.publications.acquire().await
    }

    /// Waits for a fold permit. Every fold has one, and so does every
    /// operation that may fold first: a namespace deletion, and the creation
    /// of a snapshot or a fork of the current head.
    pub(crate) async fn fold_permit(&self) -> BudgetPermit<'_> {
        self.inner.folds.acquire().await
    }

    /// Waits for a compaction permit. Every compaction unit takes one, and
    /// so does a builder's build and its write of the result.
    pub(crate) async fn compaction_permit(&self) -> BudgetPermit<'_> {
        self.inner.compactions.acquire().await
    }

    /// Waits for a compaction permit, as [`Self::compaction_permit`] does,
    /// in a form that a caller keeps from its read of a build result until
    /// the result's install returns.
    pub(crate) async fn owned_compaction_permit(&self) -> loonfs_core::OwnedBudgetPermit {
        self.inner.compactions.acquire_owned().await
    }

    /// Waits for a collection permit. Every garbage collection of a
    /// namespace or a pool takes one, whether the maintenance scheduler or a
    /// caller starts it, so the number of collections that run at once has a
    /// limit, and so does the memory of their live sets.
    pub(crate) async fn collection_permit(&self) -> BudgetPermit<'_> {
        self.inner.collections.acquire().await
    }

    /// The decoded metadata bytes one compaction may keep.
    pub(crate) fn max_compaction_input_bytes(&self) -> NonZeroUsize {
        self.inner.max_compaction_input_bytes
    }
}

/// Builder for an [`ExecutionBudget`].
#[must_use]
pub struct ExecutionBudgetBuilder {
    max_admitted_requests: NonZeroUsize,
    max_admitted_bytes: NonZeroUsize,
    max_merge_bytes: NonZeroUsize,
    max_concurrent_reads: NonZeroUsize,
    max_concurrent_publications: NonZeroUsize,
    max_concurrent_folds: NonZeroUsize,
    max_concurrent_compactions: NonZeroUsize,
    max_concurrent_collections: NonZeroUsize,
    max_compaction_input_bytes: NonZeroUsize,
    max_concurrent_content_writes: NonZeroUsize,
    max_concurrent_upload_writes: NonZeroUsize,
    metrics_recorder: Option<Arc<dyn MetricsRecorder>>,
}

impl ExecutionBudgetBuilder {
    /// Sets the maximum publication requests admitted and not yet settled,
    /// across every namespace of every runtime that shares the budget. Every
    /// admitted caller counts, including duplicate commits and namespace
    /// deletes, until its work settles, even if the caller disconnects. A
    /// request past the limit fails at once with `commit_queue_full`.
    /// Defaults to 8,192.
    pub fn max_admitted_requests(mut self, limit: NonZeroUsize) -> Self {
        self.max_admitted_requests = limit;
        self
    }

    /// Sets the approximate retained bytes of the publication requests
    /// admitted and not yet settled, counted like
    /// [`Self::max_admitted_requests`]. The estimate includes request data,
    /// prepared proofs, and waiter overhead; it is not a bound on allocator
    /// capacity or on the working memory of a publication. A request past the
    /// limit fails at once with `commit_queue_full`. A merge isn't charged to
    /// it. Defaults to 64 MiB.
    pub fn max_admitted_bytes(mut self, limit: NonZeroUsize) -> Self {
        self.max_admitted_bytes = limit;
        self
    }

    /// Sets the merge allowance, which limits the estimated peak memory of
    /// the merges that plan and publish at once. A merge's estimate is five
    /// times its planned WAL bytes, or the memory that planning the merge
    /// uses, whichever is larger. The runtimes that share the budget admit
    /// merges while their reservations fit the allowance, and a merge whose
    /// reservation doesn't fit beside the others fails at once with
    /// `server_busy`. A merge whose estimate exceeds the whole allowance
    /// fails with `merge_too_large`. A reservation also grows by the rows
    /// that the merge's plan keeps for the writer when the allowance has room,
    /// and otherwise the merge drops the rows, so that growth refuses
    /// nothing. Defaults to
    /// [`DEFAULT_MAX_MERGE_BYTES`].
    pub fn max_merge_bytes(mut self, bytes: NonZeroUsize) -> Self {
        self.max_merge_bytes = bytes;
        self
    }

    /// Limits public reads across every runtime sharing this budget. Reads wait
    /// before their first store request. Each pager page takes one permit.
    /// Streams release it after metadata and content lookup, before returning
    /// the body. Internal reads made by mutations and maintenance take none.
    /// Defaults to [`DEFAULT_MAX_CONCURRENT_READS`].
    pub fn max_concurrent_reads(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_reads = limit;
        self
    }

    /// Sets the maximum number of publication batches run at once. Admitted
    /// work waits in its namespace's queue for a permit. A namespace delete
    /// takes a fold permit instead. Defaults to 8.
    pub fn max_concurrent_publications(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_publications = limit;
        self
    }

    /// Sets the maximum number of WAL tails folded at once. Session folds,
    /// namespace deletions, and the creation of snapshots and forks of the
    /// current head all take a fold permit, because each may fold. Defaults to
    /// [`DEFAULT_MAX_CONCURRENT_FOLDS`].
    pub fn max_concurrent_folds(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_folds = limit;
        self
    }

    /// Sets the maximum number of metadata compaction units run at once,
    /// whether sessions or maintenance calls start them. A compaction never
    /// has a fold permit. Defaults to
    /// [`DEFAULT_MAX_CONCURRENT_COMPACTIONS`].
    pub fn max_concurrent_compactions(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_compactions = limit;
        self
    }

    /// Sets the maximum number of garbage collections run at once, whether
    /// [`Maintenance::gc`](crate::Maintenance::gc) and
    /// [`Maintenance::gc_pool`](crate::Maintenance::gc_pool) calls come from a
    /// scheduler or a caller. Each collection keeps a live set of up to
    /// [`MAX_COLLECTION_BYTES`](crate::MAX_COLLECTION_BYTES). Defaults to
    /// [`DEFAULT_MAX_CONCURRENT_COLLECTIONS`].
    pub fn max_concurrent_collections(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_collections = limit;
        self
    }

    /// Sets the decoded metadata bytes one compaction keeps in memory at once,
    /// whatever the size of its window. Defaults to 64 MiB.
    pub fn max_compaction_input_bytes(mut self, max_compaction_input_bytes: NonZeroUsize) -> Self {
        self.max_compaction_input_bytes = max_compaction_input_bytes;
        self
    }

    /// Sets the maximum number of the engine's own content object writes
    /// run at once. Folds, validation, merges, and direct downloads take a
    /// permit for each content object they write, until the write finishes.
    /// Uploads take their permits from [`Self::max_concurrent_upload_writes`]
    /// instead. Defaults to [`DEFAULT_MAX_CONCURRENT_CONTENT_WRITES`].
    pub fn max_concurrent_content_writes(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_content_writes = limit;
        self
    }

    /// Sets the maximum number of uploads that write their content at once.
    /// Staging a caller's bytes, for an embedded caller or into a proxied
    /// upload session, takes a permit until the write finishes, and a
    /// streamed upload keeps its permit while it waits for the caller's
    /// body. These permits are separate from
    /// [`Self::max_concurrent_content_writes`], so an upload that waits for
    /// its caller's body takes no content write permit. Defaults to
    /// [`DEFAULT_MAX_CONCURRENT_UPLOAD_WRITES`].
    pub fn max_concurrent_upload_writes(mut self, limit: NonZeroUsize) -> Self {
        self.max_concurrent_upload_writes = limit;
        self
    }

    /// Installs the metrics recorder the budget reports its admitted,
    /// running, and waiting work to (see [`crate::metrics`]). The budget
    /// registers its instruments once, when it is built. A budget built
    /// without one reports into a [`NoopMetricsRecorder`]. Give each budget its own recorder: two
    /// budgets on one recorder set the same gauges.
    pub fn metrics_recorder(mut self, recorder: Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = Some(recorder);
        self
    }

    /// Builds the budget.
    pub fn build(self) -> ExecutionBudget {
        let ExecutionBudgetInstruments {
            admission,
            reads,
            publications,
            folds,
            compactions,
            collections,
            content_writes,
            upload_writes,
        } = match &self.metrics_recorder {
            Some(recorder) => ExecutionBudgetInstruments::new(recorder.as_ref()),
            None => ExecutionBudgetInstruments::new(&NoopMetricsRecorder),
        };
        ExecutionBudget {
            inner: Arc::new(ExecutionBudgetInner {
                admission: AdmittedTotals {
                    max_requests: self.max_admitted_requests,
                    max_bytes: self.max_admitted_bytes,
                    max_merge_bytes: self.max_merge_bytes,
                    admitted: Mutex::default(),
                    instruments: admission,
                },
                reads: Arc::new(Permits::new(self.max_concurrent_reads, Some(reads))),
                publications: Permits::new(self.max_concurrent_publications, Some(publications)),
                folds: Permits::new(self.max_concurrent_folds, Some(folds)),
                compactions: Arc::new(Permits::new(
                    self.max_concurrent_compactions,
                    Some(compactions),
                )),
                collections: Permits::new(self.max_concurrent_collections, Some(collections)),
                max_compaction_input_bytes: self.max_compaction_input_bytes,
                write_permits: Arc::new(WritePermits::new(
                    Permits::new(self.max_concurrent_content_writes, Some(content_writes)),
                    Permits::new(self.max_concurrent_upload_writes, Some(upload_writes)),
                )),
            }),
        }
    }
}

/// Work admitted, running, and waiting under an [`ExecutionBudget`], summed
/// over every runtime that shares it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ExecutionBudgetStats {
    /// Publication requests admitted and not yet settled.
    pub admitted_requests: usize,
    /// Estimated retained bytes of the publication requests admitted and not
    /// yet settled, other than a merge.
    pub admitted_bytes: usize,
    /// Merges admitted and not yet settled.
    pub admitted_merges: usize,
    /// Bytes of the merge allowance that the admitted merges reserve.
    pub admitted_merge_bytes: usize,
    /// Public reads that have a read permit.
    pub reads_running: usize,
    /// Public reads waiting for a read permit.
    pub reads_waiting: usize,
    /// Publication batches that have a publication permit.
    pub publications_running: usize,
    /// Namespace publication workers waiting for a publication permit.
    pub publications_waiting: usize,
    /// Folds, and operations that may fold first, that have a fold permit.
    pub folds_running: usize,
    /// Folds, and operations that may fold first, waiting for a fold permit.
    pub folds_waiting: usize,
    /// Metadata compactions that have a compaction permit.
    pub compactions_running: usize,
    /// Metadata compactions waiting for a compaction permit.
    pub compactions_waiting: usize,
    /// Garbage collections that have a collection permit.
    pub collections_running: usize,
    /// Garbage collections waiting for a collection permit.
    pub collections_waiting: usize,
    /// Content object writes that have a content write permit.
    pub content_writes_running: usize,
    /// Content object writes waiting for a content write permit.
    pub content_writes_waiting: usize,
    /// Uploads that have an upload write permit.
    pub upload_writes_running: usize,
    /// Uploads waiting for an upload write permit.
    pub upload_writes_waiting: usize,
}

/// The publication requests admitted and not yet settled, and the limits on
/// them.
struct AdmittedTotals {
    max_requests: NonZeroUsize,
    max_bytes: NonZeroUsize,
    max_merge_bytes: NonZeroUsize,
    admitted: Mutex<Admitted>,
    instruments: AdmissionInstruments,
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Admitted {
    requests: usize,
    bytes: usize,
    merges: usize,
    merge_bytes: usize,
}

/// What one admitted publication request is charged to the totals.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionCharge {
    /// One request and its estimated bytes.
    Request { estimated_bytes: usize },
    /// One request and one merge, which reserves `reserved_bytes` of the
    /// merge allowance. No byte total is charged for the merge.
    Merge { reserved_bytes: usize },
}

impl AdmissionCharge {
    /// Returns the bytes charged to the byte totals.
    pub(crate) fn estimated_bytes(self) -> usize {
        match self {
            Self::Request { estimated_bytes } => estimated_bytes,
            Self::Merge { .. } => 0,
        }
    }

    fn merges(self) -> usize {
        usize::from(matches!(self, Self::Merge { .. }))
    }

    /// Returns the bytes of the merge allowance that the charge reserves.
    pub(crate) fn reserved_merge_bytes(self) -> usize {
        match self {
            Self::Request { .. } => 0,
            Self::Merge { reserved_bytes } => reserved_bytes,
        }
    }
}

/// What a charge or a refund did to the admission totals.
#[derive(Debug, Clone, Copy)]
#[must_use = "report the change with `ExecutionBudget::report_admission`"]
pub(crate) enum AdmissionChange {
    /// The totals after the charge or the refund.
    Admitted(Admitted),
    /// The charge would pass the request total or the byte total, so nothing
    /// was charged.
    Rejected,
    /// The charge is a merge's, and the merge allowance doesn't have room for
    /// its reservation beside the other merges' reservations, so nothing was
    /// charged.
    MergeAllowanceInUse,
}

impl AdmittedTotals {
    fn lock(&self) -> MutexGuard<'_, Admitted> {
        self.admitted
            .lock()
            .expect("the admission totals lock should not be poisoned")
    }

    fn charge(&self, charge: AdmissionCharge) -> AdmissionChange {
        let mut admitted = self.lock();
        let estimated_bytes = charge.estimated_bytes();
        let reserved_merge_bytes = charge.reserved_merge_bytes();
        if admitted.requests >= self.max_requests.get()
            || estimated_bytes > self.max_bytes.get().saturating_sub(admitted.bytes)
        {
            return AdmissionChange::Rejected;
        }
        if reserved_merge_bytes
            > self
                .max_merge_bytes
                .get()
                .saturating_sub(admitted.merge_bytes)
        {
            return AdmissionChange::MergeAllowanceInUse;
        }
        admitted.requests += 1;
        admitted.bytes += estimated_bytes;
        admitted.merges += charge.merges();
        admitted.merge_bytes += reserved_merge_bytes;
        AdmissionChange::Admitted(*admitted)
    }

    fn grow_merge_reservation(&self, from: usize, to: usize) -> AdmissionChange {
        let mut admitted = self.lock();
        let others = admitted.merge_bytes - from;
        if to > self.max_merge_bytes.get().saturating_sub(others) {
            return AdmissionChange::MergeAllowanceInUse;
        }
        admitted.merge_bytes = others + to;
        AdmissionChange::Admitted(*admitted)
    }

    fn grow_request_charge(&self, from: usize, to: usize) -> AdmissionChange {
        let mut admitted = self.lock();
        let others = admitted.bytes - from;
        if to > self.max_bytes.get().saturating_sub(others) {
            return AdmissionChange::Rejected;
        }
        admitted.bytes = others + to;
        AdmissionChange::Admitted(*admitted)
    }

    fn refund(&self, charge: AdmissionCharge) -> AdmissionChange {
        // A refund runs in a drop, which can run while a panic unwinds, and a
        // second panic then aborts the process, so this recovers a poisoned
        // lock instead of panicking. The critical section only updates four
        // counts.
        let mut admitted = self.admitted.lock().unwrap_or_else(PoisonError::into_inner);
        admitted.requests -= 1;
        admitted.bytes -= charge.estimated_bytes();
        admitted.merges -= charge.merges();
        admitted.merge_bytes -= charge.reserved_merge_bytes();
        AdmissionChange::Admitted(*admitted)
    }
}
