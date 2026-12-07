//! The grep worker: its lifecycle, and the bounded steps that build and
//! reorganize one namespace's grep index.

mod build;
mod index_rows;
mod pruning;
mod reorganize;
mod steps;
mod tables;

pub use steps::{
    GrepProgress, GrepPublicationStats, GrepPublishOutcome, GrepSteps,
    DEFAULT_GREP_PUBLISH_INTERVAL_MS,
};

use crate::cache::GrepBlockCache;
use crate::entry::{GrepEntry, GrepIndexStatus};
use crate::reads::NamespaceReads;
use crate::{GrepError, GrepStepBudget, Result};
use loonfs::engine::{DecodedBlockCacheConfig, DecodedBlockCacheStats};
use loonfs::engine::{ExtensionBasis, InstallRefusal};
use loonfs::{Build, CoreError, LoonFs, Namespace, ReadOnly, Writable};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::segment_blocks::{
    DEFAULT_MAX_ROWS_PER_SEGMENT, DEFAULT_MIN_COMPACTION_RUNS, DEFAULT_TARGET_BLOCK_BYTES,
};
use loonfs_types::GrepIndex;
use loonfs_types::{CommitSeq, NamespaceId};
use reorganize::reorganize_due;
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

/// Content bytes one backfill step ingests before it records its cursor.
/// This budgets ingestion, not index reorganization. It happens to share a value
/// with the metadata compaction input limit, and must stay independent
/// so a compaction policy change cannot silently change backfill behavior.
const GREP_BACKFILL_MAX_CONTENT_BYTES_PER_STEP: NonZeroU64 =
    NonZeroU64::new(64 * 1024 * 1024).unwrap();
/// Content reads and index segment writes the worker runs at once. Eight
/// reads of files at the 8 MiB eligibility cap keep at most 64 MiB, the same
/// as one backfill step's content budget.
pub(crate) const GREP_WORKER_REQUESTS_IN_FLIGHT: usize = 8;
/// Decoded bytes of the block cache that a worker's build and reorganize
/// steps read index segments through. It fits 256 data blocks, enough for
/// the blocks that a build step's lookups of 256 values read, and it keeps
/// the blocks of a small segment that a lookup loads whole until the lookup
/// reads them.
const GREP_WORKER_BLOCK_CACHE_DECODED_BYTES: usize = 256 * DEFAULT_TARGET_BLOCK_BYTES.get();
/// Runs at which the index reorganizes its smallest runs when no size tier is
/// ready. It counts runs of every level, so it's grep's own and not core's
/// limit on delta runs.
const GREP_MAX_RUNS: NonZeroUsize = NonZeroUsize::new(8).unwrap();
/// Rows one reorganize step rewrites before it publishes and yields.
const GREP_REORGANIZE_MAX_INPUT_ROWS_PER_STEP: NonZeroUsize = NonZeroUsize::new(131_072).unwrap();

/// Writer-side budgets for one grep build or reorganize step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GramIndexBuildPolicy {
    /// Revisions examined per step, at most `MAX_PAGE_LIMIT`, because a
    /// step reads them as one page of the change feed.
    pub max_files_per_step: NonZeroUsize,
    /// Content bytes read per step.
    pub max_content_bytes_per_step: NonZeroU64,
    /// Rows per written grep segment.
    pub max_rows_per_segment: NonZeroUsize,
    /// Runs at which the index reorganizes its smallest runs, even when no
    /// size tier is ready.
    pub max_runs: NonZeroUsize,
    /// Runs of similar size that the index needs before they're
    /// reorganized. A minimum of one acts as two.
    pub min_reorganize_runs: NonZeroUsize,
    /// Rows one reorganize step rewrites before publishing and yielding.
    pub max_decoded_input_rows_per_step: NonZeroUsize,
}

impl Default for GramIndexBuildPolicy {
    fn default() -> Self {
        Self {
            max_files_per_step: const { NonZeroUsize::new(256).unwrap() },
            max_content_bytes_per_step: GREP_BACKFILL_MAX_CONTENT_BYTES_PER_STEP,
            max_rows_per_segment: DEFAULT_MAX_ROWS_PER_SEGMENT,
            max_runs: GREP_MAX_RUNS,
            min_reorganize_runs: DEFAULT_MIN_COMPACTION_RUNS,
            max_decoded_input_rows_per_step: GREP_REORGANIZE_MAX_INPUT_ROWS_PER_STEP,
        }
    }
}

/// Result of enabling grep for one namespace.
///
/// Both settled outcomes return the durable lifecycle itself rather
/// than a sequence number, because the two phases do not have the same
/// number to give: a fresh enable publishes a backfill with a target, and an
/// already-enabled namespace may be backfilling or active.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepEnableOutcome {
    Enabled {
        state: GrepIndexStatus,
    },
    AlreadyEnabled {
        state: GrepIndexStatus,
    },
    /// The install of the enable's change was refused for the reason that
    /// the refusal records, so nothing was published.
    Refused(InstallRefusal),
}

/// Result of disabling grep for one namespace.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepDisableOutcome {
    Disabled,
    NotEnabled,
    /// The install of the disable's change was refused for the reason that
    /// the refusal records, so nothing was published.
    Refused(InstallRefusal),
}

/// Outcome of one bounded build or backfill step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepBuildOutcome {
    NotEnabled,
    UpToDate {
        built_through_seq: CommitSeq,
    },
    /// The step indexed a range of the namespace's files or commits, and its
    /// change to grep's entry is pending or published.
    Indexed {
        built_through_seq: CommitSeq,
        /// Revisions whose content value the step read and tokenized.
        indexed_revisions: u64,
        /// Revisions whose content value the step didn't tokenize, because
        /// the value is ineligible or the index has already examined it.
        skipped_revisions: u64,
        segments_written: u64,
    },
    BackfillRestarted {
        captured_seq: CommitSeq,
    },
    /// The install of the step's change was refused, such as when grep's
    /// entry changed before the step's publication, so the step's change and
    /// every change pending before it weren't published. The refusal
    /// records the reason.
    Refused(InstallRefusal),
}

/// Outcome of one bounded reorganize step.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepReorganizeOutcome {
    NotEnabled,
    /// No reorganization is in progress or due. `runs` is the entry's run
    /// count.
    NotNeeded {
        runs: usize,
    },
    /// The step wrote one bounded unit of the reorganization's output, and
    /// its change to grep's entry is pending or published.
    UnitWritten {
        combined_rows: u64,
        segments_written: u64,
        completed: bool,
    },
    /// The step dropped a reorganization into the base level, either
    /// because a commit since its filters' sequence brought back a value that
    /// it drops, or because the retention floor passed that sequence. The
    /// next step starts a new reorganization.
    Abandoned,
    /// The install of the step's change was refused, such as when grep's
    /// entry changed before the step's publication, so the step's change and
    /// every change pending before it weren't published. The refusal
    /// records the reason.
    Refused(InstallRefusal),
}

/// Bounded writer of grep's index.
///
/// The worker writes grep segments into one store, and it publishes grep's
/// entry in the namespace's manifests through the writable
/// [`Namespace`](loonfs::Namespace) that its caller passes to
/// [`Self::enable`], [`Self::disable`] and [`Self::steps`], so the entry is
/// published as the namespace's writer session, which claimed the namespace
/// at its open. A run of steps loads the manifest
/// that its change builds on from the session's position, so the change and
/// its publication start from the same manifest. A process other than the
/// namespace's writer builds the index through a read-only handle with
/// [`Self::build`] instead, and the writer installs the result. The worker reads namespace
/// state otherwise, grep's entry for [`Self::entry`] and [`Self::index_due`]
/// included, through a read-only `LoonFs`, so a read of the index opens no
/// writer session. Scheduling is external to this type. A build or reorganize step that finds work waits for a permit
/// of the worker's [`GrepStepBudget`] before it reads file content or index
/// segments.
#[derive(Clone)]
pub struct GrepWorker<S> {
    store: S,
    reader: LoonFs<ReadOnly>,
    step_budget: GrepStepBudget,
    /// The index blocks that build and reorganize steps read, which keeps
    /// the `texts` blocks that later build steps look up again, and the value
    /// table blocks that the steps of one reorganization read again, within
    /// a bounded size. Clones of a worker share it.
    blocks: Arc<GrepBlockCache>,
    /// How the worker's publications ended. Clones of a worker share it.
    publications: Arc<steps::PublicationCounts>,
}

/// The runtime handles have no debug representation (they are clones of a
/// shared runtime, not state), so a worker prints what identifies its work.
impl<S: std::fmt::Debug> std::fmt::Debug for GrepWorker<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GrepWorker")
            .field("store", &self.store)
            .finish_non_exhaustive()
    }
}

impl<S: ObjectStore + Clone> GrepWorker<S> {
    /// Creates a worker that writes grep segments into `store` and reads
    /// through `reader`. Its steps share `step_budget` with every other worker
    /// given a clone of it.
    pub fn new(store: S, reader: LoonFs<ReadOnly>, step_budget: GrepStepBudget) -> Self {
        Self {
            store,
            reader,
            step_budget,
            blocks: Arc::new(GrepBlockCache::new(DecodedBlockCacheConfig::new(
                GREP_WORKER_BLOCK_CACHE_DECODED_BYTES,
            ))),
            publications: Arc::default(),
        }
    }

    /// The budget this worker's build and reorganize steps draw from.
    pub fn step_budget(&self) -> &GrepStepBudget {
        &self.step_budget
    }

    /// The counters and retained bytes of the block cache that this worker's
    /// steps and its clones' steps read index segments through.
    pub fn block_cache_stats(&self) -> DecodedBlockCacheStats {
        self.blocks.stats()
    }

    /// Reports how the publications of grep's entry by this worker and its
    /// clones ended.
    pub fn publication_stats(&self) -> GrepPublicationStats {
        self.publications.stats()
    }

    /// This worker's filesystem reads for one namespace.
    pub(crate) fn reads(&self, namespace_id: &NamespaceId) -> NamespaceReads {
        NamespaceReads::new(self.reader.clone(), namespace_id)
    }

    /// Starts a run of steps over `namespace`'s namespace whose changes are
    /// published through `namespace`, the namespace's writer session, once
    /// `publish_interval_ms` has passed since the change began, and when the
    /// caller calls [`GrepSteps::publish`].
    pub fn steps(
        &self,
        namespace: &Namespace<Writable>,
        publish_interval_ms: u64,
    ) -> GrepSteps<'_, S> {
        GrepSteps::new(self, namespace, publish_interval_ms)
    }

    /// Runs one step of the namespace's grep index as a builder, a process
    /// other than the namespace's writer, and returns the step's change as
    /// an extension's build result, or `None` when the step changed nothing,
    /// such as when the index isn't enabled or is up to date.
    ///
    /// The step is the step that [`GrepSteps::step`] runs, planned from the
    /// current manifest of `namespace_id` that the worker's read-only
    /// runtime loads, which also serves every other read of the step. It
    /// writes its segments to the worker's store and publishes nothing, so
    /// it claims nothing and opens no writer session. The caller writes the
    /// result to the store with
    /// [`Namespace::put_build`](loonfs::Namespace::put_build), and the
    /// namespace's writer installs it with
    /// [`Namespace::install`](loonfs::Namespace::install), which refuses it
    /// when grep's entry changed since the manifest that the step read.
    pub async fn build(
        &self,
        namespace_id: &NamespaceId,
        policy: GramIndexBuildPolicy,
    ) -> Result<Option<Build>> {
        let mut steps = GrepSteps::builder(self, &self.reader.namespace(namespace_id));
        steps.step(policy).await?;
        Ok(steps.into_build())
    }

    /// Loads the namespace's current manifest through the read-only handle,
    /// for a read of grep's entry that opens no writer session. A run of
    /// steps loads the basis of its change from the writer session's
    /// position instead (see [`GrepSteps`]).
    async fn load_basis(&self, namespace_id: &NamespaceId) -> Result<ExtensionBasis> {
        Ok(self
            .reader
            .namespace(namespace_id)
            .load_extension_basis()
            .await?)
    }

    /// Enables grep by publishing a backfilling entry at the namespace's
    /// head, through `namespace`, the namespace's writer session. Enabling an
    /// enabled index changes nothing.
    ///
    /// If grep's entry is invalid, enabling returns
    /// [`GrepError::IndexCorrupt`], whose message says to disable grep first
    /// (see [`Self::disable`]). If the entry has another version, enabling
    /// returns [`GrepError::UnsupportedVersion`].
    pub async fn enable(&self, namespace: &Namespace<Writable>) -> Result<GrepEnableOutcome> {
        let mut steps = self.steps(namespace, 0);
        let pending = steps.pending().await?;
        if let Some(entry) = pending.enabled_entry() {
            return Ok(GrepEnableOutcome::AlreadyEnabled {
                state: entry.status().clone(),
            });
        }
        let captured_seq = steps.start_backfill().await?;
        Ok(match steps.publish().await? {
            GrepPublishOutcome::Refused(refusal) => GrepEnableOutcome::Refused(refusal),
            GrepPublishOutcome::Published | GrepPublishOutcome::NothingPending => {
                GrepEnableOutcome::Enabled {
                    state: backfill_status(captured_seq),
                }
            }
        })
    }

    /// Disables grep by publishing an entry that lists no segments, through
    /// `namespace`, the namespace's writer session. The
    /// segments become garbage-collection candidates and are never deleted
    /// synchronously.
    ///
    /// An invalid entry of this build's version (one that doesn't decode or
    /// fails validation) is replaced the same way, so grep can be enabled
    /// again. If the entry has another version, disabling returns
    /// [`GrepError::UnsupportedVersion`] and leaves the entry in place, so a
    /// build never discards an index that it can't read.
    pub async fn disable(&self, namespace: &Namespace<Writable>) -> Result<GrepDisableOutcome> {
        let mut steps = self.steps(namespace, 0);
        let pending = steps.pending_for_disable().await?;
        if pending.enabled_entry().is_some() {
            pending.set_entry(GrepEntry::disabled());
        }
        // Nothing is pending when grep is disabled or was never enabled.
        Ok(match steps.publish().await? {
            GrepPublishOutcome::Refused(refusal) => GrepDisableOutcome::Refused(refusal),
            GrepPublishOutcome::Published => GrepDisableOutcome::Disabled,
            GrepPublishOutcome::NothingPending => GrepDisableOutcome::NotEnabled,
        })
    }

    /// Reads this namespace's grep lifecycle from its current manifest, or
    /// `Disabled` when grep was never enabled.
    pub async fn lifecycle(&self, namespace_id: &NamespaceId) -> Result<GrepIndexStatus> {
        Ok(self
            .entry(namespace_id)
            .await?
            .map_or(GrepIndexStatus::Disabled {}, |entry| entry.status().clone()))
    }

    /// Returns whether the namespace's grep index has work that a run of
    /// steps under `policy` would do: the work that [`GrepSteps::step`] finds
    /// from the same entry, which is a reorganization, a backfill, or an
    /// incremental build step that plans a unit from the change feed. The
    /// check reads grep's entry through the read-only handle, and the change
    /// feed for an active entry, as the steps' own plan does (a backfilling
    /// entry is due without a listing), and writes nothing, so a host can
    /// claim a namespace for its index only when the index has work.
    pub async fn index_due(
        &self,
        namespace_id: &NamespaceId,
        policy: GramIndexBuildPolicy,
    ) -> Result<bool> {
        let basis = self.load_basis(namespace_id).await?;
        let pending = steps::PendingEntry::new(basis)?;
        let Some(entry) = pending.enabled_entry() else {
            return Ok(false);
        };
        if reorganize_due(entry, policy) {
            return Ok(true);
        }
        match build::find_build_work(&self.reads(namespace_id), entry, policy).await {
            Ok(planned) => Ok(planned.is_some()),
            // A cursor below the retention floor restarts the backfill.
            Err(error) if below_retention_floor(&error) => Ok(true),
            Err(error) => Err(error),
        }
    }

    /// Reads grep's entry from the namespace's current manifest through the
    /// read-only handle, or `None` when grep was never enabled. An entry that
    /// doesn't decode returns [`GrepError::IndexCorrupt`].
    pub async fn entry(&self, namespace_id: &NamespaceId) -> Result<Option<GrepEntry>> {
        let basis = self.load_basis(namespace_id).await?;
        Ok(steps::PendingEntry::new(basis)?.published().cloned())
    }

    /// Returns the grep index's state and maintenance progress.
    pub async fn get_grep_index(&self, namespace_id: &NamespaceId) -> Result<GrepIndex> {
        let entry = self.entry(namespace_id).await?;
        Ok(GrepIndex {
            namespace_id: namespace_id.clone(),
            status: entry
                .as_ref()
                .map_or(loonfs_types::GrepIndexStatus::Disabled, |entry| {
                    loonfs_types::GrepIndexStatus::from(entry.status())
                }),
            reorganize_pending: entry.is_some_and(|entry| entry.reorganization().is_some()),
        })
    }
}

impl<S: ObjectStore + Clone> GrepSteps<'_, S> {
    /// Makes the pending entry a backfill of the files at the namespace's
    /// head, from the first file, and returns the head's sequence.
    ///
    /// The backfill keeps the entry's segments and reorganization, because
    /// the index's postings refer to content values, which stay valid, and
    /// the backfill skips each value that the segments' `texts` rows record.
    /// So a rebootstrap, and a fork's restart of a backfill that it
    /// inherited, cost a `texts` lookup for each value that the index has.
    ///
    /// The head is at or above the retention floor when it's read, so the
    /// backfill's first step can read the files at its sequence.
    async fn start_backfill(&mut self) -> Result<CommitSeq> {
        let captured_seq = self.worker.reads(&self.namespace_id).head().await?.head_seq;
        let pending = self.pending().await?;
        let (reorganize, runs) = pending.entry.as_ref().map_or_else(
            || (None, Vec::new()),
            |entry| (entry.reorganization().cloned(), entry.runs().to_vec()),
        );
        pending.set_entry(
            GrepEntry::new(backfill_status(captured_seq), reorganize, runs)
                .expect("a backfill should keep a valid entry's segments"),
        );
        Ok(captured_seq)
    }
}

/// The status of a backfill of the files at `captured_seq`, from the first
/// file.
fn backfill_status(captured_seq: CommitSeq) -> GrepIndexStatus {
    GrepIndexStatus::Backfilling {
        captured_seq,
        cursor_inode_id: None,
    }
}

/// The error that means "the state this projection was built from is
/// gone": the backfill's sequence or the change feed's cursor fell below the
/// retention floor. Every other failure is a failure.
fn below_retention_floor(error: &GrepError) -> bool {
    matches!(
        error,
        GrepError::Runtime(loonfs::Error::Core(CoreError::BelowRetentionFloor { .. }))
    )
}
