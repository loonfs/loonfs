//! The settings of a runtime: its read limits, read policy, publication
//! policy, and inline content policy.

use crate::trace::TraceMode;
use crate::RetentionWindow;
use loonfs_core::limits::{
    DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES, DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
    MAX_TAIL_COMMIT_AGE_MS, READ_REVALIDATION_BOUND_MS,
};
use loonfs_types::config::ConfigFieldError;
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU64, NonZeroUsize};

/// Default minimum interval, in milliseconds, between checks for a successor
/// to a cached manifest.
const DEFAULT_MANIFEST_REVALIDATION_INTERVAL_MS: u64 = 1000;
/// Default maximum staleness, in milliseconds, of an eventual read: how old the
/// reader's last confirmation of the head can be for the read to start from
/// that head without a request to confirm it.
const DEFAULT_MAX_STALENESS_MS: u64 = 1000;
/// Default largest file content that one buffered read returns.
///
/// With the default of
/// [`DEFAULT_MAX_CONCURRENT_READS`](crate::DEFAULT_MAX_CONCURRENT_READS) reads
/// at once, the buffered reads under one budget keep at most 16 GiB (64 reads
/// of 256 MiB).
pub const DEFAULT_MAX_READ_CONTENT_BYTES: u64 = 256 * 1024 * 1024;
/// Default minimum interval, in milliseconds, between publication starts
/// for one namespace (see [`crate::publisher`]). A request to an idle
/// namespace publishes immediately; the interval only paces requests that
/// queued behind a publish, so concurrent submissions amortize into fewer,
/// larger WAL objects. Zero
/// keeps only the batching that in-flight publications force.
const DEFAULT_MIN_PUBLISH_INTERVAL_MS: u64 = 15;
/// Default of [`RuntimeConfig::fold_age_ms`], in milliseconds (15 minutes).
pub const DEFAULT_FOLD_AGE_MS: NonZeroU64 = NonZeroU64::new(15 * 60 * 1_000).unwrap();
const _: () = assert!(DEFAULT_FOLD_AGE_MS.get() < MAX_TAIL_COMMIT_AGE_MS);

/// The admission limits one writable runtime applies to each namespace's
/// publication requests, and how long a commit waits at the write stop.
///
/// Every admitted caller counts, including duplicate commits and namespace
/// deletes. Counts and bytes remain charged until the work settles, even if
/// the caller disconnects. Reaching either admission limit returns
/// `commit_queue_full`. The totals across namespaces, and across the runtimes
/// that share an execution budget, are limits of the
/// [`ExecutionBudget`](crate::ExecutionBudget).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PublicationPolicy {
    /// Maximum admitted requests for one namespace. Defaults to 1,024.
    pub max_requests_per_namespace: NonZeroUsize,
    /// Approximate retained request bytes for one namespace. A merge isn't
    /// held to it, because the execution budget's merge allowance bounds a
    /// merge. Defaults to 8 MiB.
    pub max_estimated_bytes_per_namespace: NonZeroUsize,
    /// How long a new commit at the write stop waits in the queue for the
    /// session's fold, measured from when it entered the queue, before it
    /// returns `maintenance_required`. Defaults to 30,000 ms. See
    /// `docs/specs/api.md`, section 5.2.
    ///
    /// Not a key of the serde form: a host sets it from its own request
    /// deadline, so a commit that waits for the whole wait returns
    /// `maintenance_required` before the request's deadline passes.
    #[serde(skip)]
    pub write_stop_wait_budget_ms: u64,
}

impl Default for PublicationPolicy {
    fn default() -> Self {
        Self {
            max_requests_per_namespace: const { NonZeroUsize::new(1024).unwrap() },
            max_estimated_bytes_per_namespace: const { NonZeroUsize::new(8 * 1024 * 1024).unwrap() },
            write_stop_wait_budget_ms: 30_000,
        }
    }
}

/// Writer policy for content stored in WAL objects.
///
/// A commit's inline values and appended bytes always travel in its WAL
/// object, and so do the bytes of each copy or restore of a file of at most
/// the inline threshold whose bytes are in no object. They count toward the
/// WAL object budget and the inline tail limit. The publisher stops adding
/// commits to a WAL object once their inline bytes reach the budget, and it
/// charges each copy or restore the threshold before planning, so a commit
/// whose inline bytes pass the budget publishes in a WAL object of its own.
/// A commit whose inline and appended bytes total more than
/// `MAX_WAL_OBJECT_INLINE_CONTENT_BYTES` (4 MiB) is refused with
/// `invalid_request`, and one whose copies take it past that limit is
/// refused with `commit_too_large`. See `docs/specs/api.md`, section 5.2.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InlineContentPolicy {
    /// Largest content prepared inline, the largest copy or restore whose
    /// bytes a commit includes, and the most of a chain's bytes that a fold
    /// keeps in the chain's layout row before it writes them to an object;
    /// defaults to 64 KiB. With a threshold of 0, LoonFS uploads every
    /// nonempty file, appended bytes stay in the WAL until a fold, and a fold
    /// writes every chain's new bytes to an object.
    pub inline_content_threshold_bytes: usize,
    /// Inline bytes at which the publisher stops adding commits to a batch's
    /// WAL object; defaults to 1 MiB.
    pub inline_content_wal_object_budget_bytes: usize,
    /// The inline content bytes of an unfolded WAL tail at which the commit
    /// engine stops new commits, as it does at the write stop in unfolded
    /// WAL bytes or WAL objects. A fold is due once the tail has a quarter of
    /// the limit (see
    /// [`fold_at_inline_bytes`](loonfs_core::limits::fold_at_inline_bytes)).
    /// Defaults to [`DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES`], 32 MiB, and can't be
    /// smaller than the inline bytes of one WAL object, 4 MiB.
    pub inline_content_tail_limit_bytes: usize,
}

impl Default for InlineContentPolicy {
    fn default() -> Self {
        Self {
            inline_content_threshold_bytes: DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
            inline_content_wal_object_budget_bytes: 1024 * 1024,
            inline_content_tail_limit_bytes: DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES,
        }
    }
}

impl InlineContentPolicy {
    fn validate(&self) -> std::result::Result<(), ConfigFieldError> {
        use loonfs_types::format::wal::{
            MAX_WAL_INLINE_CONTENT_BYTES, MAX_WAL_OBJECT_INLINE_CONTENT_BYTES,
        };
        if self.inline_content_threshold_bytes > MAX_WAL_INLINE_CONTENT_BYTES {
            return Err(ConfigFieldError::Invalid {
                field: "inline_content.inline_content_threshold_bytes",
                reason: format!("must not exceed {MAX_WAL_INLINE_CONTENT_BYTES}"),
            });
        }
        if self.inline_content_wal_object_budget_bytes == 0
            || self.inline_content_wal_object_budget_bytes > MAX_WAL_OBJECT_INLINE_CONTENT_BYTES
        {
            return Err(ConfigFieldError::Invalid {
                field: "inline_content.inline_content_wal_object_budget_bytes",
                reason: format!("must be between 1 and {MAX_WAL_OBJECT_INLINE_CONTENT_BYTES}"),
            });
        }
        if self.inline_content_tail_limit_bytes < MAX_WAL_OBJECT_INLINE_CONTENT_BYTES {
            return Err(ConfigFieldError::Invalid {
                field: "inline_content.inline_content_tail_limit_bytes",
                reason: format!(
                    "must be at least {MAX_WAL_OBJECT_INLINE_CONTENT_BYTES}, the inline bytes of one WAL object"
                ),
            });
        }
        Ok(())
    }
}

/// The settings of a runtime.
///
/// A host sets them with [`LoonFsBuilder::config`](crate::LoonFsBuilder::config),
/// and sets the runtime's components (the store, the caches, the clocks, the
/// execution budget, and the metrics recorders) with the builder's other
/// methods. A read-only runtime reads the read settings and ignores the
/// publication, inline content, fold, and `writer_builds` settings.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RuntimeConfig {
    /// Largest file content that the buffered read APIs return for one
    /// call, checked against resolved metadata before any content fetch.
    /// An over-limit read fails with `content_too_large`. Defaults to
    /// [`DEFAULT_MAX_READ_CONTENT_BYTES`], 256 MiB. A caller that reads larger
    /// files through these APIs raises it, and a server sets it to its
    /// download limit.
    pub max_read_content_bytes: u64,
    /// Minimum interval, in milliseconds, between checks for a successor to
    /// the manifest of a cached head. Defaults to 1000, and zero checks on
    /// every read. A value above
    /// [`READ_REVALIDATION_BOUND_MS`](crate::READ_REVALIDATION_BOUND_MS)
    /// fails the build with [`Error::Config`](crate::Error::Config).
    pub manifest_revalidation_interval_ms: u64,
    /// Maximum staleness, in milliseconds, of an `eventual` read (see
    /// [`Consistency::Eventual`](crate::Consistency::Eventual)), the
    /// consistency of every read that doesn't ask for `strong`.
    ///
    /// An eventual read reads at the head that the runtime confirmed last
    /// (the position of the namespace's writer session, or else the cached
    /// head), without a request, while that confirmation is younger than the
    /// maximum staleness. Defaults to 1000, and zero confirms the head on
    /// every read. A value above
    /// [`READ_REVALIDATION_BOUND_MS`](crate::READ_REVALIDATION_BOUND_MS)
    /// fails the build with [`Error::Config`](crate::Error::Config).
    pub max_staleness_ms: u64,
    /// Mode label of the runtime's trace spans. Defaults to
    /// [`TraceMode::Embedded`].
    pub trace_mode: TraceMode,
    /// Minimum interval, in milliseconds, between publication starts for one
    /// namespace.
    ///
    /// A request to an idle namespace publishes immediately. The interval
    /// paces the requests that queued behind a publish, so concurrent
    /// publishes share fewer, larger WAL objects, and each caller still
    /// waits for its own durable result. Defaults to 15 ms, and zero keeps
    /// only the batching that publications in flight cause.
    pub min_publish_interval_ms: u64,
    /// Admission limits and write-stop wait that a writable runtime applies
    /// to each namespace's publication requests.
    ///
    /// The totals across namespaces, and the publications running at once,
    /// are limits of the [`ExecutionBudget`](crate::ExecutionBudget).
    pub publication: PublicationPolicy,
    /// Inline preparation, WAL object, fold, and tail limits of a writable
    /// runtime's commits.
    pub inline_content: InlineContentPolicy,
    /// The fold age, in milliseconds: how old the oldest unfolded commit of
    /// a WAL tail can be before a fold of the tail is due, whatever the
    /// tail's size.
    ///
    /// Defaults to [`DEFAULT_FOLD_AGE_MS`], 15 minutes. A value at or above
    /// [`MAX_TAIL_COMMIT_AGE_MS`](crate::MAX_TAIL_COMMIT_AGE_MS) fails the
    /// build with [`Error::Config`](crate::Error::Config).
    /// The age is measured on the runtime's wall clock from the oldest
    /// commit's `committed_at_ms`. A writer session checks it after each of
    /// its publications, so a session that goes quiet keeps its tail until a
    /// maintenance call checks it. [`Maintenance`](crate::Maintenance)
    /// checks it in the writer session's position when the session has one,
    /// and otherwise in the tail that it loads from the store. A host that
    /// runs steps for its sessions reads when a tail reaches the age, on the
    /// wall clock, from
    /// [`MetadataMaintenanceOutcome::DueAt`](crate::MetadataMaintenanceOutcome::DueAt).
    pub fold_age_ms: NonZeroU64,
    /// Whether the runtime's writer sessions build their namespaces'
    /// compaction output and index segments. Defaults to `true`.
    ///
    /// With `false`, a session starts no compaction unit after its folds,
    /// [`Namespace::maintain_metadata`](crate::Namespace::maintain_metadata)
    /// folds when a fold is due and builds nothing, and a host that builds
    /// index segments for its sessions, such as the scheduler of
    /// `loonfs-http`, builds none (it reads the setting with
    /// [`LoonFs::writer_builds`](crate::LoonFs::writer_builds)). Builders,
    /// processes other than the writer, then build with
    /// [`Namespace::build_compaction_unit`](crate::Namespace::build_compaction_unit),
    /// and the writer installs their results with
    /// [`Namespace::install`](crate::Namespace::install). If no builder
    /// runs, runs accumulate until a fold's manifest passes the manifest size
    /// limit, and then folds fail and commits stop at the write stop.
    pub writer_builds: bool,
    /// Retention window, in milliseconds, that the runtime records in the
    /// first manifest of each namespace that it creates without a window in
    /// the request. Defaults to `None`, so such a namespace has no window. A
    /// fork copies its source's window instead. The capability document
    /// advertises the window as `namespace.default_retention_window_ms`.
    pub default_retention_window_ms: Option<RetentionWindow>,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            max_read_content_bytes: DEFAULT_MAX_READ_CONTENT_BYTES,
            manifest_revalidation_interval_ms: DEFAULT_MANIFEST_REVALIDATION_INTERVAL_MS,
            max_staleness_ms: DEFAULT_MAX_STALENESS_MS,
            trace_mode: TraceMode::Embedded,
            min_publish_interval_ms: DEFAULT_MIN_PUBLISH_INTERVAL_MS,
            publication: PublicationPolicy::default(),
            inline_content: InlineContentPolicy::default(),
            fold_age_ms: DEFAULT_FOLD_AGE_MS,
            writer_builds: true,
            default_retention_window_ms: None,
        }
    }
}

impl RuntimeConfig {
    /// Checks the settings against the limits of the runtime, and returns an
    /// error that identifies the first setting outside them by its path in
    /// this struct (such as `inline_content.inline_content_tail_limit_bytes`).
    /// The error's reason completes a sentence whose subject is the setting,
    /// such as "must be greater than zero".
    pub fn validate(&self) -> std::result::Result<(), ConfigFieldError> {
        // An eventual read checks a view whose manifest check is as old as
        // the revalidation bound, whatever the setting, so a longer interval or
        // maximum staleness would promise something that the runtime doesn't
        // do.
        for (field, interval_ms) in [
            (
                "manifest_revalidation_interval_ms",
                self.manifest_revalidation_interval_ms,
            ),
            ("max_staleness_ms", self.max_staleness_ms),
        ] {
            if interval_ms > READ_REVALIDATION_BOUND_MS {
                return Err(ConfigFieldError::Invalid {
                    field,
                    reason: format!(
                        "must not exceed {READ_REVALIDATION_BOUND_MS}, the revalidation bound"
                    ),
                });
            }
        }
        // A fork or a merge claims the namespace to fold its tail once a commit
        // in the tail is older than the bound, so the fold age has to be below
        // that age. Otherwise a live writer's own folds would always come
        // after that claim.
        if self.fold_age_ms.get() >= MAX_TAIL_COMMIT_AGE_MS {
            return Err(ConfigFieldError::Invalid {
                field: "fold_age_ms",
                reason: format!(
                    "must be less than {MAX_TAIL_COMMIT_AGE_MS}, the maximum age of a commit in \
                     a WAL tail"
                ),
            });
        }
        self.inline_content.validate()
    }
}
