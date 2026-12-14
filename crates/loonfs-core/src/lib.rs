//! Core LoonFS namespace operations.
//!
//! Most callers should use the higher-level `loonfs` crate. Use
//! [`NamespaceEngine`] when working directly with the metadata protocol.
//!
//! Caching, batching, background work, and process lifecycle don't belong
//! here: core never spawns a task, and the `loonfs` runtime adds them.
//!
//! # Example
//!
//! A [`NamespaceStore`] contains one namespace's object store with the caches,
//! clocks, content and upload write permits, and run policy its operations
//! use. Commits
//! are published as candidate batches through
//! [`publish::NamespaceCommitEngine`]; day-to-day reads and writes should go
//! through the `loonfs` crate's `LoonFs` runtime and `Namespace` handles,
//! which wrap this crate with caching and batching.
//!
//! ```no_run
//! use loonfs_core::cache::{
//!     CacheScope, HeadAndWalTailCache, MetadataSegmentCache, ObjectCache, ObjectStoreScope,
//!     SharedHeadsAndWalTails, SharedObjects,
//! };
//! use loonfs_core::limits::{
//!     DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES, DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
//! };
//! use loonfs_core::publish::{
//!     CommitCandidate, CommitIntent, FilesystemOperation, NamespaceCommitEngine,
//! };
//! use loonfs_core::time::SystemWallClock;
//! use loonfs_core::{
//!     CreateNamespaceOptions, MetadataRunPolicy, NamespaceEngine, NamespaceStore, Permits,
//!     WritePermits,
//! };
//! use loonfs_objectstore::local_fs_store::LocalFsStore;
//! use loonfs_types::StdMonotonicTimer;
//! use loonfs_types::{AbsolutePath, ActorId, CommitId, NamespaceId, WriterId};
//! use std::num::NonZeroUsize;
//! use std::sync::Arc;
//!
//! let store = LocalFsStore::new(std::env::temp_dir())
//!     .expect("a temporary-directory-backed store should initialize");
//! let namespace = NamespaceStore::new(
//!     Arc::new(store),
//!     NamespaceId::parse("docs").expect("valid namespace id"),
//!     Arc::new(MetadataSegmentCache::unshared(64 * 1024 * 1024)),
//!     Arc::new(HeadAndWalTailCache::new(
//!         Arc::new(SharedHeadsAndWalTails::new(1024 * 1024, 64 * 1024 * 1024)),
//!         CacheScope::new(0),
//!     )),
//!     Arc::new(ObjectCache::new(
//!         Arc::new(SharedObjects::new(64 * 1024 * 1024, 1024 * 1024)),
//!         ObjectStoreScope::new(0),
//!     )),
//!     Arc::new(SystemWallClock),
//!     Arc::new(StdMonotonicTimer::default()),
//!     Arc::new(WritePermits::new(
//!         Permits::new(NonZeroUsize::new(32).expect("a nonzero limit"), None),
//!         Permits::new(NonZeroUsize::new(32).expect("a nonzero limit"), None),
//!     )),
//!     MetadataRunPolicy::default(),
//!     DEFAULT_INLINE_CONTENT_TAIL_LIMIT_BYTES,
//!     DEFAULT_INLINE_CONTENT_THRESHOLD_BYTES,
//! );
//!
//! let writer_id = WriterId::parse("example-writer").expect("valid writer id");
//! let engine = NamespaceEngine::writer(namespace.clone(), writer_id.clone());
//! let actor_id = ActorId::parse("example-actor").expect("valid actor id");
//! let _ = engine.bootstrap_namespace(&actor_id, &CreateNamespaceOptions::default());
//!
//! let clock = namespace.start_clock();
//! let mut publisher = NamespaceCommitEngine::new(namespace, writer_id);
//! let lane = publisher.publication_lane();
//! let _ = async move {
//!     // A new session claims its namespace first, in its publication lane.
//!     publisher.claim(&lane.lock().await).await?;
//!     let published = publisher
//!         .publish_batch(
//!             vec![CommitCandidate::new(CommitIntent::single(
//!                 CommitId::generate(),
//!                 ActorId::parse("example-service").expect("a static actor ID should parse"),
//!                 None,
//!                 FilesystemOperation::CreateDirectory {
//!                     path: AbsolutePath::parse("/plans")
//!                         .expect("a static absolute path should parse"),
//!                     parents: false,
//!                 },
//!             ))],
//!             &clock,
//!         )
//!         .await;
//!     Ok::<_, loonfs_core::CoreError>(published)
//! };
//! ```

pub(crate) mod authorize;
mod binding_version;
mod block_cache;
mod bloom_filter;
mod changes;
mod compaction;
mod control_object;
mod control_update;
mod diff;
mod engine;
mod error;
mod gc;
mod heap_bytes;
mod in_flight;
mod install;
mod manifest;
mod merge;
mod namespace;
mod object_cache;
mod permits;
mod phase;
mod pool_store;
mod recency;
mod segment;
mod shared_check;
mod snapshot;
mod storage;
mod upload;
mod wal;

/// Commit planning, validation, and publication. Consumed by the `loonfs`
/// publisher and by this crate's commit-validation integration tests.
pub mod commit;
/// Content staging and preparation-token creation used by the `loonfs` write
/// path and server integration code.
pub mod content;
/// Protocol and resource ceilings.
///
/// Consumed by `loonfs` (re-exported to the server for request validation)
/// and by layout tests.
pub mod limits;
/// Durable metadata state and row codecs. This module is public so
/// integration tests can compare projected state with the reference model.
pub mod metadata;
/// Path parsing and current-state resolution. Consumed by `loonfs`'s write
/// path (`parse_mutation_path`).
pub mod path;
/// Test doubles for the public core APIs, available through the
/// `test-support` feature.
///
/// They remain in this crate because `loonfs-test-support` is a development
/// dependency and cannot depend on these types without creating a dependency
/// cycle.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
/// Durable timestamps and monotonic publication budgets.
pub mod time;

/// Cache types used by runtime read paths. The `loonfs` metadata cache owns
/// the shared stores and their statistics; each runtime reads through its own
/// scoped views of them.
pub mod cache {
    pub use crate::block_cache::{
        CacheScope, DecodedBlock, DecodedBlockCache, DecodedBlockCacheConfig,
        DecodedBlockCacheStats, DecodedBlockKey, Insertion, ObjectStoreScope,
    };
    pub use crate::gc::{CompletedUploadSessionCache, SharedCompletedUploadSessions};
    pub use crate::heap_bytes::{
        arc_bytes, data_block_heap_bytes, filter_block_heap_bytes, index_block_heap_bytes,
        HeapBytes,
    };
    pub use crate::namespace::head_cache::{
        CachedHead, HeadAndWalTailCache, HeadStart, SharedHeadsAndWalTails, WalTailCacheKey,
    };
    pub use crate::object_cache::{ObjectCache, SharedObjects};
    pub use crate::recency::Recency;
    pub use crate::segment::{
        decode_stored_block, DecodedMetadataSegmentBlock, DecodedSegmentBlock, LoadedSegmentBlock,
        MemorySegmentBlocks, MetadataRunManifest, MetadataSegmentCache, MetadataSegmentCacheKey,
        SegmentBlockCache, SegmentBlockKind, SegmentBlockLoad, SegmentCacheKey, SegmentFilterStats,
        SharedSegmentBlocks,
    };
    pub use crate::shared_check::SharedCheck;
    pub use crate::wal::ProjectedWalTail;
}

/// Namespace control objects and state, as the loaders of [`NamespaceStore`]
/// return them.
///
/// The `loonfs` read and write paths and the layout tests use this module.
pub mod control {
    pub use crate::control_object::{ControlObjectLoadError, LoadedControl};
    pub use crate::manifest::NamespaceStatistics;
    pub use crate::namespace::boundary::{KeptBoundary, LoadedBoundary};
    pub use crate::namespace::control::{ensure_namespace_live, LoadedManifest};
    pub use crate::namespace::fork::{ForkHead, ForkTarget, FreeTarget, InitializingTarget};
    pub use crate::namespace::read_anchor::{project_anchor_tail, NamespaceReadAnchor};
    pub use crate::namespace::state::NamespaceReadState;
    pub use crate::namespace::status::NamespaceStorageDiagnostics;
    #[cfg(any(test, feature = "test-support"))]
    pub use crate::namespace::status::NamespaceWalTailUsage;
    pub use crate::namespace::{
        Held, HeldManifestForm, MetadataBasis, ReadBasis, SnapshotReadBasis,
    };
}

/// Commit publication types for runtime integrations. Consumed by `loonfs`'s
/// publisher, and re-exported as `loonfs::publish` for the server's
/// filesystem handlers.
pub mod publish {
    pub use crate::commit::engine::{
        CommitCandidate, ContentPreparationError, NamespaceCommitEngine,
        NamespaceCommitEnginePublishOutcome, RecordedCommit, TailSource, WalTailReport,
        WriterSessionStatus,
    };
    pub use crate::commit::publication_lane::{LaneGuard, LaneTurn, PublicationLane};
    pub use crate::commit::publish_view::{PositionCheck, WriterPosition};
    pub use crate::commit::session_status::{
        FollowOutcome, LockedWriterSessionStatus, ReplacedPositions, SharedWriterSessionStatus,
    };
    pub use crate::commit::unit_report::{stands_without_confirmation, UnitBasis, UnitReport};
    pub use crate::commit::CommitFingerprint;
    pub use crate::namespace::writer_epoch::{AcquiredWriter, WriterAcquisition};
    pub use crate::path::write::{CommitIntent, FilesystemOperation};
    pub use crate::storage::content_admission::PreparedContent;
    pub use crate::storage::inline_content::InlineContent;
    pub use crate::wal::{is_retryable_wal_publish, settle_publish_attempt, WalPublishError};
}

// Crate-root re-exports used by `loonfs` or required by public return types.
pub use compaction::{
    refill_iterators, select_next_iterator, CompactionBuild, CompactionBuildOutcome,
    CompactionBuildReport, CompactionBuildSummary, CompactionUnitOutcome, InstallRefusal,
    InstallRefusedError, MaintenanceCancellation, SegmentBlockLoader, SegmentRowIterator,
    VerifiedCompactionBuild,
};
pub use diff::DiffPage;
pub use engine::{Administrator, RuntimeReadContext};
pub use engine::{
    NamespaceEngine, NamespaceReaderEngine, NamespaceWriterEngine, ReadOnly, Writable,
};
pub use error::{
    classify_store_failure, CoreError, ErrorCode, ErrorKind, HistoryPosition, MergeBound,
    MetadataProjectionLoadError, Result, WriterFence,
};
pub use install::{Build, InstallOutcome, InstallTurnOutcome, VerifiedBuild};
pub use loonfs_types::options::{CreateNamespaceOptions, DeleteNamespaceOptions};
pub use manifest::{
    ExtensionBasis, ExtensionBuild, FoldWalOutcome, FoldWalResponse, FoldWriteOutcome, FoldWrites,
    FoldedWalTail, ManifestLoadError, PlannedFloor, RetentionPlan, RetentionTail,
    VerifiedExtensionBuild,
};
pub use merge::{
    MergeAllowance, MergePlan, MergeRequest, MergeReservation, MergeRoute, ReplayPlan,
    MERGE_COMMITS_PAGE_BYTES,
};
pub use namespace::store::NamespaceStore;
pub use path::read::{
    CurrentFile, CurrentFileState, DirectDownloadByInodeTarget, DirectDownloadTarget, FileBytes,
    FileRevisionsPage, ObjectRange, RetainedRevisionsPage, RetainedRevisionsPageCursor,
};
pub use permits::{
    BudgetPermit, OwnedBudgetPermit, PermitCounts, PermitObserver, Permits, WritePermits,
};
pub use phase::Phase;
pub use pool_store::PoolStore;
pub use segment::{MetadataFamilyGroup, MetadataRunPolicy};
pub use snapshot::{
    ListSnapshotFilesOptions, SnapshotFile, SnapshotFilesPage, SnapshotFilesPageCursor,
    SnapshotPageCursor, SnapshotRecordPageCursor, VerifiedSnapshot,
};
pub use upload::{
    DirectMultipartUploadTarget, DirectPutUploadTarget, MultipartPartTarget, MultipartPartTargets,
    UploadSessionView,
};
// The streaming read `loonfs`'s namespace handle returns, and the chunk size it
// reads in.
pub use limits::{CONTENT_READ_CHUNK_BYTES, MAX_CURRENT_FILES_PER_STAT};
pub use storage::content_stream::{FileContentStream, StreamRange};
