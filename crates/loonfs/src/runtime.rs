//! The runtime, in a read-only or a writable mode.
//!
//! The API has two nouns. A [`LoonFs`] is the runtime. It owns the store
//! client, the caches, and the read budgets. A [`Namespace`] acts on one
//! namespace, and its methods take no namespace id.
//!
//! Both have one of two modes. [`ReadOnly`] has no writer session: it
//! reads, and it makes the changes that need no session, which are an
//! upload's steps and a snapshot's extension and deletion. [`Writable`] also
//! publishes. A `LoonFs<ReadOnly>` returns only `Namespace<ReadOnly>`
//! handles, from [`LoonFs::namespace`]; they own no writer session and cost
//! nothing to create. A `LoonFs<Writable>` also owns the writer identity, the
//! publication service, the per-namespace admission limits, and shutdown,
//! and runs its work under an execution budget it may share. It creates and
//! forks namespaces, and [`LoonFs::open_namespace`] returns a
//! `Namespace<Writable>`, which is that namespace's writer session. The host
//! owns each session: it stays open while the host keeps a handle on it.
//!
//! Maintenance is a capability of a writable runtime.
//! [`LoonFs::maintenance`] returns a [`Maintenance`] value that runs folds,
//! compaction, snapshots, retention, and garbage collection. A process that
//! only maintains builds a writable runtime and never opens a namespace.
//!
//! Build each runtime inside the Tokio runtime where it will be used. Prefer
//! the builder that takes a [`StoreConfig`](crate::StoreConfig); use
//! `builder_with_store` only when the supplied store is safe to use from
//! that Tokio runtime.

use crate::publisher::{FoldWhen, NamespaceSession, PublisherRegistry};
use crate::runtime_core::RuntimeCore;
use crate::trace::{self, operation_span, phase_span};
use crate::{
    ActorId, CapabilityDocument, CreateNamespaceOptions, DeleteNamespaceOptions,
    DeleteNamespaceResponse, Error, ExecutionBudget, ForkNamespaceOptions, InlineContentPolicy,
    Maintenance, MetadataCache, Namespace, NamespaceId, Result, SharedObjectStore, StoreConfig,
};
use loonfs_core::control::{ForkOutcome, ForkTarget};
use loonfs_core::publish::WriterPosition;
use loonfs_core::{CoreError, NamespaceWriterEngine, Phase};
use loonfs_types::{
    u64_from_usize, Context, WriterId, FEATURE_COMMIT_INLINE_CONTENT, FEATURE_MERGES,
    LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION,
};
use std::fmt;
use std::sync::Arc;
use tracing::Instrument;

mod builder;
mod namespace_list;

pub use builder::LoonFsBuilder;

/// The LoonFS runtime. Every mode reads, and only [`Writable`] publishes.
///
/// Every mode owns the store client and the read budgets, reads through a
/// [`MetadataCache`] it may share with other runtimes, and returns read-only
/// [`Namespace`] handles from [`Self::namespace`]. A
/// writable runtime also owns the writer identity, the publication service,
/// and the per-namespace admission limits, and runs its work under an
/// [`ExecutionBudget`] it may share with other runtimes. It creates and forks
/// namespaces, opens a writable handle on each namespace it writes, runs
/// maintenance through [`Self::maintenance`], and shuts down.
///
/// Build a runtime inside the Tokio runtime that will use it. Do not share a
/// provider client across unrelated runtimes; build another runtime from
/// [`StoreConfig`] instead. Clones are cheap. They share the store client and
/// the runtime's scope in its metadata cache, and, in the writable mode, the
/// publication service and the shutdown state.
#[derive(Clone)]
pub struct LoonFs<M> {
    pub(crate) core: RuntimeCore,
    pub(crate) mode: M,
}

/// The mode of a runtime or a namespace handle that reads, and builds
/// output segments that no manifest lists, without a writer session (see
/// [`Namespace::build_compaction_unit`](crate::Namespace::build_compaction_unit)).
#[derive(Debug, Clone, Copy)]
pub struct ReadOnly;

/// The mode of a runtime or a namespace handle that can also write.
#[derive(Clone)]
pub struct Writable {
    /// Publisher workers keep only a weak reference to this state, so
    /// dropping every runtime, namespace handle, and maintenance value that
    /// refers to it stops new publication work.
    pub(crate) writer: Arc<WriterState>,
    pub(crate) publisher: PublisherRegistry,
}

/// The writer state that a writable runtime, its sessions, and every
/// [`Maintenance`] value of the runtime share.
pub(crate) struct WriterState {
    /// The writer ID that the runtime's sessions commit as.
    pub(crate) writer_id: WriterId,
}

impl fmt::Debug for Writable {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("Writable").finish_non_exhaustive()
    }
}

/// A handle mode: [`ReadOnly`] or [`Writable`].
///
/// The trait is sealed, so these two are the only modes.
#[allow(
    private_bounds,
    reason = "the crate-private supertrait seals the trait and holds the data each mode adds"
)]
pub trait Mode: sealed::Sealed {}

impl Mode for ReadOnly {}
impl Mode for Writable {}

pub(crate) mod sealed {
    use super::{NamespaceSession, ReadOnly, Writable};
    use std::sync::Arc;

    /// The data each mode adds to a namespace handle.
    pub(crate) trait Sealed {
        /// What a namespace handle keeps for its writer session: nothing in
        /// the read-only mode.
        type Session: Clone;
    }

    impl Sealed for ReadOnly {
        type Session = ();
    }

    impl Sealed for Writable {
        type Session = Arc<NamespaceSession>;
    }
}

impl<M> LoonFs<M> {
    /// Returns the execution budget this runtime's reads, publications, folds, and
    /// compactions draw from, which other runtimes may share.
    pub fn execution_budget(&self) -> &ExecutionBudget {
        self.core.execution_budget()
    }

    /// Returns the context this runtime's handles act in: the service
    /// context, which checks no rights, or a subject's principals.
    pub fn context(&self) -> Context {
        self.core.context()
    }

    /// Clones this runtime with the context that its reads and, in the
    /// writable mode, its commits act in.
    pub fn with_context(&self, context: Context) -> Self
    where
        M: Clone,
    {
        Self {
            core: self.core.with_context(&context),
            mode: self.mode.clone(),
        }
    }

    /// Returns the actor that this runtime's namespace creations and forks,
    /// and the mutations through its namespace handles, record.
    pub fn actor(&self) -> Option<&ActorId> {
        self.core.actor()
    }

    /// Clones this runtime with the actor that its namespace creations and
    /// forks, and the mutations through its namespace handles, record.
    pub fn with_actor(&self, actor: ActorId) -> Self
    where
        M: Clone,
    {
        Self {
            core: self.core.with_actor(actor),
            mode: self.mode.clone(),
        }
    }

    /// Returns a runtime over the same store client and caches, for the same
    /// subject, that opens no writer session, so it commits nothing and
    /// publishes no manifest.
    ///
    /// It sees this runtime's cache updates at once, so a host can route its
    /// reads through it. For reads driven by a different Tokio runtime, build
    /// a separate runtime with [`LoonFsBuilder::read_only`].
    pub fn read_only(&self) -> LoonFs<ReadOnly> {
        LoonFs {
            core: self.core.clone(),
            mode: ReadOnly,
        }
    }

    /// Returns a read-only handle on one namespace, for this runtime's
    /// subject.
    ///
    /// Does no IO and cannot fail. A namespace that does not exist fails on
    /// the handle's first read.
    pub fn namespace(&self, namespace_id: &NamespaceId) -> Namespace<ReadOnly> {
        Namespace::new(self.core.clone(), namespace_id.clone())
    }

    /// Returns the metadata cache this runtime reads through, which
    /// [`Maintenance`] work fills too.
    pub fn metadata_cache(&self) -> &MetadataCache {
        self.core.metadata_cache()
    }

    /// Reads this runtime's wall clock as unix milliseconds.
    pub fn now_ms(&self) -> u64 {
        self.core.now_ms()
    }

    /// Returns this runtime's object-store client, instrumented exactly as
    /// the runtime's own traffic is.
    ///
    /// Server integrations that read LoonFS-owned objects outside the handle
    /// surface, such as the grep worker's segments, use
    /// this so their requests are measured like every other request instead
    /// of escaping instrumentation on a second, raw client.
    pub fn object_store(&self) -> SharedObjectStore {
        self.core.shared_store()
    }

    /// Returns the monotonic timer this runtime measures its deadlines and
    /// revalidation checks with, for an extension that runs beside it.
    pub fn monotonic_timer(&self) -> Arc<dyn loonfs_types::MonotonicTimer> {
        Arc::clone(self.core.timer())
    }
}

impl LoonFs<ReadOnly> {
    /// Returns the capability document for this embedded build (API spec,
    /// "Capability discovery").
    pub fn capabilities(&self) -> CapabilityDocument {
        self.core.capabilities()
    }
}

impl LoonFs<Writable> {
    /// Returns the capability document for this embedded build (API spec,
    /// "Capability discovery"), with merges and inline commit content.
    pub fn capabilities(&self) -> CapabilityDocument {
        let mut capabilities = self.core.capabilities();
        capabilities
            .features
            .insert(FEATURE_MERGES.to_owned(), true);
        capabilities
            .features
            .insert(FEATURE_COMMIT_INLINE_CONTENT.to_owned(), true);
        capabilities.limits.insert(
            LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION.to_owned(),
            u64_from_usize(self.inline_content_policy().inline_content_threshold_bytes),
        );
        capabilities
    }

    /// Returns the inline content policy that this runtime's commits use (see
    /// [`RuntimeConfig::inline_content`](crate::RuntimeConfig::inline_content)).
    pub fn inline_content_policy(&self) -> &InlineContentPolicy {
        &self.core.config().inline_content
    }

    /// Returns whether this runtime's writer sessions build their
    /// namespaces' compaction output and index segments (see
    /// [`RuntimeConfig::writer_builds`](crate::RuntimeConfig::writer_builds)).
    pub fn writer_builds(&self) -> bool {
        self.core.config().writer_builds
    }

    /// Starts a writable runtime builder that constructs its object-store
    /// client from configuration inside this runtime's ownership domain.
    ///
    /// `context` is the context that the runtime's handles act in. A host
    /// that serves many users builds the runtime in the service context and
    /// clones it with [`Self::with_context`] for each request.
    pub fn builder(store_config: StoreConfig, context: Context) -> LoonFsBuilder<Writable> {
        LoonFsBuilder::from_config(store_config, context)
    }

    /// Starts a writable runtime builder over a caller-supplied store.
    ///
    /// For callers who are sure the store is safe in this runtime's ownership
    /// domain. Do not use it to share one provider client across unrelated
    /// runtimes; build another runtime from [`StoreConfig`] instead.
    pub fn builder_with_store(
        store: SharedObjectStore,
        context: Context,
    ) -> LoonFsBuilder<Writable> {
        LoonFsBuilder::from_store(store, context)
    }

    /// Opens the writer session for `namespace_id` and returns a handle to it.
    ///
    /// A new session claims the namespace before the open returns: it
    /// publishes a manifest with the next writer epoch, writes its fence and
    /// loads its position, so another writer's session of the namespace is
    /// fenced. If a handle for this namespace is already open in this
    /// runtime, the new handle shares its session and claims nothing. The
    /// caller owns the session from here on (see [`Namespace`]). A call that
    /// publishes nothing, such as a read, needs no session (see
    /// [`Self::namespace`]).
    ///
    /// Fails with `namespace_not_found` for a namespace that has no manifest
    /// or is initializing, and with `namespace_deleted` for a deleted one.
    /// Fails with `writer_session_closed` while a [`Namespace::close`] of
    /// this namespace's session drains, or while a session that a put with
    /// an unknown outcome ended finishes its work, and with the session's
    /// `writer_fenced` while a fenced session finishes its work. Once that
    /// work ends, opening starts a new session even if clones of the old
    /// session still exist. Fails with `shutting_down` after shutdown begins.
    pub async fn open_namespace(&self, namespace_id: &NamespaceId) -> Result<Namespace<Writable>> {
        trace::in_operation(
            operation_span!(self.core, "open_namespace", namespace_id),
            async {
                let session = self.mode.publisher.open_session(namespace_id).await?;
                Ok(Namespace::open(self, session))
            },
        )
        .await
    }

    /// Waits until this runtime's writer session for `namespace_id`, if
    /// another writer has fenced it or a close is ending it, has finished its
    /// work, so that the next [`Self::open_namespace`] starts a new session
    /// instead of failing with that session's `writer_fenced` or
    /// `writer_session_closed`. Returns at once when the runtime has no such
    /// session for the namespace.
    ///
    /// The host's table of writer sessions in `loonfs-http` waits here when
    /// its open finds no held session, such as after it released a fenced
    /// one, before it opens a new session. The session's stop is already
    /// set, so the wait ends once the commits and the maintenance that the
    /// session admitted and a running fold end.
    pub async fn wait_for_ended_session(&self, namespace_id: &NamespaceId) {
        tracing::Instrument::instrument(
            self.mode.publisher.wait_for_ended_session(namespace_id),
            operation_span!(self.core, "wait_for_ended_session", namespace_id),
        )
        .await;
    }

    /// Returns the maintenance capability of this runtime that needs no
    /// writer session: diagnostics, the check of what maintenance a
    /// namespace has due, the snapshot inventory, and garbage collection.
    ///
    /// Maintenance shares this runtime's store client, caches, and execution
    /// budget. It publishes no manifest and writes no WAL object. Folds,
    /// compaction, retention, and extension entries are published by a
    /// namespace's writer session, through the methods of
    /// [`Namespace<Writable>`](crate::Namespace), so a process that
    /// maintains a namespace opens it.
    pub fn maintenance(&self) -> Maintenance {
        Maintenance::new(self.core.clone())
    }

    /// Narrows the rows one segment that this runtime's compaction units
    /// write may contain, so a namespace a test can build in seconds
    /// compacts into many segments.
    #[cfg(test)]
    pub(crate) fn narrow_segment_row_budget(&self, max_rows_per_segment: std::num::NonZeroUsize) {
        self.mode
            .publisher
            .narrow_segment_row_budget(max_rows_per_segment);
    }

    /// Closes publication admission before shutdown closes the sessions, and
    /// cancels the metadata compaction every session is running.
    ///
    /// Later mutations and opens fail with `shutting_down`. The sessions stay
    /// in the runtime, with their admitted commits, until [`Self::shutdown`]
    /// closes them. Calling this more than once has no additional effect.
    pub fn close_admission(&self) {
        self.mode.publisher.close_admission();
    }

    /// Whether [`Self::shutdown`] has begun on this runtime or any clone of
    /// it.
    ///
    /// Mutations submitted from here on fail with `shutting_down`, so a
    /// readiness probe reports "draining" from this and a load balancer can
    /// take the instance out before its in-flight work settles.
    pub fn is_shutting_down(&self) -> bool {
        self.mode.publisher.is_admission_closed()
    }

    /// Waits until the publication work this runtime has admitted, the folds
    /// that work started, and the metadata compactions those folds started
    /// have finished.
    ///
    /// Admission stays open. Work admitted during the wait may still be
    /// running when this returns. Fails if a publication, deletion, fold, or
    /// compaction on this runtime has ever panicked. The runtime contains
    /// those panics and keeps publishing.
    pub async fn drain(&self) -> Result<()> {
        trace::in_operation(
            operation_span!(self.core, "drain"),
            self.mode.publisher.drain(),
        )
        .await
    }

    /// Closes publication admission (see [`Self::close_admission`]), closes
    /// every open writer session with its fold, and then drains accepted
    /// work.
    ///
    /// The closes run at once, and each one drains the session's admitted
    /// commits and folds what is left of its tail, as [`Namespace::close`]
    /// does, so the next writer's claim finds the tail folded. The folds
    /// share the fold permits of the runtime's execution budget. A
    /// [`Namespace::close`] that runs during shutdown doesn't fail, and the
    /// second of it and shutdown's close to reach the session's fold lock
    /// folds what the first one's fold left (see [`Namespace::close`]). A
    /// close after this returns still folds what shutdown left. A caller that drops this future, such as a host whose shutdown
    /// deadline passed, drops the closes that are still running, and their
    /// sessions leave their tails unfolded, as a process that dies does.
    /// [`Self::drain`] then waits for the admitted work without a fold.
    pub async fn shutdown(&self) -> Result<()> {
        trace::in_operation(operation_span!(self.core, "shutdown"), async {
            self.close_admission();
            self.mode.publisher.close_sessions().await;
            self.mode.publisher.drain().await
        })
        .await
    }
}

impl LoonFs<Writable> {
    /// A mutating engine that commits as this runtime's writer ID.
    pub(crate) fn engine(
        &self,
        namespace_id: &NamespaceId,
    ) -> NamespaceWriterEngine<crate::SharedObjectStore> {
        self.core
            .writer_engine(&self.mode.writer.writer_id, namespace_id)
    }

    /// Creates a namespace, bootstrapping its durable state.
    ///
    /// An existing namespace is an error.
    pub async fn create_namespace(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<crate::NamespaceMetadata> {
        self.create_namespace_with_options(namespace_id, &CreateNamespaceOptions::default())
            .await
    }

    /// Creates a namespace, bootstrapping its durable state.
    ///
    /// With `options.allow_existing`, an already-existing namespace is
    /// treated as success. Without `options.retention_window_ms`, the
    /// namespace has the runtime's
    /// [`default_retention_window_ms`](crate::RuntimeConfig::default_retention_window_ms).
    /// Returns the namespace's post-operation status.
    pub async fn create_namespace_with_options(
        &self,
        namespace_id: &NamespaceId,
        options: &CreateNamespaceOptions,
    ) -> Result<crate::NamespaceMetadata> {
        let options = CreateNamespaceOptions {
            retention_window_ms: options
                .retention_window_ms
                .or(self.core.config().default_retention_window_ms),
            ..options.clone()
        };
        trace::in_operation(
            operation_span!(self.core, "create_namespace", namespace_id),
            async {
                let actor = self.core.mutation_actor()?;
                let result = self
                    .engine(namespace_id)
                    .bootstrap_namespace(actor, &options)
                    .await
                    .map_err(Error::from);
                // A create that publishes manifest 2 installs it as the
                // namespace's cached head, and a create that finds the
                // namespace active changes nothing.
                self.core.finish_namespace_mutation(namespace_id, result)
            },
        )
        .await
    }

    /// Deletes a namespace whose creation didn't finish, and returns `None`
    /// when the namespace isn't initializing, so that the caller deletes it
    /// through its writer session (see
    /// [`Namespace::delete_with_options`]).
    ///
    /// An initializing namespace has no writer, and a writer session's calls
    /// treat it as missing, so this call needs no writer session. It checks
    /// that this runtime's subject administers the namespace, reading the
    /// access and the segments of the initializing manifest, and publishes
    /// the namespace's tombstone as the next manifest. When the call that
    /// creates the namespace activates it first, this call returns `None`.
    /// `options` are those of [`Namespace::delete_with_options`].
    pub async fn delete_initializing_namespace(
        &self,
        namespace_id: &NamespaceId,
        options: &DeleteNamespaceOptions,
    ) -> Result<Option<DeleteNamespaceResponse>> {
        trace::in_operation(
            operation_span!(self.core, "delete_initializing_namespace", namespace_id),
            async {
                let store = self.core.namespace_store(namespace_id);
                let engine = self.core.reader_engine(namespace_id);
                // One read permit covers the search for the manifest and the
                // check of the subject's rights, which reads metadata at that
                // manifest. The permit goes before the tombstone is written.
                let found = {
                    let _permit = self.core.read_permit().await;
                    match store
                        .find_initializing_manifest(self.core.observation())
                        .await?
                    {
                        Some(initializing) => {
                            let administrator =
                                engine.verify_deletion_administrator(&initializing).await?;
                            Some((initializing, administrator))
                        }
                        None => None,
                    }
                };
                let Some((initializing, administrator)) = found else {
                    return Ok(None);
                };
                let deleted = engine
                    .delete_initializing(&administrator, initializing, *options)
                    .await?;
                if deleted.is_some() {
                    self.core.invalidate_namespace_read_cache(namespace_id);
                }
                Ok(deleted)
            },
        )
        .await
    }

    /// Forks `source_namespace_id` into `new_namespace_id` at its current head.
    pub async fn fork_namespace(
        &self,
        source_namespace_id: &NamespaceId,
        new_namespace_id: &NamespaceId,
    ) -> Result<crate::NamespaceMetadata> {
        self.fork_namespace_with_options(
            source_namespace_id,
            new_namespace_id,
            &ForkNamespaceOptions::default(),
        )
        .await
    }

    /// Forks `source_namespace_id` into `new_namespace_id` at the selected current head or unexpired snapshot.
    ///
    /// A fork of the current head folds the source's WAL tail into the fork's
    /// own manifest, and the source publishes nothing, unless a commit in the
    /// tail is older than
    /// [`MAX_TAIL_COMMIT_AGE_MS`](loonfs_core::limits::MAX_TAIL_COMMIT_AGE_MS)
    /// (11 hours and 45 minutes). The source is then folded first, and the
    /// fork starts from the manifest that the fold published. The fork waits
    /// for a fold permit from the runtime's execution budget whether or not
    /// the source has a tail, and it reads the source's head from the
    /// position of the source's writer session in this runtime, when there is
    /// one. A fork of a snapshot never folds and takes no fold permit.
    pub async fn fork_namespace_with_options(
        &self,
        source_namespace_id: &NamespaceId,
        new_namespace_id: &NamespaceId,
        options: &ForkNamespaceOptions,
    ) -> Result<crate::NamespaceMetadata> {
        trace::in_operation(
            operation_span!(self.core, "fork_namespace", source_namespace_id),
            async {
                let actor = self.core.mutation_actor()?;
                let administrator = self.namespace(source_namespace_id).administrator().await?;
                let administrator = &administrator;
                let target = self
                    .find_fork_target(source_namespace_id, new_namespace_id)
                    .await?;
                match options.snapshot_id.as_ref() {
                    Some(snapshot_id) => {
                        let result = self
                            .engine(source_namespace_id)
                            .fork_namespace_at_snapshot(administrator, target, actor, snapshot_id)
                            .await
                            .map_err(Error::from);
                        self.finish_fork(source_namespace_id, result).await
                    }
                    None => {
                        self.install_fork(source_namespace_id, |engine, held| {
                            let target = target.clone();
                            async move {
                                engine
                                    .fork_namespace(administrator, target, actor, held)
                                    .await
                            }
                        })
                        .await
                    }
                }
            },
        )
        .await
    }

    /// Finds `new_namespace_id` for a fork of `source_namespace_id`, and
    /// returns `namespace_exists` or `namespace_deleted` when the ID is taken
    /// (see [`NamespaceWriterEngine::find_fork_target`]). A fork finds its
    /// target with this before it reads the source, so a fork into an
    /// existing namespace writes nothing, and it passes the target to core.
    /// Core finds the target again when the target was initializing, or when
    /// a concurrent caller created the target in between and the fork's
    /// manifest 1 put fails.
    pub(crate) async fn find_fork_target(
        &self,
        source_namespace_id: &NamespaceId,
        new_namespace_id: &NamespaceId,
    ) -> Result<ForkTarget> {
        self.engine(source_namespace_id)
            .find_fork_target(new_namespace_id)
            .await
            .map_err(Error::from)
    }

    /// Installs the fork of `source_namespace_id`'s current head that `fork`
    /// makes with the source's engine, and keeps this runtime's views of the
    /// source (see [`Self::finish_fork`]).
    ///
    /// The fork folds the source's WAL tail into its own manifest, so it
    /// waits for a fold permit, and `fork` reads the source's head from the
    /// position of the source's writer session in this runtime, when there is
    /// one. When a commit in the tail that `fork` read is older than
    /// [`MAX_TAIL_COMMIT_AGE_MS`](loonfs_core::limits::MAX_TAIL_COMMIT_AGE_MS),
    /// `fork` writes nothing, and the call releases its permit, folds the
    /// source as a writer session of the source in this runtime, which
    /// claims the source when the session has no writer epoch, and runs
    /// `fork` once more. The fold covers every commit of that tail, so a
    /// second tail with such a commit returns `store_contention`. The fold
    /// runs without the fork's permit, so the two folds never hold permits
    /// at the same time.
    pub(crate) async fn install_fork<Fork>(
        &self,
        source_namespace_id: &NamespaceId,
        fork: impl Fn(NamespaceWriterEngine<SharedObjectStore>, Option<WriterPosition>) -> Fork,
    ) -> Result<crate::NamespaceMetadata>
    where
        Fork: std::future::Future<Output = loonfs_core::Result<ForkOutcome>>,
    {
        let fork_once = || async {
            let _permit = self
                .core
                .fold_permit()
                .instrument(phase_span!(
                    self.core,
                    Phase::WaitForFoldPermit,
                    source_namespace_id
                ))
                .await;
            let held = self.mode.publisher.current_position(source_namespace_id);
            fork(self.engine(source_namespace_id), held).await
        };
        let result = async {
            if let ForkOutcome::Created(created) = fork_once().await? {
                return Ok(created);
            }
            let source = self
                .mode
                .publisher
                .open_session_for_fold(source_namespace_id)
                .await?;
            source.admit()?.fold(FoldWhen::Always).await?;
            match fork_once().await? {
                ForkOutcome::Created(created) => Ok(created),
                ForkOutcome::SourceTailTooOld => Err(Error::from(CoreError::HeadMoved(format!(
                    "the WAL tail of namespace `{source_namespace_id}` still had a commit older \
                     than the max age after a fold"
                )))),
            }
        }
        .await;
        self.finish_fork(source_namespace_id, result).await
    }

    /// Moves this runtime's views of `source_namespace_id` past a fork whose
    /// result is `result`.
    async fn finish_fork(
        &self,
        source_namespace_id: &NamespaceId,
        result: Result<crate::NamespaceMetadata>,
    ) -> Result<crate::NamespaceMetadata> {
        // The fork wrote snapshot records on the source, which no view
        // tracks, and published nothing of the source. So the source's views
        // stay, as they do after a user snapshot. The runtime's view of the
        // new namespace is the active manifest that the fork published or
        // found, which the fork installed as the new namespace's cached head.
        self.core
            .finish_namespace_mutation(source_namespace_id, result)
    }
}

#[cfg(test)]
mod tests {
    use crate::{ErrorCode, LoonFs, MetadataCache, MetadataCacheStats, NamespaceId, Writable};
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_test_support::ids::namespace_id;
    use loonfs_test_support::stores::{
        request_lines, BlockingStore, KeyPredicate, OperationSelector, RecordingStore,
    };
    use std::sync::Arc;
    use tempfile::tempdir;

    /// Checks that a fork into a namespace that exists returns
    /// `namespace_exists` before it folds the source, so the source keeps its
    /// manifest and the commit in its WAL tail.
    #[tokio::test]
    async fn a_fork_into_an_existing_namespace_folds_nothing() {
        let temp_dir = tempdir().expect("tempdir");
        let runtime = LoonFs::builder_with_store(
            Arc::new(LocalFsStore::new(temp_dir.path()).expect("create local-fs store")),
            crate::Context::Service,
        )
        .writer_id(loonfs_test_support::ids::writer_id("fork-writer"))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
        let [source_id, taken_id] = ["source", "taken"].map(namespace_id);
        for id in [&source_id, &taken_id] {
            runtime
                .create_namespace(id)
                .await
                .expect("create namespace");
        }
        let source = runtime
            .open_namespace(&source_id)
            .await
            .expect("open source");
        source
            .put_file("/file.txt", b"body")
            .await
            .expect("a commit in the source's tail");
        let maintenance = runtime.maintenance();
        let manifest_and_tail = || async {
            let diagnostics = maintenance
                .diagnostics(&source_id)
                .await
                .expect("diagnostics");
            (
                diagnostics.current_manifest_no,
                diagnostics.wal_tail_objects,
            )
        };
        let before = manifest_and_tail().await;
        assert!(before.1 > 0, "the source has a WAL tail to fold");

        let error = runtime
            .fork_namespace(&source_id, &taken_id)
            .await
            .expect_err("the target exists");
        assert_eq!(error.code(), ErrorCode::NamespaceExists);
        assert_eq!(manifest_and_tail().await, before);
    }

    /// A writer runtime on a store that records every request, with a
    /// namespace `source` that has one commit in its WAL tail, and a handle
    /// that keeps the source's writer session open.
    struct SourceWithATail {
        _temp_dir: tempfile::TempDir,
        store: Arc<RecordingStore<LocalFsStore>>,
        runtime: LoonFs<Writable>,
        _source: crate::Namespace<Writable>,
    }

    /// Returns a [`SourceWithATail`] with the log cleared.
    async fn source_with_a_tail() -> SourceWithATail {
        let temp_dir = tempdir().expect("tempdir");
        let store = Arc::new(RecordingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::any(),
        ));
        let runtime = crate::test_support::writer(store.clone(), "fork-writer").await;
        let source_id = namespace_id("source");
        runtime
            .create_namespace(&source_id)
            .await
            .expect("create the source");
        let source = runtime
            .open_namespace(&source_id)
            .await
            .expect("open the source");
        source
            .put_file("/file.txt", b"body")
            .await
            .expect("a commit in the source's tail");
        store.reset();
        SourceWithATail {
            _temp_dir: temp_dir,
            store,
            runtime,
            _source: source,
        }
    }

    /// Checks the exact requests of a fork of a namespace with a WAL tail in
    /// a writer runtime whose writer session has a fresh position on the
    /// source. The source publishes nothing.
    ///
    /// - The target: the fork finds the target's newest manifest once, with
    ///   a boundary read, a listing, and a second boundary read, and finds no
    ///   namespace.
    /// - The source's head: the fork reads it from the session's position,
    ///   which sends nothing.
    /// - The temporary snapshot: a record put on the source's manifest 3,
    ///   verified with a successor HEAD on the source and a boundary read.
    /// - Manifest 1: a put and a boundary read.
    /// - The fold of the source's tail into the fork: one content write for
    ///   the tail's pieces, a metadata segment under the fork's prefix for
    ///   each family that the commit touched, and manifest 2, a put and a
    ///   boundary read.
    /// - The fork point snapshot: a record put on the fork's manifest 2.
    /// - The member entry: one put.
    /// - The fork snapshot: a record put on the source, and the check after
    ///   it, a successor HEAD and a boundary read to find the source active,
    ///   and a read of the temporary snapshot's record to find it live.
    /// - The active manifest 3: a put and a boundary read.
    #[tokio::test]
    async fn a_fork_with_a_fresh_position_sends_these_requests_in_order() {
        let source = source_with_a_tail().await;
        source
            .runtime
            .fork_namespace(&namespace_id("source"), &namespace_id("source-fork"))
            .await
            .expect("the fork");
        assert_eq!(
            request_lines(&source.store.take()),
            [
                "get source-fork Boundary",
                "list namespaces/source-fork/manifests/",
                "get source-fork Boundary",
                "put source Snapshot",
                "head source MetadataManifest 00000000000000000004",
                "get source Boundary",
                "put source-fork MetadataManifest 00000000000000000001",
                "get source-fork Boundary",
                "assemble pool ContentBlob",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataSegment",
                "put source-fork MetadataManifest 00000000000000000002",
                "get source-fork Boundary",
                "put source-fork Snapshot",
                "put pool PoolMember",
                "put source Snapshot",
                "head source MetadataManifest 00000000000000000004",
                "get source Boundary",
                "get source Snapshot",
                "put source-fork MetadataManifest 00000000000000000003",
                "get source-fork Boundary",
            ]
        );
    }

    /// Checks the exact requests of a fork of a folded namespace in a writer
    /// runtime with nothing cached.
    ///
    /// - The target: a boundary read, a listing, and a second boundary read,
    ///   as in `a_fork_with_a_fresh_position_sends_these_requests_in_order`.
    /// - The source's head: the runtime has no writer session on the source,
    ///   so core's fork reads the source with a discovery, which finds the
    ///   newest manifest from the boundary (a boundary read, a listing, the
    ///   manifest, and a second boundary read), reads the WAL object after the
    ///   folded one, which finds the tail empty, and checks the manifest with
    ///   a successor HEAD and a boundary read. The check of the tail's age
    ///   reads that head and sends no request.
    /// - The temporary snapshot and manifest 1, as with a fresh position.
    /// - The tail is empty, so the fork has no manifest 2, and the fork point
    ///   snapshot is a record put on the fork's manifest 1.
    /// - The member entry, the fork snapshot and its check, and the active
    ///   manifest 2, as with a fresh position.
    #[tokio::test]
    async fn a_fork_with_nothing_cached_sends_these_requests_in_order() {
        let source = source_with_a_tail().await;
        source
            .runtime
            .open_namespace(&namespace_id("source"))
            .await
            .expect("open the source")
            .fold_wal()
            .await
            .expect("fold the source");
        let runtime = crate::test_support::writer(source.store.clone(), "cold-writer").await;
        source.store.reset();
        runtime
            .fork_namespace(&namespace_id("source"), &namespace_id("source-fork"))
            .await
            .expect("the fork");
        assert_eq!(
            request_lines(&source.store.take()),
            [
                "get source-fork Boundary",
                "list namespaces/source-fork/manifests/",
                "get source-fork Boundary",
                "get source Boundary",
                "list namespaces/source/manifests/",
                "get source MetadataManifest 00000000000000000004",
                "get source Boundary",
                "get source WalObject 00000000000000000003",
                "head source MetadataManifest 00000000000000000005",
                "get source Boundary",
                "put source Snapshot",
                "head source MetadataManifest 00000000000000000005",
                "get source Boundary",
                "put source-fork MetadataManifest 00000000000000000001",
                "get source-fork Boundary",
                "put source-fork Snapshot",
                "put pool PoolMember",
                "put source Snapshot",
                "head source MetadataManifest 00000000000000000005",
                "get source Boundary",
                "get source Snapshot",
                "put source-fork MetadataManifest 00000000000000000002",
                "get source-fork Boundary",
            ]
        );
    }

    #[tokio::test]
    async fn converting_a_builder_to_read_only_keeps_the_shared_settings() {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = namespace_id("converted");
        let writer = LoonFs::builder_with_store(
            Arc::new(LocalFsStore::new(temp_dir.path()).expect("create local-fs store")),
            crate::Context::Service,
        )
        .writer_id(loonfs_test_support::ids::writer_id(
            "converted-builder-writer",
        ))
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_test_support::test_actor());
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create namespace");
        writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .put_file("/file.txt", b"body")
            .await
            .expect("put file");

        let cache = MetadataCache::default();
        let recording = Arc::new(RecordingStore::new(
            LocalFsStore::new(temp_dir.path()).expect("create local-fs store"),
            KeyPredicate::any(),
        ));
        let reader = LoonFs::builder_with_store(recording.clone(), crate::Context::Service)
            .metadata_cache(cache.clone())
            .config(crate::RuntimeConfig {
                manifest_revalidation_interval_ms: 0,
                max_staleness_ms: 0,
                ..crate::RuntimeConfig::default()
            })
            .read_only()
            .build()
            .await
            .expect("build reader");
        let namespace = reader.namespace(&namespace_id);
        namespace.read_file("/file.txt").await.expect("read");
        recording.reset();
        namespace.read_file("/file.txt").await.expect("reread");

        assert_ne!(
            cache.stats(),
            MetadataCacheStats::default(),
            "the reader reads through the cache given before the conversion"
        );
        assert!(
            recording.count(OperationSelector::Head) > 0,
            "the zero interval and staleness given before the conversion probe on every read"
        );
    }

    /// A runtime whose store parks the first WAL put, so a publication can
    /// be held open across a shutdown's first poll.
    async fn parked_publication_runtime(
        temp_dir: &std::path::Path,
        writer_id: &str,
        namespace_id: &NamespaceId,
    ) -> (LoonFs<Writable>, Arc<BlockingStore<LocalFsStore>>) {
        let blocking = Arc::new(BlockingStore::new(
            LocalFsStore::new(temp_dir).expect("create local-fs store"),
            KeyPredicate::prefix(loonfs_objectstore::keys::wal_prefix(namespace_id)),
            OperationSelector::PutCreateIfAbsent,
        ));
        let runtime = LoonFs::builder_with_store(blocking.clone(), crate::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id(writer_id))
            .build()
            .await
            .expect("build runtime")
            .with_actor(loonfs_test_support::test_actor());
        runtime
            .create_namespace(namespace_id)
            .await
            .expect("create namespace");
        (runtime, blocking)
    }

    #[tokio::test]
    async fn shutdown_closes_publication_admission_before_draining() {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = namespace_id("parked");
        let (runtime, blocking) =
            parked_publication_runtime(temp_dir.path(), "shutdown-order-writer", &namespace_id)
                .await;
        let namespace = runtime
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace");

        // Park a publication so the shutdown's publication drain is still
        // pending when the first poll returns.
        blocking.block_next();
        let put = tokio::spawn({
            let namespace = namespace.clone();
            async move { namespace.put_file("/parked.txt", b"body").await }
        });
        blocking.wait_until_blocked().await;

        let mut shutdown = Box::pin(runtime.shutdown());
        assert!(
            futures::poll!(shutdown.as_mut()).is_pending(),
            "the parked publication must keep the shutdown pending"
        );
        // A mutation submitted into the drain would be work the drain then
        // has to wait for.
        let refused = namespace
            .put_file("/late.txt", b"body")
            .await
            .expect_err("a mutation submitted during the drain must be refused");
        assert_eq!(
            refused.code(),
            ErrorCode::ShuttingDown,
            "a late mutation reports `shutting_down`: {refused:?}"
        );
        assert!(runtime.is_shutting_down());

        blocking.release();
        put.await
            .expect("join the parked put")
            .expect("the released put succeeds");
        shutdown.await.expect("shut down the runtime");
    }

    #[tokio::test]
    async fn a_clone_observes_a_shutdown_and_may_repeat_it() {
        let temp_dir = tempdir().expect("tempdir");
        let namespace_id = namespace_id("clones");
        let (runtime, _blocking) =
            parked_publication_runtime(temp_dir.path(), "shutdown-clone-writer", &namespace_id)
                .await;
        let clone = runtime.clone();
        assert!(!clone.is_shutting_down());

        runtime.shutdown().await.expect("shut down the runtime");
        assert!(
            clone.is_shutting_down(),
            "a clone sees the runtime it shares shutting down"
        );
        clone
            .shutdown()
            .await
            .expect("a second shutdown settles rather than failing");
    }
}
