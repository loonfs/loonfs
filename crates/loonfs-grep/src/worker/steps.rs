//! A run of grep steps over one namespace: the change to grep's entry that
//! the steps make, which is kept in memory, and its install, which publishes
//! it in a manifest of its own, or the build result that a builder's run
//! returns for the namespace's writer to install.

use super::reorganize::reorganize_due;
use super::{GramIndexBuildPolicy, GrepBuildOutcome, GrepReorganizeOutcome, GrepWorker};
use crate::entry::{
    grep_extension_name, GrepEntry, GrepEntryError, GrepIndexStatus, GREP_ENTRY_FORMAT_VERSION,
};
use crate::{GrepError, Result};
use loonfs::engine::{ExtensionBasis, ExtensionBuild, InstallRefusal};
use loonfs::{Build, CoreError, InstallOutcome, Namespace, ReadOnly, Writable};
use loonfs_objectstore::keys::extension_segment_object_key;
use loonfs_objectstore::ObjectStore;
use loonfs_types::NamespaceId;
use std::sync::atomic::{AtomicUsize, Ordering};

/// How long a run of steps in a host without a maintenance interval of its
/// own, such as the CLI, keeps its changes in memory before it publishes them.
///
/// A crash loses at most this much of the run's work.
pub const DEFAULT_GREP_PUBLISH_INTERVAL_MS: u64 = 5_000;

/// How publishing a run's pending change ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepPublishOutcome {
    /// The pending change is in the manifest after the writer session's
    /// newest published manifest, which has the grep entry that the change
    /// built on.
    Published,
    /// The steps changed nothing since the last publication.
    NothingPending,
    /// The install of the change was refused, so the change wasn't
    /// published, and its segments are left to the collector. The most
    /// common refusal is a writer session's newest published manifest,
    /// confirmed as the newest manifest, that lists another grep entry than
    /// the one the change built on, such as when the index was disabled
    /// through the same writer session. When another writer changed the
    /// entry, the install returns `writer_fenced` instead.
    Refused(InstallRefusal),
}

/// How one step of a run of steps ended (see [`GrepSteps::step`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GrepProgress {
    /// The step was a build step.
    Built(GrepBuildOutcome),
    /// The step was a reorganize step, because a reorganization was due.
    Reorganized(GrepReorganizeOutcome),
}

/// How a worker's publications of grep's entry ended since the worker was
/// created, as counts of the changes that its runs of steps tried to
/// publish.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GrepPublicationStats {
    /// Changes published in the manifest after the one that they built on.
    pub published: usize,
    /// Changes whose install was refused, such as when grep's entry changed
    /// first because the index was disabled through the same writer session.
    pub refused: usize,
}

/// The counters behind [`GrepPublicationStats`], which clones of a worker
/// share.
#[derive(Debug, Default)]
pub(super) struct PublicationCounts {
    published: AtomicUsize,
    refused: AtomicUsize,
}

impl PublicationCounts {
    pub(super) fn stats(&self) -> GrepPublicationStats {
        GrepPublicationStats {
            published: self.published.load(Ordering::Relaxed),
            refused: self.refused.load(Ordering::Relaxed),
        }
    }
}

/// The change that a run's steps made to grep's entry since the manifest
/// that the change builds on.
pub(crate) struct PendingEntry {
    pub(super) basis: ExtensionBasis,
    /// The entry that the basis lists, or `None` when grep was never enabled
    /// or when a disable replaces an invalid entry (see
    /// [`Self::for_disable`]).
    published: Option<GrepEntry>,
    /// The entry after the steps since the basis, which the next step starts
    /// from. A run that a step writes is assigned its number from this entry
    /// (see [`GrepEntry::next_run_no`]).
    pub(super) entry: Option<GrepEntry>,
}

impl PendingEntry {
    /// Starts a change from `basis`, after checking that the basis's grep
    /// entry decodes.
    ///
    /// In a fork, the change clears a reorganization that the fork inherited
    /// from its source (see [`GrepEntry::without_inherited_reorganize`]), so
    /// the fork's first change publishes the entry without it.
    pub(crate) fn new(basis: ExtensionBasis) -> Result<Self> {
        match decode_published(&basis) {
            Ok(published) => Ok(Self::from_published(basis, published)),
            Err(error) => Err(invalid_entry(&basis, error)),
        }
    }

    /// Starts a disable's change from `basis` like [`Self::new`], except that
    /// when [`Self::new`] would reject a grep entry of this build's version
    /// ([`GREP_ENTRY_FORMAT_VERSION`](crate::entry::GREP_ENTRY_FORMAT_VERSION)), the
    /// change's entry is the disabled entry instead.
    ///
    /// That change records no published entry, so publishing it replaces the
    /// invalid entry with the disabled entry. For an entry of another
    /// version, this returns [`GrepError::UnsupportedVersion`].
    fn for_disable(basis: ExtensionBasis) -> Result<Self> {
        match decode_published(&basis) {
            Ok(published) => Ok(Self::from_published(basis, published)),
            Err(error @ GrepEntryError::UnsupportedFormatVersion { .. }) => {
                Err(invalid_entry(&basis, error))
            }
            Err(error) => {
                tracing::warn!(
                    namespace_id = %basis.manifest().namespace_id,
                    manifest_no = %basis.manifest().manifest_no,
                    %error,
                    "disabling grep replaces an invalid grep entry"
                );
                Ok(Self {
                    entry: Some(GrepEntry::disabled()),
                    ..Self::from_published(basis, None)
                })
            }
        }
    }

    /// Starts a change from `basis`, whose grep entry is `published`.
    fn from_published(basis: ExtensionBasis, published: Option<GrepEntry>) -> Self {
        let namespace_id = &basis.manifest().namespace_id;
        let entry = published
            .clone()
            .map(|entry| entry.without_inherited_reorganize(namespace_id));
        Self {
            basis,
            entry,
            published,
        }
    }

    /// Returns the entry that the basis lists, or `None` when grep was never
    /// enabled or when disabling replaces an entry that grep rejects.
    pub(crate) fn published(&self) -> Option<&GrepEntry> {
        self.published.as_ref()
    }

    /// Returns the pending entry when the index is enabled.
    pub(crate) fn enabled_entry(&self) -> Option<&GrepEntry> {
        self.entry
            .as_ref()
            .filter(|entry| !matches!(entry.status(), GrepIndexStatus::Disabled {}))
    }

    /// Replaces the pending entry with `entry`.
    ///
    /// # Panics
    ///
    /// Panics if `entry` doesn't follow the pending entry: each step keeps
    /// the build that it follows, or starts a later one, and doesn't move
    /// the indexing position back within a build. A change can
    /// hold more than one build, such as a backfill's restart and its
    /// completion, so each step's entry is checked against the one before it.
    pub(super) fn set_entry(&mut self, entry: GrepEntry) {
        if let Some(current) = &self.entry {
            assert!(
                current.is_followed_by(&entry),
                "a grep step should keep the build it follows or start a later one"
            );
        }
        self.entry = Some(entry);
    }

    /// Returns whether the steps changed the entry.
    fn is_changed(&self) -> bool {
        self.entry != self.published
    }

    /// Returns the change as an extension's build result, which keeps each
    /// run that the basis's entry lists unchanged by its number.
    fn build(&self) -> ExtensionBuild {
        let entry = self
            .entry
            .as_ref()
            .expect("a changed pending change should have an entry");
        ExtensionBuild::new(
            &self.basis,
            grep_extension_name(),
            GREP_ENTRY_FORMAT_VERSION,
            entry.runs().to_vec(),
            entry.encode_state(),
        )
    }
}

/// Decodes the grep entry that `basis` lists.
fn decode_published(
    basis: &ExtensionBasis,
) -> std::result::Result<Option<GrepEntry>, GrepEntryError> {
    basis
        .find_entry(&grep_extension_name())
        .map(GrepEntry::decode)
        .transpose()
}

/// Returns the error for the invalid grep entry of `basis`, where `error`
/// says why the entry is invalid.
fn invalid_entry(basis: &ExtensionBasis, error: GrepEntryError) -> GrepError {
    GrepError::invalid_entry(
        format_args!("manifest {}", basis.manifest().manifest_no),
        error,
    )
}

/// A run of grep's bounded steps over one namespace, whose changes to grep's
/// entry are kept in memory and published together in a manifest of their own
/// ([Grep extension format](https://github.com/loonfs/loonfs/blob/main/docs/specs/format.md#appendix-d-grep-extension-format)).
///
/// Each step starts from the entry that the steps before it left pending, so
/// a step doesn't index again what an earlier step indexed. A step ends by
/// publishing the pending change once `publish_interval_ms` has passed since
/// the change loaded the manifest it builds on, and [`Self::publish`]
/// installs what's pending as an extension's build result, over the writer
/// session's newest published manifest when that manifest has the grep entry
/// that the change built on. The install checks each segment that the change
/// adds with one HEAD before the session's publication lane. When the
/// manifest lists another entry, or the install refuses the change for
/// another reason, nothing is published, the step returns `Refused`, and the
/// next step plans from the session's position. When another writer claimed
/// the namespace, the install returns `writer_fenced`. A run that's dropped
/// before it publishes leaves its segments to the collector.
///
/// A step that finds a segment missing from the store ends one of three
/// ways, depending on the manifest that the change builds on (the run's
/// "basis"). If the basis's grep entry lists the segment and a newer
/// manifest replaced the basis, the step returns `manifest_replaced`. If the
/// basis's entry lists the segment and the basis is still current, the step
/// returns `index_corrupt`. If the basis's entry doesn't list the segment,
/// the segment is output that an earlier step of the run wrote and didn't
/// publish, and the step returns [`GrepError::UnpublishedSegmentMissing`].
/// After a `manifest_replaced` or a missing unpublished segment, the step
/// drops the pending change, so the run's next step plans from the
/// session's position. Any other error, including a `manifest_replaced` from
/// another read, keeps the pending change.
///
/// A builder's run (see [`GrepWorker::build`]) plans from a read-only handle
/// instead, publishes nothing, and returns its change as a build result.
pub struct GrepSteps<'w, S> {
    pub(super) worker: &'w GrepWorker<S>,
    namespace: StepsNamespace,
    pub(super) namespace_id: NamespaceId,
    publish_interval_ms: u64,
    pending: Option<PendingEntry>,
}

/// The handle that a run of steps plans from, and what the run does with its
/// changes.
enum StepsNamespace {
    /// The namespace's writer session, which installs the run's changes and
    /// whose position the run plans from.
    Writer(Namespace<Writable>),
    /// A read-only handle, from whose current manifest a builder's run plans.
    /// The run returns its change as a build result (see
    /// [`GrepSteps::into_build`]).
    Builder(Namespace<ReadOnly>),
}

impl StepsNamespace {
    /// Returns the writer session of a run that installs its changes, or
    /// `None` in a builder's run.
    fn find_writer(&self) -> Option<&Namespace<Writable>> {
        match self {
            Self::Writer(namespace) => Some(namespace),
            Self::Builder(_) => None,
        }
    }

    /// Returns `manifest_replaced` when a newer manifest replaced the manifest
    /// of `basis` (see [`Namespace::ensure_basis_current`]).
    async fn ensure_basis_current(&self, basis: &ExtensionBasis) -> loonfs::Result<()> {
        match self {
            Self::Writer(namespace) => namespace.ensure_basis_current(basis).await,
            Self::Builder(namespace) => namespace.ensure_basis_current(basis).await,
        }
    }
}

impl<'w, S: ObjectStore + Clone> GrepSteps<'w, S> {
    pub(super) fn new(
        worker: &'w GrepWorker<S>,
        namespace: &Namespace<Writable>,
        publish_interval_ms: u64,
    ) -> Self {
        Self {
            worker,
            namespace: StepsNamespace::Writer(namespace.clone()),
            namespace_id: namespace.id().clone(),
            publish_interval_ms,
            pending: None,
        }
    }

    /// Starts a builder's run over `namespace`, which keeps its change in
    /// memory until [`Self::into_build`].
    pub(super) fn builder(worker: &'w GrepWorker<S>, namespace: &Namespace<ReadOnly>) -> Self {
        Self {
            worker,
            namespace: StepsNamespace::Builder(namespace.clone()),
            namespace_id: namespace.id().clone(),
            publish_interval_ms: u64::MAX,
            pending: None,
        }
    }

    /// Returns the change that a builder's run made as an extension's build
    /// result, or `None` when the run changed nothing.
    pub(super) fn into_build(self) -> Option<Build> {
        let pending = self.pending.filter(PendingEntry::is_changed)?;
        Some(Build::Extension(pending.build()))
    }

    /// Runs the run's next step, which is a reorganize step when the pending
    /// entry has a reorganization in progress or a window of runs due (a
    /// tier of `min_reorganize_runs` runs of similar size, or `max_runs`
    /// runs), and a build step otherwise.
    ///
    /// A build step looks up its content values' `texts` rows in the
    /// segments that the entry lists, and each build step that indexes
    /// something adds a delta run, so a build step's cost grows with the
    /// entry's runs. The run finishes a due reorganization before its next
    /// build step, so the entry has at most `max_runs` runs (plus the output
    /// of a reorganization in progress) however far the index is behind.
    pub async fn step(&mut self, policy: GramIndexBuildPolicy) -> Result<GrepProgress> {
        let due = self
            .pending()
            .await?
            .enabled_entry()
            .is_some_and(|entry| reorganize_due(entry, policy));
        if due {
            return Ok(GrepProgress::Reorganized(
                self.reorganize_step(policy).await?,
            ));
        }
        Ok(GrepProgress::Built(self.build_step(policy).await?))
    }

    /// Returns the status of the entry that the run's steps left pending, or
    /// `None` before the run's first step, after a refused install, or after
    /// a step that dropped the pending change because a segment that it read
    /// was missing (see [`GrepSteps`]).
    pub fn pending_status(&self) -> Option<&GrepIndexStatus> {
        self.pending.as_ref()?.entry.as_ref().map(GrepEntry::status)
    }

    /// Returns the pending change, which starts from the manifest of the
    /// writer session's position when nothing is pending.
    pub(super) async fn pending(&mut self) -> Result<&mut PendingEntry> {
        self.pending_from(PendingEntry::new).await
    }

    /// Returns a disable's pending change, which starts from the manifest of
    /// the writer session's position when nothing is pending, and replaces
    /// that manifest's grep entry when the entry is invalid (see
    /// [`PendingEntry::for_disable`]).
    pub(super) async fn pending_for_disable(&mut self) -> Result<&mut PendingEntry> {
        self.pending_from(PendingEntry::for_disable).await
    }

    /// Returns the pending change, and when nothing is pending, starts one
    /// with `start` from the manifest of the writer session's position (see
    /// [`Namespace::load_extension_basis`]), the manifest that the change's
    /// publication builds on, or, in a builder's run, from the namespace's
    /// current manifest.
    async fn pending_from(
        &mut self,
        start: fn(ExtensionBasis) -> Result<PendingEntry>,
    ) -> Result<&mut PendingEntry> {
        if self.pending.is_none() {
            let basis = match &self.namespace {
                StepsNamespace::Writer(namespace) => namespace.load_extension_basis().await?,
                StepsNamespace::Builder(namespace) => namespace.load_extension_basis().await?,
            };
            self.pending = Some(start(basis)?);
        }
        Ok(self
            .pending
            .as_mut()
            .expect("the run should have a pending change after loading one"))
    }

    /// Returns `result`, a step's result, unless it's an index segment
    /// missing from the store. Then what this returns depends on whether the
    /// grep entry of the run's basis lists the segment:
    ///
    /// - When the basis's entry lists the segment, this returns
    ///   `manifest_replaced` if a newer manifest replaced the basis (see
    ///   [`GrepError::classify_missing_segment`]), because a collection can
    ///   delete the segments of a replaced manifest once a newer manifest,
    ///   such as a disable's, doesn't list them. While the basis is current,
    ///   this returns the missing segment's error, whose code is
    ///   `index_corrupt`.
    /// - When the basis's entry doesn't list the segment, the segment is
    ///   output that the run's earlier steps wrote and didn't publish. No
    ///   manifest lists such output, and a collection deletes it once it's
    ///   older than the grace window. This returns
    ///   [`GrepError::UnpublishedSegmentMissing`].
    ///
    /// After a `manifest_replaced` from the basis check or a missing
    /// unpublished segment, this drops the pending change, as a refused
    /// install does, so the run's next step loads a new basis instead of
    /// reading the same missing segment. Any other error keeps the pending
    /// change, so the run can still publish its earlier steps' work.
    pub(super) async fn classify_index_result<T>(&mut self, result: Result<T>) -> Result<T> {
        let (Err(GrepError::IndexSegmentMissing { object_key }), Some(pending)) =
            (&result, &self.pending)
        else {
            return result;
        };
        let published = pending
            .published()
            .into_iter()
            .flat_map(GrepEntry::segments)
            .any(|segment| {
                extension_segment_object_key(&grep_extension_name(), segment) == *object_key
            });
        if !published {
            let object_key = object_key.clone();
            self.pending = None;
            return Err(GrepError::UnpublishedSegmentMissing { object_key });
        }
        let result = GrepError::classify_missing_segment(result, || {
            self.namespace.ensure_basis_current(&pending.basis)
        })
        .await;
        if let Err(GrepError::Runtime(loonfs::Error::Core(CoreError::ManifestReplaced {
            ..
        }))) = &result
        {
            self.pending = None;
        }
        result
    }

    /// Ends a step, publishing the pending change when `publish_interval_ms`
    /// has passed since the change loaded its basis, and returns the outcome
    /// that `refused` makes of the refusal instead of `outcome` when the
    /// change's install was refused, such as after a disable through the
    /// same session. A builder's run publishes nothing here.
    pub(super) async fn finish_step<T>(
        &mut self,
        outcome: T,
        refused: fn(InstallRefusal) -> T,
    ) -> Result<T> {
        let due = self.namespace.find_writer().is_some()
            && self
                .pending
                .as_ref()
                .is_some_and(|pending| pending.basis.elapsed_ms() >= self.publish_interval_ms);
        if due {
            if let GrepPublishOutcome::Refused(refusal) = self.publish().await? {
                return Ok(refused(refusal));
            }
        }
        Ok(outcome)
    }

    /// Publishes the pending change, if the steps changed anything since the
    /// last publication, as an install of the extension build result that
    /// the change makes (see [`Namespace::install`]).
    ///
    /// After a publication, the next step loads the manifest of the
    /// session's position, the published manifest or a newer one.
    /// After a refused install, or after an error, the next step loads the
    /// manifest of the session's position. A change that's published or
    /// refused is recorded in
    /// [`GrepWorker::publication_stats`].
    pub async fn publish(&mut self) -> Result<GrepPublishOutcome> {
        let Some(pending) = self.pending.take() else {
            return Ok(GrepPublishOutcome::NothingPending);
        };
        if !pending.is_changed() {
            self.pending = Some(pending);
            return Ok(GrepPublishOutcome::NothingPending);
        }
        let installed = self
            .namespace
            .find_writer()
            .expect("a builder's run returns its change instead of publishing it")
            .install(Build::Extension(pending.build()))
            .await?;
        let counts = &self.worker.publications;
        match installed {
            InstallOutcome::Installed { .. } => {
                counts.published.fetch_add(1, Ordering::Relaxed);
                Ok(GrepPublishOutcome::Published)
            }
            InstallOutcome::Refused(refusal) => {
                counts.refused.fetch_add(1, Ordering::Relaxed);
                tracing::debug!(
                    namespace_id = %self.namespace_id,
                    ?refusal,
                    "the install of a grep change was refused; the next step plans from the \
                     session's position"
                );
                Ok(GrepPublishOutcome::Refused(refusal))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::GrepStepBudget;
    use loonfs::{LoonFs, SharedObjectStore};
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_types::ManifestNo;
    use std::assert_matches;
    use std::sync::Arc;

    /// Checks that a step's `manifest_replaced` from a read other than a
    /// segment lookup, such as a pinned listing of files, keeps the run's
    /// pending change, so the run still publishes the backfill that an
    /// earlier step started.
    #[tokio::test]
    async fn a_manifest_replaced_from_another_read_keeps_the_pending_change() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store: SharedObjectStore =
            Arc::new(LocalFsStore::new(directory.path()).expect("store"));
        let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
            .writer_id(loonfs_test_support::ids::writer_id("grep-unit-writer"))
            .build()
            .await
            .expect("build the writer")
            .with_actor(loonfs_test_support::test_actor());
        let namespace_id = NamespaceId::parse("grep-unit-replaced").expect("namespace");
        writer
            .create_namespace(&namespace_id)
            .await
            .expect("create the namespace");
        let namespace = writer
            .open_namespace(&namespace_id)
            .await
            .expect("open the namespace");
        let reader = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
            .read_only()
            .build()
            .await
            .expect("build the reader");
        let worker = GrepWorker::new(store, reader, GrepStepBudget::default());
        let mut steps = worker.steps(&namespace, u64::MAX);
        let captured_seq = steps.start_backfill().await.expect("start a backfill");

        let replaced = GrepError::from(CoreError::ManifestReplaced {
            namespace_id: namespace_id.clone(),
            replaced_manifest_no: ManifestNo(1),
            current_manifest_no: ManifestNo(2),
        });
        let result = steps
            .classify_index_result::<GrepBuildOutcome>(Err(replaced))
            .await;
        assert_matches!(
            result,
            Err(GrepError::Runtime(loonfs::Error::Core(
                CoreError::ManifestReplaced { .. }
            )))
        );
        assert_matches!(
            steps.publish().await.expect("publish"),
            GrepPublishOutcome::Published
        );
        assert_eq!(
            worker.lifecycle(&namespace_id).await.expect("lifecycle"),
            GrepIndexStatus::Backfilling {
                captured_seq,
                cursor_inode_id: None,
            }
        );
    }
}
