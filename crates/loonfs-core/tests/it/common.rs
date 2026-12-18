//! Shared fixtures for the crate's integration tests.

use loonfs_core::content::prepare_existing_content_ref;
use loonfs_core::publish::{CommitCandidate, CommitIntent, FilesystemOperation, PreparedContent};
use loonfs_core::test_support::WriterAt;
use loonfs_core::test_support::{namespace_store, NamespaceFixture};
use loonfs_core::{CoreError, NamespaceWriterEngine, RuntimeReadContext};
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_objectstore::{ObjectStore, ObjectStoreExtension};
use loonfs_test_support::ids::page_limit;
use loonfs_test_support::stores::{KeyPredicate, RecordingStore};
use loonfs_types::{AbsolutePath, CommitId, CommitSeq, ContentRef, FilesystemEvent, NamespaceId};
use std::collections::HashSet;
use std::path::Path;

/// Returns a writable engine over `namespace_id` that commits as
/// `context.writer_id` and reads the system clock.
pub(crate) fn namespace_engine<'a, S: ObjectStore + ?Sized>(
    store: &'a S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> NamespaceWriterEngine<&'a S> {
    NamespaceWriterEngine::writer(
        namespace_store(store, namespace_id),
        context.writer_id.clone(),
    )
}

/// Returns a fixture over `namespace_id` whose writer is `context.writer_id`
/// and whose components read the system clock, as [`namespace_engine`]
/// returns an engine.
pub(crate) fn namespace_fixture<'a, S: ObjectStore + ?Sized>(
    store: &'a S,
    namespace_id: &NamespaceId,
    context: &WriterAt,
) -> NamespaceFixture<&'a S> {
    NamespaceFixture::writer(
        namespace_store(store, namespace_id),
        context.writer_id.clone(),
    )
}

pub(crate) async fn read_context<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> RuntimeReadContext {
    let anchor = namespace_store(store, namespace_id)
        .load_read_anchor(loonfs_core::test_support::observed_now())
        .await
        .expect("load read anchor");
    RuntimeReadContext::new(&anchor.held_basis(), None).expect("a live namespace")
}

/// Publishes one mutation request through the commit engine (the single
/// publish pipeline) with its content already prepared.
pub(crate) async fn submit_commit<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    request: CommitIntent,
    context: &WriterAt,
) -> Result<loonfs_types::Commit, CoreError> {
    let candidate = try_prepared_candidate(store, namespace_id, request).await?;
    NamespaceFixture::new(store, namespace_id, context)
        .publish_candidates(vec![candidate])
        .await
        .into_iter()
        .next()
        .expect("single commit result")
}

/// Returns the keys of the content objects in the store's pools.
pub(crate) async fn content_objects(store: &LocalFsStore) -> Vec<String> {
    store
        .list_prefix("pools/")
        .await
        .expect("list the pools")
        .into_iter()
        .filter(|key| key.contains("/content/"))
        .collect()
}

/// Puts `bytes` at `path` in `namespace_id` as inline content, whose bytes
/// stay pieces in the namespace's WAL tail until a fold.
pub(crate) async fn put_inline<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    path: &str,
    bytes: &[u8],
    context: &WriterAt,
) -> loonfs_types::Commit {
    let inline = PreparedContent::inline(
        bytes::Bytes::copy_from_slice(bytes),
        loonfs_types::ChecksumAlgorithm::Crc64nvme,
    );
    let intent = CommitIntent::single(
        CommitId::generate(),
        loonfs_test_support::test_actor(),
        None,
        FilesystemOperation::PutFile {
            path: AbsolutePath::parse(path).expect("path"),
            content: loonfs_types::FileContent::Ref(inline.content_ref().clone()),
            behavior: loonfs_types::DestinationBehavior::Replace,
            expected_inode_id: None,
            expected_revision_no: None,
        },
    );
    NamespaceFixture::new(store, namespace_id, context)
        .publish_candidates(vec![CommitCandidate::prepared(intent, vec![inline])])
        .await
        .into_iter()
        .next()
        .expect("single commit result")
        .expect("put inline")
}

/// Publishes several mutation requests as one batch, so their outcomes
/// are decided against the same durable state.
pub(crate) async fn submit_commits_batch<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    requests: Vec<CommitIntent>,
    context: &WriterAt,
) -> Vec<Result<loonfs_types::Commit, CoreError>> {
    let mut candidates = Vec::with_capacity(requests.len());
    for request in requests {
        candidates.push(prepared_candidate(store, namespace_id, request).await);
    }
    NamespaceFixture::new(store, namespace_id, context)
        .publish_candidates(candidates)
        .await
}

/// Wraps a request with a preparation proof for each distinct content ref
/// it puts, which is what publication requires of new external content.
pub(crate) async fn prepared_candidate<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    request: CommitIntent,
) -> CommitCandidate {
    try_prepared_candidate(store, namespace_id, request)
        .await
        .expect("load the namespace's read context")
}

/// Wraps a request as [`prepared_candidate`] does, and returns the error of
/// the namespace's read context, such as `namespace_deleted`.
///
/// The read context is loaded only when there is content to prepare, so a
/// request that touches no content leaves the store untouched and tests
/// that count store operations still see what they expect.
async fn try_prepared_candidate<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    request: CommitIntent,
) -> Result<CommitCandidate, CoreError> {
    let mut seen = HashSet::new();
    let mut prepared = Vec::new();
    let mut live_context = None;
    for content_ref in request
        .operations
        .iter()
        .filter_map(FilesystemOperation::content_ref)
    {
        if seen.insert(content_ref.clone()) {
            if live_context.is_none() {
                live_context = Some(
                    namespace_store(store, namespace_id)
                        .load_manifest_context()
                        .await?,
                );
            }
            prepared.push(
                prepare_existing_content_ref(
                    store,
                    live_context
                        .as_ref()
                        .expect("external content should load the read context"),
                    content_ref.clone(),
                )
                .await
                .expect("prepare existing content"),
            );
        }
    }
    Ok(CommitCandidate::prepared(request, prepared))
}

pub(crate) async fn list_changes_after<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    after_seq: CommitSeq,
) -> Result<loonfs_types::ListChangesResponse, CoreError> {
    let context = read_context(store, namespace_id).await;
    namespace_engine(store, namespace_id, &default_writer())
        .list_changes_after(
            loonfs_types::ChangeFeedPosition::after(after_seq),
            page_limit(loonfs_types::DEFAULT_PAGE_LIMIT),
            loonfs_types::options::CommitSplitting::Whole,
            &context,
        )
        .await
}

pub(crate) async fn create_snapshot<S: ObjectStore + Clone>(
    fixture: &NamespaceFixture<S>,
) -> Result<loonfs_types::Snapshot, CoreError> {
    let manifest = fixture.folded_manifest().await?;
    let engine = fixture.engine();
    engine
        .create_snapshot(
            &loonfs_core::test_support::administrator(&engine),
            Some("test-snapshot".to_owned()),
            None,
            manifest,
        )
        .await
}

/// Publishes one operation as a whole request, which is the shape almost
/// every fixture below wants: one operation, one commit id, no message.
pub(crate) async fn submit_operation<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    commit_id: CommitId,
    operation: FilesystemOperation,
    context: &WriterAt,
) -> Result<loonfs_types::Commit, CoreError> {
    submit_commit(
        store,
        namespace_id,
        CommitIntent::single(
            commit_id,
            loonfs_test_support::test_actor(),
            None,
            operation,
        ),
        context,
    )
    .await
}

pub(crate) async fn create_directory_path<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    absolute_path: &str,
    context: &WriterAt,
    commit_id: Option<&CommitId>,
) -> Result<loonfs_types::Commit, CoreError> {
    submit_operation(
        store,
        namespace_id,
        commit_id.cloned().unwrap_or_else(CommitId::generate),
        FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse(absolute_path).expect("path"),
            parents: false,
        },
        context,
    )
    .await
}

/// Resolves `absolute_path` at the head, with the entry's attributes.
pub(crate) async fn resolve_path<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    absolute_path: &str,
) -> Result<loonfs_types::PathEntry, CoreError> {
    let context = read_context(store, namespace_id).await;
    namespace_engine(store, namespace_id, &default_writer())
        .resolve_path(
            absolute_path,
            loonfs_types::options::StatOptions {
                include_attributes: loonfs_types::options::AttributeInclusion::Include,
            },
            &context,
        )
        .await
}

pub(crate) async fn read_file_bytes<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    absolute_path: &str,
) -> Result<loonfs_core::FileBytes, CoreError> {
    let context = read_context(store, namespace_id).await;
    namespace_engine(store, namespace_id, &default_writer())
        .read_file(absolute_path, &context, None)
        .await
}

/// The suites' default writer, `writer-a` at 1,000 ms.
pub(crate) fn default_writer() -> WriterAt {
    loonfs_core::test_support::writer_at("writer-a", 1_000)
}

pub(crate) fn content_ref(seed: &str) -> ContentRef {
    loonfs_test_support::ids::content_ref(seed.as_bytes())
}

pub(crate) fn content_blob_counting_store(root: impl AsRef<Path>) -> RecordingStore<LocalFsStore> {
    RecordingStore::new(
        LocalFsStore::new(root.as_ref()).expect("store"),
        KeyPredicate::content_blob(),
    )
}

/// Returns the kind of a commit's event, as its JSON `kind` spells it.
pub(crate) fn event_kind(event: &FilesystemEvent) -> &'static str {
    match event {
        FilesystemEvent::DirectoryCreated { .. } => "directory_created",
        FilesystemEvent::FileCreated { .. } => "file_created",
        FilesystemEvent::ContentChanged { .. } => "content_changed",
        FilesystemEvent::Moved { .. } => "moved",
        FilesystemEvent::Deleted { .. } => "deleted",
        FilesystemEvent::Restored { .. } => "restored",
        FilesystemEvent::AttributesChanged { .. } => "attributes_changed",
        FilesystemEvent::AccessChanged { .. } => "access_changed",
        FilesystemEvent::Unknown => "unknown",
    }
}
