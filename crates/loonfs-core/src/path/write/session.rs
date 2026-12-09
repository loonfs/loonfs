//! [`PublishPlanningSession`]: plans a batch's candidates in admission
//! order, each seeing the rows earlier candidates would persist.

use super::planned_pieces::{CommitPieces, PlannedPieces};
use super::planner::{CreatedInodeIds, NewInodeId, OperationPlanningSession};
use super::publish_path_planning::PlanningView;
use crate::authorize::Authorizer;
use crate::commit::engine::{CommitCandidate, MergeIntent};
use crate::commit::{CommitFingerprint, CommitPlan, CommitSession};
use crate::error::{CoreError, Result};
use crate::merge::ensure_ranges_continue;
use crate::metadata::{DurableVisibilityCache, MetadataState, MetadataView};
use crate::namespace::state::NamespaceReadState;
use crate::storage::tail_content::{cut_layout, materialize_content_layout, ContentWrites};
use crate::wal::{inline_content_refs, ProjectedContent, ProjectedWalTail};
use loonfs_objectstore::ObjectStore;
use loonfs_types::format::wal::{WalCommitPayload, WalDelta, WalInlineContent};
use loonfs_types::{
    next_public_ordinal, CommitSeq, ContentId, ContentRef, FileContent, FilesystemOperation,
    NamespaceId,
};
use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroU32;

/// Working view of one publish attempt.
///
/// The session keeps the batch's constants (the publish view, where content
/// writes go, and the commit time), and the accepted rows and resident
/// pieces so later candidates can resolve earlier candidates and
/// write references to the earlier candidates' content.
pub(crate) struct PublishPlanningSession<'a, S: ObjectStore + ?Sized> {
    /// The head after the batch's accepted candidates.
    head: NamespaceReadState,
    tail: &'a ProjectedWalTail,
    base_view: MetadataView<'a, 'a, S>,
    content_writes: ContentWrites<'a, S>,
    /// The largest copy or restore whose bytes a commit includes, which is
    /// the runtime's inline threshold (see
    /// [`OperationPlanningSession::copy_content`]).
    inline_content_threshold_bytes: u64,
    committed_at_ms: u64,
    accepted_rows: MetadataState,
    accepted_pieces: PlannedPieces,
    /// Durable-layer lookups memoized across the whole batch attempt; the
    /// accepted-rows overlay is the only layer that changes between
    /// candidates and is composed per lookup.
    durable_cache: DurableVisibilityCache,
}

impl<'a, S: ObjectStore + ?Sized> PublishPlanningSession<'a, S> {
    pub(crate) fn new(
        head: &NamespaceReadState,
        tail: &'a ProjectedWalTail,
        base_view: MetadataView<'a, 'a, S>,
        content_writes: ContentWrites<'a, S>,
        inline_content_threshold_bytes: usize,
        committed_at_ms: u64,
    ) -> Self {
        Self {
            head: head.clone(),
            tail,
            base_view,
            content_writes,
            inline_content_threshold_bytes: loonfs_types::u64_from_usize(
                inline_content_threshold_bytes,
            ),
            committed_at_ms,
            accepted_rows: MetadataState::default(),
            accepted_pieces: PlannedPieces::default(),
            durable_cache: DurableVisibilityCache::default(),
        }
    }

    /// The namespace that the batch commits to.
    pub(super) fn namespace_id(&self) -> &NamespaceId {
        &self.head.namespace_id
    }

    pub(super) fn content(&self, content_ref: &ContentRef) -> Option<ProjectedContent> {
        self.accepted_pieces
            .content(content_ref)
            .cloned()
            .or_else(|| self.tail.content(content_ref))
    }

    #[cfg(test)]
    pub(crate) fn durable_cache(&self) -> &DurableVisibilityCache {
        &self.durable_cache
    }

    /// Checks a candidate's preconditions against the batch's state before
    /// the candidate, and then plans each of its operations. Planning an
    /// operation writes the operation's rows into the commit.
    pub(crate) async fn prepare_commit(
        &self,
        candidate: &CommitCandidate,
        authorizer: Authorizer<'_>,
        semantic_identity: CommitFingerprint,
    ) -> Result<CommitPlan> {
        let base_view = self
            .base_view
            .with_durable_cache(&self.durable_cache)
            .with_loaded_rows(candidate.loaded_rows());
        let pre_state = base_view.with_overlay(None, &self.accepted_rows, self.head.seq);
        if let Some(merge) = candidate.merge() {
            ensure_merge_is_admissible(&pre_state, &self.head, merge).await?;
        }
        self.planning_view(authorizer, pre_state)
            .evaluate_preconditions(&candidate.intent().preconditions, self.head.seq)
            .await?;
        self.plan_commit(
            candidate,
            authorizer,
            semantic_identity,
            base_view,
            &pre_state,
        )
        .await
    }

    /// Folds an accepted commit into the session so later candidates in the
    /// same batch are planned against it.
    pub(crate) fn apply_accepted_commit(&mut self, preview: &WalCommitPayload, plan: &CommitPlan) {
        // A plan belongs to the head it was planned against, and accepting it
        // at another head would apply its deltas to a state they weren't
        // planned against.
        assert_eq!(
            plan.apply_after_seq, self.head.seq,
            "a commit plan should be accepted at the head it was planned against"
        );
        for (content_ref, entry) in inline_content_refs(preview) {
            self.accepted_pieces.insert_piece(
                &self.head.namespace_id,
                self.tail.content(content_ref).as_ref(),
                content_ref,
                entry,
                preview.committed_seq,
            );
        }
        self.accepted_rows.apply_committed_wal_record_mut(preview);
        self.head.seq = plan.assigned_seq;
    }

    fn planning_view<'v>(
        &'v self,
        authorizer: Authorizer<'v>,
        metadata: MetadataView<'v, 'v, S>,
    ) -> PlanningView<'v, S> {
        PlanningView {
            namespace_id: &self.head.namespace_id,
            authorizer,
            metadata,
        }
    }

    /// Plans each operation in order. Each write applies its rows to the
    /// commit's state at once, so a later operation reads the rows that
    /// earlier operations wrote. The first operation that fails ends the
    /// request, and the error includes that operation's index.
    ///
    /// The head is the validated source of the namespace and writer epoch:
    /// `load_publish_metadata_view` fences on epoch equality, and the batch
    /// rejects namespace mismatches before admission.
    async fn plan_commit(
        &self,
        candidate: &CommitCandidate,
        authorizer: Authorizer<'_>,
        semantic_identity: CommitFingerprint,
        base_view: MetadataView<'_, '_, S>,
        pre_state: &MetadataView<'_, '_, S>,
    ) -> Result<CommitPlan> {
        let head = &self.head;
        let request = candidate.intent();
        let committed_seq = next_public_ordinal(head.seq.0)
            .map(CommitSeq)
            .ok_or_else(|| {
                CoreError::NamespaceCorrupt(format!(
                    "the namespace head is at sequence {}, the largest sequence number, so no \
                     commit can follow it",
                    head.seq
                ))
            })?;
        let mut commit = CommitSession::new(
            base_view,
            &self.accepted_rows,
            &head.namespace_id,
            candidate,
            committed_seq,
            self.committed_at_ms,
        );
        let mut operation_indexes = Vec::new();
        let mut pieces = CommitPieces::new(self);
        let mut next_create_no = NonZeroU32::MIN;
        // Each plan assigns the request's inline values new content IDs, so
        // each commit of a value starts a new chain, even when a caller
        // publishes one candidate again after compaction drops its receipt.
        // A put of a value under the request's ID would add a piece at offset
        // 0 to a chain that the namespace may already have. The commit's
        // identity covers the bytes and not the IDs, so a retry replays.
        let new_content_ids: HashMap<&ContentId, ContentId> = candidate
            .inline_content()
            .iter()
            .map(|value| (&value.content_ref().content_id, ContentId::generate()))
            .collect();
        let inline_content: Vec<_> = candidate
            .inline_content()
            .iter()
            .map(|value| {
                value
                    .clone()
                    .with_content_id(new_content_ids[&value.content_ref().content_id].clone())
            })
            .collect();
        for value in &inline_content {
            pieces.insert_piece(
                value.content_ref(),
                &WalInlineContent {
                    content_id: value.content_ref().content_id.clone(),
                    offset: 0,
                    bytes: value.bytes().to_vec(),
                },
                committed_seq,
            );
        }
        for (index, operation) in request.operations.iter().enumerate() {
            let temporary_move = candidate
                .merge()
                .and_then(|merge| merge.temporary_moves.get(&index).copied());
            let created_inode_ids = match candidate.merge() {
                Some(merge) => {
                    let assigned = match merge.created_inode_ids.get(&index) {
                        Some(&inode_id) => Some(
                            NewInodeId::merged(&commit.view(), inode_id)
                                .await
                                .map_err(|error| error.at_operation(index))?,
                        ),
                        None => None,
                    };
                    CreatedInodeIds::Merge(assigned)
                }
                None => CreatedInodeIds::Generated {
                    next_create_no: &mut next_create_no,
                },
            };
            let mut operation_session = OperationPlanningSession {
                namespace_id: &head.namespace_id,
                authorizer,
                commit: &mut commit,
                pieces: &mut pieces,
                content_writes: self.content_writes,
                inline_content_threshold_bytes: self.inline_content_threshold_bytes,
                committed_seq,
                created_inode_ids,
                temporary_move,
            };
            operation_session
                .plan(&with_new_content_id(operation, &new_content_ids))
                .await
                .map_err(|error| error.at_operation(index))?;
            if let CreatedInodeIds::Merge(unused) = &operation_session.created_inode_ids {
                assert_eq!(
                    unused.as_ref().map(NewInodeId::inode_id),
                    None,
                    "a merge's operation {index} should create the inode that the merge assigned it"
                );
            }
            operation_indexes.resize(commit.deltas().len(), index);
        }

        let mut plan = CommitPlan {
            namespace_id: head.namespace_id.clone(),
            commit_id: request.commit_id.clone(),
            actor_id: request.actor_id.clone(),
            writer_epoch: head.writer_epoch,
            message: request.message.clone(),
            merge: candidate.merge().map(|merge| merge.record.clone()),
            semantic_identity,
            apply_after_seq: head.seq,
            assigned_seq: committed_seq,
            committed_at_ms: self.committed_at_ms,
            deltas: commit.take_deltas(),
            appended: commit
                .take_appended()
                .into_iter()
                .flat_map(|value| value.pieces)
                .collect(),
            inline_content,
        };
        self.carry_revision_layouts(
            &commit.view(),
            pre_state,
            &pieces,
            &operation_indexes,
            &mut plan,
        )
        .await?;
        Ok(plan)
    }

    async fn carry_revision_layouts(
        &self,
        view: &MetadataView<'_, '_, S>,
        before: &MetadataView<'_, '_, S>,
        pieces: &CommitPieces<'_, S>,
        operation_indexes: &[usize],
        plan: &mut CommitPlan,
    ) -> Result<()> {
        let mut first_offsets: HashMap<&ContentId, u64> = plan
            .inline_content
            .iter()
            .map(|value| (&value.content_ref().content_id, 0))
            .collect();
        for piece in &plan.appended {
            let first_offset = first_offsets
                .entry(&piece.content_id)
                .or_insert(piece.offset);
            *first_offset = (*first_offset).min(piece.offset);
        }
        let mut revision_content_ids = BTreeSet::new();
        for (delta, &index) in plan.deltas.iter_mut().zip(operation_indexes) {
            let WalDelta::AppendFileRevision {
                content_ref,
                layout,
                ..
            } = &mut delta.delta
            else {
                continue;
            };
            let earlier_revision = !revision_content_ids.insert(content_ref.content_id.clone());
            let first_offset = first_offsets.get(&content_ref.content_id).copied();
            if first_offset == Some(0) {
                *layout = None;
                continue;
            }
            if first_offset.is_some()
                && (earlier_revision || before.content_published(&content_ref.content_id).await?)
            {
                *layout = None;
                continue;
            }
            let mut prefix = content_ref.clone();
            prefix.size_bytes = first_offset.unwrap_or(content_ref.size_bytes);
            if let Some(layout) = layout
                .as_mut()
                .filter(|layout| layout.size_bytes() >= prefix.size_bytes)
            {
                cut_layout(layout, prefix.size_bytes);
            } else {
                assert!(
                    first_offset.is_none(),
                    "append planning should give fresh content `{}` a layout covering {} bytes",
                    content_ref.content_id,
                    prefix.size_bytes
                );
                let content = pieces.content(&prefix);
                *layout = Some(
                    materialize_content_layout(
                        self.content_writes,
                        view,
                        content.as_ref(),
                        &prefix,
                    )
                    .await
                    .map_err(|error| error.at_operation(index))?,
                );
            }
        }
        Ok(())
    }
}

/// Requires a merge into the namespace at `head` and `view` to pass the floor
/// rule, and each range that its record covers to start where the
/// namespace's merge index says (see [`ensure_ranges_continue`]), so that a
/// fork's commits are covered once and in order.
///
/// The floor check runs first because the range check depends on it. A base
/// compaction removes the merge index rows below the floor, so if the fork
/// point were below the floor, the fork's newest row might be gone, and the
/// range check would expect the next merge to start at the fork point.
async fn ensure_merge_is_admissible<S: ObjectStore + ?Sized>(
    view: &MetadataView<'_, '_, S>,
    head: &NamespaceReadState,
    merge: &MergeIntent,
) -> Result<()> {
    ensure_ranges_continue(
        view,
        head,
        merge.record.ranges(),
        &merge.record.source_namespace_id,
        merge.fork_point_seq,
    )
    .await
}

/// Returns `operation` with its content reference under the content ID that
/// the plan assigned the reference's inline value, or `operation` itself when
/// its reference isn't to an inline value of the request.
fn with_new_content_id<'o>(
    operation: &'o FilesystemOperation,
    new_content_ids: &HashMap<&ContentId, ContentId>,
) -> Cow<'o, FilesystemOperation> {
    let Some(content_id) = operation
        .content_ref()
        .and_then(|content_ref| new_content_ids.get(&content_ref.content_id))
    else {
        return Cow::Borrowed(operation);
    };
    let mut operation = operation.clone();
    if let Some(FileContent::Ref(content_ref)) = operation.content_mut() {
        content_ref.content_id = content_id.clone();
    }
    Cow::Owned(operation)
}

#[cfg(test)]
mod tests {
    use super::super::intent::CommitIntent;
    use super::super::intent::FilesystemOperation;
    use super::*;
    use crate::commit::engine::CommitCandidate;
    use crate::error::{CoreError, ErrorCode};
    use crate::storage::content_admission::PreparedContent;
    use crate::test_support::WriterAt;
    use loonfs_objectstore::local_fs_store::LocalFsStore;
    use loonfs_types::{
        AbsolutePath, CommitId, CommitPrecondition, DeleteDirectoryBehavior, DestinationBehavior,
        NamespaceId, ROOT_INODE_ID,
    };
    use std::assert_matches;

    fn test_context() -> WriterAt {
        crate::test_support::writer_at("writer", 1)
    }

    async fn setup_namespace() -> (tempfile::TempDir, LocalFsStore, NamespaceId, WriterAt) {
        crate::test_support::created_namespace("demo", test_context()).await
    }

    fn put_file_intent(
        commit_id: &str,
        absolute_path: &str,
        content_ref: loonfs_types::ContentRef,
        behavior: DestinationBehavior,
    ) -> CommitIntent {
        CommitIntent::single(
            CommitId::parse(commit_id).expect("valid commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse(absolute_path).expect("path"),
                content: loonfs_types::FileContent::Ref(content_ref),
                behavior,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        )
    }

    fn put_file_candidate(
        commit_id: &str,
        absolute_path: &str,
        content_ref: loonfs_types::ContentRef,
    ) -> CommitCandidate {
        let admission = PreparedContent::for_durable_content_write(
            NamespaceId::parse("demo").expect("valid namespace id"),
            content_ref.clone(),
        );
        CommitCandidate::prepared(
            put_file_intent(
                commit_id,
                absolute_path,
                content_ref,
                DestinationBehavior::NoReplace,
            ),
            vec![admission],
        )
    }

    fn create_directory_candidate(commit_id: &str, absolute_path: &str) -> CommitCandidate {
        CommitCandidate::new(CommitIntent::single(
            CommitId::parse(commit_id).expect("valid commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::CreateDirectory {
                path: AbsolutePath::parse(absolute_path).expect("path"),
                parents: false,
            },
        ))
    }

    fn candidate_that_creates_then_fails(commit_id: &str) -> CommitCandidate {
        CommitCandidate::new(CommitIntent {
            preconditions: Vec::new(),
            commit_id: CommitId::parse(commit_id).expect("valid commit id"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations: vec![
                FilesystemOperation::CreateDirectory {
                    path: AbsolutePath::parse("/discarded").expect("path"),
                    parents: false,
                },
                FilesystemOperation::DeletePath {
                    path: AbsolutePath::parse("/missing").expect("path"),
                    behavior: DeleteDirectoryBehavior::NonRecursive,
                    expected_inode_id: None,
                },
            ],
        })
    }

    fn test_fingerprint() -> CommitFingerprint {
        loonfs_test_support::ids::commit_fingerprint("test")
    }

    #[tokio::test]
    async fn preconditions_change_only_the_fingerprint_in_the_wal_payload() {
        use super::super::planner::commit_fingerprint;
        use crate::commit::wal_payload_from_commit_plan;

        let (_temp_dir, store, namespace_id, _) = setup_namespace().await;
        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let view = namespace.load_current_metadata_view().await.expect("view");
        let request = create_directory_candidate("wal", "/docs").intent().clone();
        let mut payloads = Vec::new();
        for preconditions in [
            Vec::new(),
            vec![CommitPrecondition::NamespaceHead {
                expected_head_seq: view.head().seq,
            }],
        ] {
            let request = request.clone().preconditions(preconditions);
            let content_writes = crate::test_support::content_writes();
            let session = PublishPlanningSession::new(
                view.head(),
                view.wal_tail(),
                view.metadata_view(),
                ContentWrites::new(&namespace.store, &content_writes, view.head()),
                namespace.inline_content_threshold_bytes,
                1,
            );
            let plan = session
                .prepare_commit(
                    &CommitCandidate::new(request.clone()),
                    Authorizer::Service,
                    commit_fingerprint(&namespace_id, &request, &std::collections::BTreeMap::new()),
                )
                .await
                .expect("plan");
            payloads.push(wal_payload_from_commit_plan(&plan));
        }
        assert_ne!(
            payloads[0].semantic_commit_fingerprint,
            payloads[1].semantic_commit_fingerprint
        );
        payloads[1].semantic_commit_fingerprint = payloads[0].semantic_commit_fingerprint.clone();
        // Each plan generates its own ID for the new directory, so the second
        // plan's ID is replaced with the first's before the comparison.
        let created = |payload: &WalCommitPayload| match payload.deltas.first().map(|d| &d.delta) {
            Some(WalDelta::CreateInode { inode_id, .. }) => *inode_id,
            other => panic!("expected the directory's creation first, got {other:?}"),
        };
        let first_id = created(&payloads[0]);
        assert_ne!(first_id, created(&payloads[1]));
        for delta in &mut payloads[1].deltas {
            match &mut delta.delta {
                WalDelta::CreateInode { inode_id, .. } => *inode_id = first_id,
                WalDelta::BindDirentry { child_inode_id, .. } => *child_inode_id = first_id,
                other => panic!("unexpected delta {other:?}"),
            }
        }
        assert_eq!(payloads[0], payloads[1]);
    }

    #[tokio::test]
    async fn second_plan_in_a_session_hits_the_durable_cache() {
        let (_temp_dir, store, namespace_id, context) = setup_namespace().await;
        let staged = crate::test_support::namespace_store(&store, &namespace_id)
            .store_bytes_as_content(b"hello")
            .await
            .expect("stage");
        // Durable parent directory so the walks touch manifest-backed state.
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .publish_candidates(vec![put_file_candidate(
                "seed-docs",
                "/docs/seed.txt",
                staged.content_ref().clone(),
            )])
            .await
            .remove(0)
            .expect("seed publish");

        let namespace = crate::test_support::namespace_store(&store, &namespace_id);
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");
        let content_writes = crate::test_support::content_writes();
        let session = PublishPlanningSession::new(
            view.head(),
            view.wal_tail(),
            view.metadata_view(),
            ContentWrites::new(&namespace.store, &content_writes, view.head()),
            namespace.inline_content_threshold_bytes,
            1,
        );

        let first_request = CommitIntent::single(
            CommitId::parse("plan-a").expect("valid commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/docs/a.txt").expect("path"),
                content: loonfs_types::FileContent::Ref(staged.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        );
        session
            .prepare_commit(
                &CommitCandidate::new(first_request.clone()),
                Authorizer::Service,
                test_fingerprint(),
            )
            .await
            .expect("first plan");
        let after_first = session.durable_cache().stats();

        let second_request = CommitIntent::single(
            CommitId::parse("plan-b").expect("valid commit id"),
            loonfs_test_support::test_actor(),
            None,
            FilesystemOperation::PutFile {
                path: AbsolutePath::parse("/docs/b.txt").expect("path"),
                content: loonfs_types::FileContent::Ref(staged.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
        );
        session
            .prepare_commit(
                &CommitCandidate::new(second_request.clone()),
                Authorizer::Service,
                test_fingerprint(),
            )
            .await
            .expect("second plan");
        let after_second = session.durable_cache().stats();

        assert!(
            after_second.hits > after_first.hits,
            "second plan should reuse durable lookups from the first: {after_first:?} -> {after_second:?}"
        );
        assert!(
            after_second.misses < after_first.misses * 2,
            "shared path components should not re-scan per plan: {after_first:?} -> {after_second:?}"
        );
    }

    /// Planning a replace reads the revision and the binding of the file that
    /// its walk of the path resolved without reading the file's inode row or
    /// its bindings by child, as a stat of the path reads neither.
    #[tokio::test]
    async fn planning_a_replace_reads_no_inode_or_child_binding_row_of_the_resolved_file() {
        let directory = tempfile::tempdir().expect("tempdir");
        let store = loonfs_test_support::stores::RecordingStore::metadata_segments(
            LocalFsStore::new(directory.path()).expect("store"),
        );
        let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
        let fixture =
            crate::test_support::NamespaceFixture::new(&store, &namespace_id, &test_context());
        fixture.create().await.expect("bootstrap");
        fixture
            .write_file_bytes("/docs/a.txt", b"one", None)
            .await
            .expect("write file");
        fixture.folded_manifest().await.expect("fold the tail");

        let namespace =
            crate::test_support::namespace_store_with_segment_cache(&store, &namespace_id);
        let skipped_segments: BTreeSet<String> = namespace
            .load_current_manifest()
            .await
            .expect("manifest")
            .payload()
            .runs
            .iter()
            .flat_map(|run| &run.segments)
            .filter(|segment| {
                matches!(
                    segment.family,
                    loonfs_types::format::manifest::MetadataRowFamily::Inodes
                        | loonfs_types::format::manifest::MetadataRowFamily::DirentryBindingsByChild
                )
            })
            .map(loonfs_objectstore::keys::metadata_segment_object_key)
            .collect();
        assert_eq!(skipped_segments.len(), 2);
        let staged = namespace
            .store_bytes_as_content(b"two")
            .await
            .expect("stage");
        let view = namespace
            .load_current_metadata_view()
            .await
            .expect("load metadata view");
        let content_writes = crate::test_support::content_writes();
        let session = PublishPlanningSession::new(
            view.head(),
            view.wal_tail(),
            view.metadata_view(),
            ContentWrites::new(&namespace.store, &content_writes, view.head()),
            namespace.inline_content_threshold_bytes,
            1,
        );
        store.reset();
        session
            .prepare_commit(
                &CommitCandidate::prepared(
                    put_file_intent(
                        "replace",
                        "/docs/a.txt",
                        staged.content_ref().clone(),
                        DestinationBehavior::Replace,
                    ),
                    vec![PreparedContent::for_durable_content_write(
                        namespace_id.clone(),
                        staged.content_ref().clone(),
                    )],
                ),
                Authorizer::Service,
                test_fingerprint(),
            )
            .await
            .expect("plan the replace");
        let reads = store.take_get_keys();
        assert!(
            reads.iter().all(|key| !skipped_segments.contains(key)),
            "planning a replace read an inode or child binding segment: {reads:?}"
        );
    }

    #[tokio::test]
    async fn batch_creates_under_one_new_parent_share_session_state() {
        let (_temp_dir, store, namespace_id, context) = setup_namespace().await;
        let staged = crate::test_support::namespace_store(&store, &namespace_id)
            .store_bytes_as_content(b"hello")
            .await
            .expect("stage");

        let results = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .publish_candidates(vec![
                put_file_candidate("create-wide-a", "/wide/a.txt", staged.content_ref().clone()),
                put_file_candidate("create-wide-b", "/wide/b.txt", staged.content_ref().clone()),
            ])
            .await;

        let first = results[0].as_ref().expect("first create succeeds");
        let second = results[1].as_ref().expect("second create succeeds");
        assert!(second.committed_seq > first.committed_seq);

        let mut ids = std::collections::BTreeSet::new();
        for path in ["/wide", "/wide/a.txt", "/wide/b.txt"] {
            let inode_id = crate::test_support::visible_inode_id(&store, &namespace_id, path).await;
            assert_ne!(inode_id, ROOT_INODE_ID, "{path} has a generated ID");
            assert!(ids.insert(inode_id), "{path} has its own ID");
        }
    }

    #[tokio::test]
    async fn a_rejected_candidate_leaves_no_inode_in_either_order() {
        for rejected_first in [false, true] {
            let (_temp_dir, store, namespace_id, context) = setup_namespace().await;
            let accepted = create_directory_candidate("accept", "/kept");
            let rejected = candidate_that_creates_then_fails("reject");
            let (candidates, accepted_index) = if rejected_first {
                (vec![rejected, accepted], 1)
            } else {
                (vec![accepted, rejected], 0)
            };

            let results =
                crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
                    .publish_candidates(candidates)
                    .await;

            results[accepted_index]
                .as_ref()
                .expect("the directory candidate is accepted");
            results[1 - accepted_index]
                .as_ref()
                .expect_err("the failing candidate is rejected");
            assert_ne!(
                crate::test_support::visible_inode_id(&store, &namespace_id, "/kept").await,
                ROOT_INODE_ID
            );
            let error = crate::test_support::namespace_store(&store, &namespace_id)
                .load_current_metadata_view()
                .await
                .expect("load view")
                .resolve_path(
                    "/discarded",
                    loonfs_types::options::AttributeInclusion::Omit,
                    &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
                )
                .await
                .expect_err("the rejected candidate's directory doesn't exist");
            assert_matches!(error, CoreError::PathNotFound(_));
        }
    }

    #[tokio::test]
    async fn duplicate_no_replace_put_in_one_batch_is_destination_exists() {
        let (_temp_dir, store, namespace_id, context) = setup_namespace().await;
        let staged = crate::test_support::namespace_store(&store, &namespace_id)
            .store_bytes_as_content(b"hello")
            .await
            .expect("stage");

        let results = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .publish_candidates(vec![
                put_file_candidate(
                    "create-a-first",
                    "/docs/a.txt",
                    staged.content_ref().clone(),
                ),
                put_file_candidate(
                    "create-a-second",
                    "/docs/a.txt",
                    staged.content_ref().clone(),
                ),
            ])
            .await;

        results[0].as_ref().expect("first create succeeds");
        let error = results[1].as_ref().expect_err("duplicate create rejected");
        assert_eq!(error.code(), ErrorCode::PathConflict);
        assert_matches!(
            error,
            CoreError::FailedOperation { operation_index: 0, error: source }
            if matches!(source.as_ref(), CoreError::DestinationExists { .. })
        );
    }

    #[tokio::test]
    async fn create_then_delete_in_one_batch_respects_candidate_order() {
        let (_temp_dir, store, namespace_id, context) = setup_namespace().await;
        let staged = crate::test_support::namespace_store(&store, &namespace_id)
            .store_bytes_as_content(b"hello")
            .await
            .expect("stage");

        let results = crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .publish_candidates(vec![
                put_file_candidate(
                    "create-doomed",
                    "/docs/doomed.txt",
                    staged.content_ref().clone(),
                ),
                CommitCandidate::new(CommitIntent::single(
                    CommitId::parse("delete-doomed").expect("valid commit id"),
                    loonfs_test_support::test_actor(),
                    None,
                    FilesystemOperation::DeletePath {
                        path: AbsolutePath::parse("/docs/doomed.txt").expect("path"),
                        behavior: DeleteDirectoryBehavior::NonRecursive,
                        expected_inode_id: None,
                    },
                )),
            ])
            .await;

        results[0].as_ref().expect("create succeeds");
        results[1]
            .as_ref()
            .expect("delete sees the create from the same batch");

        crate::test_support::namespace_store(&store, &namespace_id)
            .load_current_metadata_view()
            .await
            .expect("load view")
            .resolve_path(
                "/docs/doomed.txt",
                loonfs_types::options::AttributeInclusion::Omit,
                &crate::authorize::ReadAccess::live(crate::authorize::Authorizer::Service),
            )
            .await
            .expect_err("deleted file is no longer visible");
    }
}
