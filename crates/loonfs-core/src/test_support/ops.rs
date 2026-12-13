//! Namespace creation and individual path mutations for tests, as methods of
//! [`NamespaceFixture`], and the test hooks of [`NamespaceStore`] that write
//! below the commit path.

use super::NamespaceFixture;
use crate::commit::engine::{CommitCandidate, RecordedCommit};
use crate::error::{CoreError, Result};
use crate::namespace::store::NamespaceStore;
use crate::path::mutation_path::parse_mutation_path;
use crate::path::write::{CommitIntent, FilesystemOperation};
use crate::storage::content_admission::PreparedContent;
use crate::wal::settle_publish_attempt;
use loonfs_objectstore::{ObjectStore, PutMode};
use loonfs_types::format::wal::{
    encode_wal_object_envelope_zstd, WalCommitDelta, WalCommitPayload, WalCommits, WalDelta,
    WalInlineContent, WalObjectBody, WalObjectPayload,
};
use loonfs_types::{
    AbsolutePath, AccessGrants, ActorId, Commit, CommitId, CommitSeq, ContentId,
    DeleteDirectoryBehavior, DestinationBehavior, NamespaceMetadata, RevisionNo,
};

/// The actor every test commit records. It's the actor that
/// `loonfs_test_support::test_actor` returns, spelled here because the
/// `test-support` feature can't depend on that unpublished crate.
fn test_actor() -> ActorId {
    ActorId::parse("test-actor").expect("the test actor id should parse")
}

impl<S: ObjectStore + Clone> NamespaceFixture<S> {
    /// Creates the namespace with the default options.
    pub async fn create(&self) -> Result<NamespaceMetadata> {
        self.create_with_options(&loonfs_types::options::CreateNamespaceOptions::default())
            .await
    }

    /// Creates the namespace with `options`.
    pub async fn create_with_options(
        &self,
        options: &loonfs_types::options::CreateNamespaceOptions,
    ) -> Result<NamespaceMetadata> {
        self.engine()
            .bootstrap_namespace(&test_actor(), options)
            .await
    }

    /// Sets the root's access row to `grants` with an `update_access` commit
    /// in the service context, as an application sets a new namespace's
    /// first administrators.
    pub async fn set_root_access(&self, grants: AccessGrants) -> Result<Commit> {
        self.submit_operation(
            CommitId::generate(),
            FilesystemOperation::UpdateAccess {
                path: AbsolutePath::root(),
                boundary: false,
                grants,
                expected_inode_id: None,
                expected_access_revision_no: None,
            },
            Vec::new(),
        )
        .await
    }

    /// Publishes `candidates` as [`Self::publish_recorded_candidates`] does,
    /// and returns each commit without its conflict report.
    pub async fn publish_candidates(
        &self,
        candidates: Vec<CommitCandidate>,
    ) -> Vec<Result<Commit>> {
        self.publish_recorded_candidates(candidates)
            .await
            .into_iter()
            .map(|result| result.map(|recorded| recorded.into_commit()))
            .collect()
    }

    /// Publishes `candidates` as one batch through the fixture's writer
    /// session, and publishes again each candidate whose attempt the store
    /// settled as retryable, until every candidate settles or the attempts
    /// run out. The attempts share one clock.
    pub async fn publish_recorded_candidates(
        &self,
        candidates: Vec<CommitCandidate>,
    ) -> Vec<Result<RecordedCommit>> {
        let mut engine = self.session().await;
        let clock = self.namespace.start_clock();
        let mut results = vec![None; candidates.len()];
        let mut pending: Vec<_> = candidates.into_iter().enumerate().collect();
        for _ in 0..crate::limits::MAX_CONTENTION_ATTEMPTS {
            let (indices, attempted): (Vec<_>, Vec<_>) = pending.into_iter().unzip();
            let observed = engine.publish_batch_alone(&attempted, &clock).await.results;
            pending =
                settle_publish_attempt(&mut results, indices.into_iter().zip(attempted), observed);
            if pending.is_empty() {
                break;
            }
        }
        results
            .into_iter()
            .map(|result| result.expect("each candidate should receive a publication result"))
            .collect()
    }

    /// Publishes one operation as a whole request with `prepared_content`:
    /// one operation, one commit ID, no message.
    pub async fn submit_operation(
        &self,
        commit_id: CommitId,
        operation: FilesystemOperation,
        prepared_content: Vec<PreparedContent>,
    ) -> Result<Commit> {
        let request = CommitIntent::single(commit_id, test_actor(), None, operation);
        let candidate = if prepared_content.is_empty() {
            CommitCandidate::new(request)
        } else {
            CommitCandidate::prepared(request, prepared_content)
        };
        let mut results = self.publish_candidates(vec![candidate]).await;
        assert_eq!(
            results.len(),
            1,
            "a single-candidate batch should return one result"
        );
        results
            .pop()
            .expect("a single-candidate batch should hold one result")
    }

    /// Stages `bytes` as content and puts them at `absolute_path` with
    /// `behavior`, under `commit_id` or a new commit ID.
    pub async fn put_file(
        &self,
        absolute_path: &str,
        bytes: &[u8],
        behavior: DestinationBehavior,
        commit_id: Option<&CommitId>,
    ) -> Result<Commit> {
        let prepared_content = self
            .store_file_bytes_before_metadata_publish(absolute_path, bytes, ContentId::generate())
            .await?;
        let content_ref = prepared_content.content_ref().clone();
        self.submit_operation(
            normalized_commit_id(commit_id),
            FilesystemOperation::PutFile {
                path: parse_mutation_path(absolute_path)?,
                content: loonfs_types::FileContent::Ref(content_ref),
                behavior,
                expected_inode_id: None,
                expected_revision_no: None,
            },
            vec![prepared_content],
        )
        .await
    }

    /// Puts `bytes` at `absolute_path`, replacing any file there.
    pub async fn write_file_bytes(
        &self,
        absolute_path: &str,
        bytes: &[u8],
        commit_id: Option<&CommitId>,
    ) -> Result<Commit> {
        self.put_file(
            absolute_path,
            bytes,
            DestinationBehavior::Replace,
            commit_id,
        )
        .await
    }

    /// Puts `bytes` at `absolute_path` as the content object of `content_id`,
    /// replacing any file there.
    pub async fn write_file_bytes_with_content_id(
        &self,
        absolute_path: &str,
        bytes: &[u8],
        content_id: ContentId,
    ) -> Result<Commit> {
        let prepared_content = self
            .store_file_bytes_before_metadata_publish(absolute_path, bytes, content_id)
            .await?;
        let content_ref = prepared_content.content_ref().clone();
        self.submit_operation(
            CommitId::generate(),
            FilesystemOperation::PutFile {
                path: parse_mutation_path(absolute_path)?,
                content: loonfs_types::FileContent::Ref(content_ref),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            },
            vec![prepared_content],
        )
        .await
    }

    /// Writes several files in one commit, for fixtures that need many rows but
    /// not a commit per row.
    pub async fn write_files_bytes(
        &self,
        absolute_paths: &[String],
        bytes: &[u8],
    ) -> Result<Commit> {
        let mut operations = Vec::with_capacity(absolute_paths.len());
        let mut prepared = Vec::with_capacity(absolute_paths.len());
        for absolute_path in absolute_paths {
            let content = self
                .store_file_bytes_before_metadata_publish(
                    absolute_path,
                    bytes,
                    ContentId::generate(),
                )
                .await?;
            operations.push(FilesystemOperation::PutFile {
                path: parse_mutation_path(absolute_path)?,
                content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
                behavior: DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            });
            prepared.push(content);
        }
        let request = CommitIntent {
            commit_id: CommitId::generate(),
            actor_id: test_actor(),
            subject: None,
            message: None,
            operations,
            preconditions: Vec::new(),
        };
        self.publish_candidates(vec![CommitCandidate::prepared(request, prepared)])
            .await
            .pop()
            .expect("single-candidate batch should hold exactly one result")
    }

    /// Deletes `absolute_path`, recursively for a directory.
    pub async fn delete_path(
        &self,
        absolute_path: &str,
        commit_id: Option<&CommitId>,
    ) -> Result<Commit> {
        self.submit_operation(
            normalized_commit_id(commit_id),
            FilesystemOperation::DeletePath {
                path: parse_mutation_path(absolute_path)?,
                behavior: DeleteDirectoryBehavior::Recursive,
                expected_inode_id: None,
            },
            Vec::new(),
        )
        .await
    }

    /// Moves `source_path` to `destination_path`, which must not exist.
    pub async fn move_path(
        &self,
        source_path: &str,
        destination_path: &str,
        commit_id: Option<&CommitId>,
    ) -> Result<Commit> {
        self.submit_operation(
            normalized_commit_id(commit_id),
            FilesystemOperation::MovePath {
                source_path: parse_mutation_path(source_path)?,
                destination_path: parse_mutation_path(destination_path)?,
                precondition: loonfs_types::DestinationPrecondition {
                    behavior: DestinationBehavior::NoReplace,
                    expected_inode_id: None,
                    expected_revision_no: None,
                },
            },
            Vec::new(),
        )
        .await
    }

    /// Restores revision `source_revision_no` of the file at `absolute_path`.
    pub async fn restore_file_revision(
        &self,
        absolute_path: &str,
        source_revision_no: RevisionNo,
        commit_id: Option<&CommitId>,
    ) -> Result<Commit> {
        self.submit_operation(
            normalized_commit_id(commit_id),
            FilesystemOperation::RestoreRevision {
                path: parse_mutation_path(absolute_path)?,
                source_revision_no,
            },
            Vec::new(),
        )
        .await
    }

    /// Appends one small commit per WAL object through the fixture's writer
    /// session, without folding the tail.
    pub async fn append_wal_objects(&self, count: u64) -> Result<()> {
        let mut engine = self.session().await;
        for _ in 0..count {
            let commit_id = CommitId::generate();
            let path = AbsolutePath::parse(format!("/wal-tail-{commit_id}"))
                .expect("a generated WAL-tail test path should parse");
            let request = CommitIntent::single(
                commit_id,
                ActorId::loonfs(),
                None,
                FilesystemOperation::CreateDirectory {
                    path,
                    parents: false,
                },
            );
            let mut results = engine
                .publish_batch_alone(
                    vec![CommitCandidate::new(request)],
                    &self.namespace.start_clock(),
                )
                .await
                .results;
            assert_eq!(
                results.len(),
                1,
                "a single-candidate test publish should return one result"
            );
            results
                .pop()
                .expect("a single-candidate test publish should hold one result")?;
        }
        Ok(())
    }
}

fn normalized_commit_id(commit_id: Option<&CommitId>) -> CommitId {
    commit_id.cloned().unwrap_or_else(CommitId::generate)
}

impl<S: ObjectStore> NamespaceStore<S> {
    /// Publishes `deltas` and `inline_content` as one commit in the next WAL
    /// object, without planning, so a test controls the exact deltas and
    /// pieces. Each delta is its own operation, and its position in `deltas`
    /// is both its operation index and its delta index. A test hook.
    #[allow(
        clippy::disallowed_methods,
        reason = "a test writes the next numbered WAL object directly"
    )]
    pub async fn append_wal_commit(
        &self,
        deltas: Vec<WalDelta>,
        inline_content: Vec<WalInlineContent>,
    ) -> Result<CommitSeq> {
        let head = self.load_read_state().await?;
        let committed_seq = CommitSeq(head.seq.0 + 1);
        let wal_no = loonfs_types::WalNo(head.wal_no.0 + 1);
        let payload = WalObjectPayload {
            namespace_id: self.namespace_id.clone(),
            wal_no,
            writer_epoch: head.writer_epoch,
            head_seq: committed_seq,
            body: WalObjectBody::Commits(
                WalCommits::new(vec![WalCommitPayload {
                    committed_seq,
                    commit_id: CommitId::generate(),
                    committed_by: test_actor(),
                    semantic_commit_fingerprint: serde_json::from_str(&format!(
                        r#""v1:sha256:{:064x}""#,
                        committed_seq.0
                    ))
                    .expect("fingerprint"),
                    committed_at_ms: 0,
                    message: None,
                    merge: None,
                    deltas: (0_u32..)
                        .zip(deltas)
                        .map(|(index, delta)| WalCommitDelta {
                            semantic_operation_index: index,
                            delta_index: index,
                            delta,
                        })
                        .collect(),
                    inline_content,
                }])
                .expect("commits"),
            ),
        };
        let object =
            encode_wal_object_envelope_zstd(payload).expect("a test WAL object should encode");
        let key = loonfs_objectstore::keys::wal_object(&self.namespace_id, &wal_no);
        self.store
            .put(&key, object.into_bytes().into(), PutMode::CreateIfAbsent)
            .await
            .map_err(|error| CoreError::store(&key, &error))?;
        Ok(committed_seq)
    }
}

impl<S: ObjectStore + Clone> NamespaceFixture<S> {
    /// Advances the retention floor toward `target` through the fixture's
    /// writer session, for a test of core without a runtime (format spec,
    /// "Advancing the retention floor").
    ///
    /// The advance plans the floor from the current manifest's floor, and
    /// returns that floor when the floor would not move. Otherwise, the
    /// session checks the segments of the manifest it planned from, folds
    /// the WAL tail as an ordinary fold, and then publishes the manifest of
    /// the fold of what arrived with the raised floor (see
    /// [`NamespaceCommitEngine::advance_retention_floor_alone`](crate::publish::NamespaceCommitEngine::advance_retention_floor_alone)).
    pub async fn advance_retention_floor(
        &self,
        target: loonfs_types::RetentionTarget,
    ) -> Result<loonfs_types::AdvanceRetentionResponse> {
        let planned = &self
            .namespace
            .load_live_basis(crate::test_support::observed_now())
            .await?
            .into_manifest();
        let plan = self
            .namespace
            .plan_retention_floor(planned, crate::manifest::RetentionTail::Unread, target)
            .await?;
        let retention_floor_seq = match plan.floor {
            crate::manifest::PlannedFloor::Stays(retention_floor_seq) => retention_floor_seq,
            crate::manifest::PlannedFloor::Moves(floor) => {
                self.session()
                    .await
                    .advance_retention_floor_alone(planned, floor)
                    .await?
                    .value
            }
        };
        Ok(loonfs_types::AdvanceRetentionResponse {
            namespace_id: self.namespace.namespace_id.clone(),
            retention_floor_seq,
            next_due_at_ms: plan.next_advance_at_ms,
        })
    }
}
