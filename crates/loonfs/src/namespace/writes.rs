//! The writable [`Namespace`] handle's path mutations and commits, and the
//! publication pipeline they go through.

use crate::publish::{CommitCandidate, CommitIntent, FilesystemOperation, PreparedContent};
use crate::trace::{self, operation_span};
use crate::ByteStream;
use crate::Result;
use crate::{
    AccessState, ActorId, AppendFileOptions, AttributeChanges, Commit, CommitOptions, CommitSeq,
    CopyOptions, CreateDirectoryOptions, DeleteOptions, InodeId, MoveOptions, PutFileOptions,
    RestoreDeletedOptions, RevisionNo, UpdateAccessOptions, UpdateAttributesOptions,
};
use crate::{Namespace, Writable};

use loonfs_types::u64_from_usize;
use loonfs_types::FileContent;

fn single_operation(
    actor: &ActorId,
    commit: &CommitOptions,
    operation: FilesystemOperation,
) -> CommitIntent {
    CommitIntent::single(
        commit.commit_id_or_generate(),
        actor.clone(),
        commit.message.clone(),
        operation,
    )
    .preconditions(commit.preconditions.clone())
}

impl Namespace<Writable> {
    /// Writes file bytes to a path, refusing to replace an existing file.
    pub async fn put_file(&self, absolute_path: &str, bytes: &[u8]) -> Result<Commit> {
        self.put_file_with_options(absolute_path, bytes, &PutFileOptions::default())
            .await
    }

    /// Writes file bytes to a path.
    ///
    /// Content at or under the configured inline threshold is prepared inline
    /// and identified by its bytes. A rerun with the same bytes and commit ID
    /// replays. Larger content stages, so a rerun conflicts. At every size,
    /// retain [`Self::prepare_content`]'s result and retry with
    /// [`Self::put_file_prepared_with_options`], the same commit ID, and
    /// unchanged options.
    pub async fn put_file_with_options(
        &self,
        absolute_path: &str,
        bytes: &[u8],
        options: &PutFileOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(
                self.core,
                "put_file",
                self.namespace_id,
                payload_class = trace::payload_class(u64_from_usize(bytes.len()))
            ),
            async {
                let actor = self.core.mutation_actor()?;
                let prepared_content = self.prepare_content_inner(bytes).await?;
                self.put_file_prepared_inner(absolute_path, prepared_content, actor, options)
                    .await
            },
        )
        .await
    }

    /// Writes a file from a payload read once from its source, refusing to
    /// replace an existing file.
    pub async fn put_file_stream(&self, absolute_path: &str, body: ByteStream) -> Result<Commit> {
        self.put_file_stream_with_options(absolute_path, body, &PutFileOptions::default())
            .await
    }

    /// Writes a file from a payload read once from its source.
    ///
    /// Content at or under the configured inline threshold is prepared inline
    /// and identified by its bytes. A rerun with the same bytes and commit ID
    /// replays. Larger content stages, so a rerun conflicts. At every size,
    /// retain [`Self::prepare_content_stream`]'s result and retry with
    /// [`Self::put_file_prepared_with_options`], the same commit ID, and
    /// unchanged options.
    pub async fn put_file_stream_with_options(
        &self,
        absolute_path: &str,
        body: ByteStream,
        options: &PutFileOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(
                self.core,
                "put_file_stream",
                self.namespace_id,
                payload_class = "streamed"
            ),
            async {
                let actor = self.core.mutation_actor()?;
                let prepared_content = self.prepare_content_stream_inner(body).await?;
                self.put_file_prepared_inner(absolute_path, prepared_content, actor, options)
                    .await
            },
        )
        .await
    }

    /// Publishes a file revision from already-prepared content, refusing to
    /// replace an existing file.
    pub async fn put_file_prepared(
        &self,
        absolute_path: &str,
        prepared_content: PreparedContent,
    ) -> Result<Commit> {
        self.put_file_prepared_with_options(
            absolute_path,
            prepared_content,
            &PutFileOptions::default(),
        )
        .await
    }

    /// Publishes a file revision from already-prepared content.
    ///
    /// Inline content travels in the commit's WAL object, under a content ID
    /// that the commit assigns, so each put of one prepared inline value
    /// starts a new chain. `options.behavior` selects create-only or replace
    /// semantics. Retry with a clone of the prepared content, the same
    /// explicit `options.commit.commit_id`, and unchanged options. A missing
    /// commit ID generates a new one on each call. Replay is bounded by the
    /// namespace's receipt retention horizon.
    pub async fn put_file_prepared_with_options(
        &self,
        absolute_path: &str,
        prepared_content: PreparedContent,
        options: &PutFileOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(
                self.core,
                "put_file_prepared",
                self.namespace_id,
                payload_class = trace::payload_class(prepared_content.content_ref().size_bytes)
            ),
            self.put_file_prepared_inner(
                absolute_path,
                prepared_content,
                self.core.mutation_actor()?,
                options,
            ),
        )
        .await
    }

    async fn put_file_prepared_inner(
        &self,
        absolute_path: &str,
        prepared_content: PreparedContent,
        actor: &ActorId,
        options: &PutFileOptions,
    ) -> Result<Commit> {
        let operation = FilesystemOperation::put_file(
            loonfs_core::path::parse_mutation_path(absolute_path)?,
            FileContent::Ref(prepared_content.content_ref().clone()),
            options,
        );
        self.commit_prepared_one(actor, &options.commit, operation, prepared_content)
            .await
    }

    /// Adds bytes to the end of a file as its next revision.
    pub async fn append_file(&self, absolute_path: &str, bytes: &[u8]) -> Result<Commit> {
        self.append_file_with_options(absolute_path, bytes, &AppendFileOptions::default())
            .await
    }

    /// Adds bytes to the end of a file as its next revision.
    ///
    /// The path must name a visible file. The commit includes the bytes, from
    /// 1 byte to 256 KiB. Without a guard, concurrent appends apply in commit
    /// order, each to the result of the one before. A rerun with the same
    /// bytes and commit ID replays.
    pub async fn append_file_with_options(
        &self,
        absolute_path: &str,
        bytes: &[u8],
        options: &AppendFileOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(
                self.core,
                "append_file",
                self.namespace_id,
                payload_class = trace::payload_class(u64_from_usize(bytes.len()))
            ),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::append_file(
                    loonfs_core::path::parse_mutation_path(absolute_path)?,
                    bytes.to_vec(),
                    options,
                ),
            ),
        )
        .await
    }

    /// Creates a directory at an absolute path, failing when its parent is missing.
    pub async fn create_directory(&self, absolute_path: &str) -> Result<Commit> {
        self.create_directory_with_options(absolute_path, &CreateDirectoryOptions::default())
            .await
    }

    /// Creates a directory at an absolute path.
    pub async fn create_directory_with_options(
        &self,
        absolute_path: &str,
        options: &CreateDirectoryOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "create_directory", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::create_directory(
                    loonfs_core::path::parse_mutation_path(absolute_path)?,
                    options,
                ),
            ),
        )
        .await
    }

    /// Deletes a file or empty directory path.
    pub async fn delete_path(&self, absolute_path: &str) -> Result<Commit> {
        self.delete_path_with_options(absolute_path, &DeleteOptions::default())
            .await
    }

    /// Deletes a file or directory path.
    ///
    /// Deletion is tombstone-first: the commit hides the path without erasing
    /// history. Physical reclamation is explicit garbage collection: nothing
    /// collects unless an operator asks, through `Maintenance::gc` or a
    /// maintenance scheduler that opted in.
    pub async fn delete_path_with_options(
        &self,
        absolute_path: &str,
        options: &DeleteOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "delete_path", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::delete_path(
                    loonfs_core::path::parse_mutation_path(absolute_path)?,
                    options,
                ),
            ),
        )
        .await
    }

    /// Moves a path within the same namespace, refusing to replace the
    /// destination.
    pub async fn move_path(&self, source_path: &str, destination_path: &str) -> Result<Commit> {
        self.move_path_with_options(source_path, destination_path, &MoveOptions::default())
            .await
    }

    /// Moves a path within the same namespace.
    pub async fn move_path_with_options(
        &self,
        source_path: &str,
        destination_path: &str,
        options: &MoveOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "move_path", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::move_path(
                    loonfs_core::path::parse_mutation_path(source_path)?,
                    loonfs_core::path::parse_mutation_path(destination_path)?,
                    options,
                ),
            ),
        )
        .await
    }

    /// Copies a file to a new path in the same namespace, refusing to replace
    /// the destination.
    pub async fn copy_path(&self, source_path: &str, destination_path: &str) -> Result<Commit> {
        self.copy_path_with_options(source_path, destination_path, &CopyOptions::default())
            .await
    }

    /// Copies a file to a new path in the same namespace. The new file
    /// reuses the source revision's content reference: no bytes are copied.
    pub async fn copy_path_with_options(
        &self,
        source_path: &str,
        destination_path: &str,
        options: &CopyOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "copy_path", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::copy_path(
                    loonfs_core::path::parse_mutation_path(source_path)?,
                    loonfs_core::path::parse_mutation_path(destination_path)?,
                    options,
                ),
            ),
        )
        .await
    }

    /// Restores a prior file revision by appending a new current revision.
    pub async fn restore_revision(
        &self,
        absolute_path: &str,
        source_revision_no: RevisionNo,
    ) -> Result<Commit> {
        self.restore_revision_with_options(
            absolute_path,
            source_revision_no,
            &CommitOptions::default(),
        )
        .await
    }

    /// Restores a prior file revision by appending a new current revision,
    /// under the given commit settings.
    pub async fn restore_revision_with_options(
        &self,
        absolute_path: &str,
        source_revision_no: RevisionNo,
        options: &CommitOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "restore_revision", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                options,
                FilesystemOperation::restore_revision(
                    loonfs_core::path::parse_mutation_path(absolute_path)?,
                    source_revision_no,
                ),
            ),
        )
        .await
    }

    /// Writes and removes attributes on the inode a path resolves to.
    pub async fn update_attributes(
        &self,
        absolute_path: &str,
        changes: AttributeChanges,
    ) -> Result<Commit> {
        self.update_attributes_with_options(
            absolute_path,
            changes,
            &UpdateAttributesOptions::default(),
        )
        .await
    }

    /// Writes and removes attributes on the inode a path resolves to. The
    /// target may be a file or a directory, because an attribute belongs to
    /// the resource.
    ///
    /// Naming neither a write nor a removal is rejected, as is an update that
    /// would leave the map exactly as it was.
    pub async fn update_attributes_with_options(
        &self,
        absolute_path: &str,
        changes: AttributeChanges,
        options: &UpdateAttributesOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "update_attributes", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::update_attributes(
                    loonfs_core::path::parse_mutation_path(absolute_path)?,
                    changes,
                    options,
                ),
            ),
        )
        .await
    }

    /// Replaces a visible inode's access row, including the root.
    pub async fn update_access(&self, absolute_path: &str, access: AccessState) -> Result<Commit> {
        self.update_access_with_options(absolute_path, access, &UpdateAccessOptions::default())
            .await
    }

    /// Replaces a visible inode's access row, including the root, under optional inode and revision preconditions.
    pub async fn update_access_with_options(
        &self,
        absolute_path: &str,
        access: AccessState,
        options: &UpdateAccessOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "update_access", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::update_access(
                    loonfs_types::AbsolutePath::parse(absolute_path)
                        .map_err(loonfs_core::CoreError::from)?,
                    access,
                    options,
                ),
            ),
        )
        .await
    }

    /// Restores a deleted file or subtree under the parent and name its
    /// deletion recorded.
    pub async fn restore_deleted(
        &self,
        inode_id: InodeId,
        deletion_seq: CommitSeq,
    ) -> Result<Commit> {
        self.restore_deleted_with_options(inode_id, deletion_seq, &RestoreDeletedOptions::default())
            .await
    }

    /// Restores a deleted file or subtree where `options` says.
    pub async fn restore_deleted_with_options(
        &self,
        inode_id: InodeId,
        deletion_seq: CommitSeq,
        options: &RestoreDeletedOptions,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "restore_deleted", self.namespace_id),
            self.commit_one(
                self.core.mutation_actor()?,
                &options.commit,
                FilesystemOperation::restore_deleted(inode_id, deletion_seq, &options.destination),
            ),
        )
        .await
    }

    /// Applies one commit request: its operations are committed together, in
    /// order, under one commit id.
    ///
    /// Each operation resolves against the namespace plus everything the
    /// operations ahead of it do, so a request can create a directory and
    /// write into it. Nothing commits unless every operation does, and the
    /// error of a request that stops names the operation that stopped it.
    /// Operations that introduce new external content require
    /// [`Self::commit_prepared`].
    ///
    /// The commit records this handle's actor, as every mutation does, and
    /// this handle's actor replaces `request.actor_id`.
    pub async fn commit(&self, request: CommitIntent) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "commit", self.namespace_id),
            self.commit_candidate_inner(CommitCandidate::new(request)),
        )
        .await
    }

    /// Applies one commit request with prepared content proofs.
    ///
    /// Inline content travels in the commit's WAL object, and a commit whose
    /// inline and appended bytes total more than 4 MiB is refused with
    /// `invalid_request`.
    /// One prepared value covers every operation that uses its content ref.
    /// The commit assigns a prepared inline value one new content ID when it
    /// plans the commit, and every operation of the commit that uses the
    /// value shares that ID, so they refer to one chain. The commit records
    /// this handle's actor, as for [`Self::commit`].
    pub async fn commit_prepared(
        &self,
        request: CommitIntent,
        prepared_content: Vec<PreparedContent>,
    ) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "commit_prepared", self.namespace_id),
            self.commit_candidate_inner(CommitCandidate::prepared(request, prepared_content)),
        )
        .await
    }

    /// Publishes one candidate through the runtime's publication service:
    /// batching is adaptive, every submitter receives its own durable result,
    /// and admitted work is owned by the service's worker, so a cancelled
    /// caller abandons only its result delivery, never the publication.
    ///
    /// A merge candidate is admitted under a reservation of the merge
    /// allowance, as a merge route's commit is. The commit records this
    /// handle's actor, as for [`Self::commit`].
    pub async fn commit_candidate(&self, candidate: CommitCandidate) -> Result<Commit> {
        trace::in_operation(
            operation_span!(self.core, "commit_candidate", self.namespace_id),
            self.commit_candidate_inner(candidate),
        )
        .await
    }

    pub(crate) async fn commit_candidate_inner(
        &self,
        candidate: CommitCandidate,
    ) -> Result<Commit> {
        let candidate = candidate.with_actor(self.core.mutation_actor()?.clone());
        if candidate.is_merge() {
            // A fresh reservation covers the merge's estimate and not the rows
            // that its plan kept, so the merge is submitted without them.
            candidate.loaded_rows().clear();
            let reservation = self.session().reserve_merge()?;
            return Ok(self
                .submit_merge(candidate, &reservation)
                .await?
                .into_commit());
        }
        let candidate = match self.core.subject() {
            Some(subject) => candidate.with_subject(subject.clone()),
            None => candidate,
        };
        self.session().submit_candidate(candidate).await
    }

    pub(super) async fn commit_one(
        &self,
        actor: &ActorId,
        commit: &CommitOptions,
        operation: FilesystemOperation,
    ) -> Result<Commit> {
        self.commit_candidate_inner(CommitCandidate::new(single_operation(
            actor, commit, operation,
        )))
        .await
    }

    pub(super) async fn commit_prepared_one(
        &self,
        actor: &ActorId,
        commit: &CommitOptions,
        operation: FilesystemOperation,
        prepared_content: PreparedContent,
    ) -> Result<Commit> {
        self.commit_candidate_inner(CommitCandidate::prepared(
            single_operation(actor, commit, operation),
            vec![prepared_content],
        ))
        .await
    }
}
