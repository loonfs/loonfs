//! Namespace lifecycle: creating, reading, deleting, forking, merging, and
//! rebasing namespaces.

use crate::operations::{self};
use crate::transport::QueryBuilder;
use crate::{Client, ClientError, Result};
use loonfs_types::options::{
    CreateNamespaceOptions, DeleteNamespaceOptions, ForkNamespaceOptions, ListNamespacesOptions,
    MergeForkOptions,
};
use loonfs_types::{
    headers, Commit, CommitId, CreateNamespaceRequest, DeleteNamespaceResponse, EffectiveLimit,
    ErrorCode, ForkNamespaceForRebaseRequest, ForkNamespaceRequest, ListNamespacesResponse,
    MergeForkRequest, NamespaceId, NamespaceMetadata, NextMergeRange, PageRequest, Pager,
    ReplayForkRequest, ReplayForkResponse,
};

/// A pager over the namespaces in a store.
pub type NamespacesPager = Pager<ListNamespacesResponse, ClientError>;

impl Client {
    /// Creates an empty namespace and returns its genesis state.
    ///
    /// Without `namespace_id`, the server generates an ID, and the returned
    /// state's `namespace_id` is the new namespace's ID.
    pub async fn create_namespace(
        &self,
        namespace_id: Option<&NamespaceId>,
    ) -> Result<NamespaceMetadata> {
        self.create_namespace_with_options(namespace_id, &CreateNamespaceOptions::default())
            .await
    }

    /// Creates an empty namespace with the given options and returns its
    /// genesis state.
    ///
    /// Without `namespace_id`, the server generates an ID. With
    /// `options.allow_existing`, a namespace that already exists isn't an
    /// error, and the call returns that namespace's current state.
    pub async fn create_namespace_with_options(
        &self,
        namespace_id: Option<&NamespaceId>,
        options: &CreateNamespaceOptions,
    ) -> Result<NamespaceMetadata> {
        let url = format!("{}/v0/namespaces", self.base_url);
        // Namespace creation has no durable request identity to reconcile an ambiguous success.
        let created = self
            .send_json(
                self.request(operations::CREATE_NAMESPACE, &url)
                    .header(headers::ACTOR, self.mutation_actor()?.as_str())
                    .json(&CreateNamespaceRequest {
                        namespace_id: namespace_id.cloned(),
                        retention_window_ms: options.retention_window_ms,
                    })?,
            )
            .await;
        match (created, namespace_id) {
            (Err(error), Some(namespace_id))
                if options.allow_existing && error.code() == Some(ErrorCode::NamespaceExists) =>
            {
                self.get_namespace(namespace_id).await
            }
            (created, _) => created,
        }
    }

    /// Lists the store's live namespaces, as
    /// [`Self::list_namespaces_with_options`] does with the default options.
    pub fn list_namespaces(&self) -> NamespacesPager {
        self.list_namespaces_with_options(&ListNamespacesOptions::default())
    }

    /// Lists the store's namespaces in object-key order, which is namespace
    /// ID order except that an ID sorts after the longer IDs that extend it
    /// with `-` or `.`.
    ///
    /// Deleted namespaces are left out unless `options` asks for them, and
    /// then each one has `deleted_at_ms`. Namespaces whose creation hasn't
    /// finished are left out, so a page can have fewer namespaces than its
    /// limit, even none, and still have a next cursor. Without a page limit,
    /// each request asks for `DEFAULT_NAMESPACE_PAGE_LIMIT` namespaces.
    pub fn list_namespaces_with_options(&self, options: &ListNamespacesOptions) -> NamespacesPager {
        Pager::with_state(
            (self.clone(), *options),
            |(client, options), request| async move {
                client.namespaces_page(request, options).await
            },
        )
        .page_limit(EffectiveLimit::NAMESPACE_DEFAULT)
    }

    async fn namespaces_page(
        &self,
        request: PageRequest<String>,
        options: ListNamespacesOptions,
    ) -> Result<ListNamespacesResponse> {
        let mut query = QueryBuilder::new(format!("{}/v0/namespaces", self.base_url));
        query.page(&request);
        if options.include_deleted {
            query.push("include_deleted", true);
        }
        self.send_json(self.request(operations::LIST_NAMESPACES, &query.build()))
            .await
    }

    /// Returns the namespace's current state, at this client's consistency.
    pub async fn get_namespace(&self, namespace_id: &NamespaceId) -> Result<NamespaceMetadata> {
        // Validated namespace ids are URL-safe by construction, like the
        // other parsed id segments interpolated into paths here and below.
        let mut query = QueryBuilder::new(self.namespace_url(namespace_id, ""));
        self.head_fields().push(&mut query);
        self.send_json(self.request(operations::GET_NAMESPACE, &query.build()))
            .await
    }

    /// Deletes the namespace.
    ///
    /// See [`Self::delete_namespace_with_options`].
    pub async fn delete_namespace(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<DeleteNamespaceResponse> {
        self.delete_namespace_with_options(namespace_id, &DeleteNamespaceOptions::default())
            .await
    }

    /// Deletes the namespace.
    ///
    /// Set `options.expected_head_seq` to delete only if the namespace is
    /// still where you last observed it (`stale_head` on mismatch). Deleting
    /// an already-deleted namespace fails with `namespace_deleted`.
    pub async fn delete_namespace_with_options(
        &self,
        namespace_id: &NamespaceId,
        options: &DeleteNamespaceOptions,
    ) -> Result<DeleteNamespaceResponse> {
        let mut query = QueryBuilder::new(self.namespace_url(namespace_id, ""));
        if let Some(expected) = options.expected_head_seq {
            query.push("expected_head_seq", expected.0);
        }
        // The expected head is a precondition, not an idempotency key for an ambiguous delete.
        self.send_json(self.request(operations::DELETE_NAMESPACE, &query.build()))
            .await
    }

    /// Creates a new namespace from the source's current head and returns the
    /// target's state at the fork point.
    ///
    /// Without `new_namespace_id`, the server generates an ID, and the
    /// returned state's `namespace_id` is the new namespace's ID.
    pub async fn fork_namespace(
        &self,
        source_namespace_id: &NamespaceId,
        new_namespace_id: Option<&NamespaceId>,
    ) -> Result<NamespaceMetadata> {
        self.fork_namespace_with_options(
            source_namespace_id,
            new_namespace_id,
            &ForkNamespaceOptions::default(),
        )
        .await
    }

    /// Creates a new namespace from the selected current head or unexpired snapshot and
    /// returns the target's state at the fork point.
    pub async fn fork_namespace_with_options(
        &self,
        source_namespace_id: &NamespaceId,
        new_namespace_id: Option<&NamespaceId>,
        options: &ForkNamespaceOptions,
    ) -> Result<NamespaceMetadata> {
        let url = self.namespace_url(source_namespace_id, "/forks");
        // Namespace forks have no durable request identity to replay after an ambiguous success.
        self.send_json(
            self.request(operations::FORK_NAMESPACE, &url)
                .header(headers::ACTOR, self.mutation_actor()?.as_str())
                .json(&ForkNamespaceRequest {
                    new_namespace_id: new_namespace_id.cloned(),
                    snapshot_id: options.snapshot_id.clone(),
                })?,
        )
        .await
    }

    /// Merges the fork `source_namespace_id`'s commits into `namespace_id` as
    /// one commit, through the fork's head.
    pub async fn merge_fork(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
    ) -> Result<Commit> {
        self.merge_fork_with_options(
            namespace_id,
            source_namespace_id,
            &MergeForkOptions::default(),
        )
        .await
    }

    /// Merges the fork `source_namespace_id`'s commits into `namespace_id` as
    /// one commit, through `options.through_seq` or the fork's head, under
    /// `options.commit_id` or a generated commit ID.
    pub async fn merge_fork_with_options(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
        options: &MergeForkOptions,
    ) -> Result<Commit> {
        let url = self.namespace_url(namespace_id, "/merges");
        // The request's commit ID resolves an ambiguous resend through the
        // merge's durable receipt.
        self.send_json(
            self.request(operations::MERGE_FORK, &url)
                .header(headers::ACTOR, self.mutation_actor()?.as_str())
                .json(&MergeForkRequest {
                    source_namespace_id: source_namespace_id.clone(),
                    source_through_seq: options.through_seq,
                    commit_id: options.commit_id.clone().unwrap_or_else(CommitId::generate),
                    message: options.message.clone(),
                })?,
        )
        .await
    }

    /// Returns where the fork `source_namespace_id`'s next merge into
    /// `namespace_id` starts, without planning the merge. When a retention
    /// floor would refuse the merge with `below_retention_floor`, the
    /// response's outcome says which floor. Both namespaces' heads are read
    /// at this client's consistency.
    pub async fn next_merge_range(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
    ) -> Result<NextMergeRange> {
        let mut query = QueryBuilder::new(self.namespace_url(namespace_id, "/merges/next"));
        query.push("source_namespace_id", source_namespace_id.as_str());
        self.head_fields().push(&mut query);
        self.send_json(self.request(operations::GET_NEXT_MERGE_RANGE, &query.build()))
            .await
    }

    /// Creates a rebase's new fork of `namespace_id`'s head for the fork
    /// `source_namespace_id`, and returns the new fork's state at its fork
    /// point.
    ///
    /// Without `new_namespace_id`, the server generates an ID, and the
    /// returned state's `namespace_id` is the new fork's ID. A
    /// `new_namespace_id` that already exists returns `namespace_exists`.
    pub async fn fork_namespace_for_rebase(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
        new_namespace_id: Option<&NamespaceId>,
    ) -> Result<NamespaceMetadata> {
        let url = self.namespace_url(namespace_id, "/rebases");
        // Namespace forks have no durable request identity to replay after an ambiguous success.
        self.send_json(
            self.request(operations::FORK_NAMESPACE_FOR_REBASE, &url)
                .header(headers::ACTOR, self.mutation_actor()?.as_str())
                .json(&ForkNamespaceForRebaseRequest {
                    source_namespace_id: source_namespace_id.clone(),
                    new_namespace_id: new_namespace_id.cloned(),
                })?,
        )
        .await
    }

    /// Replays the fork `source_namespace_id`'s unmerged commits into
    /// `namespace_id`, a rebase's new fork for the fork, as one replay
    /// commit, through the fork's head.
    pub async fn replay_fork(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
    ) -> Result<ReplayForkResponse> {
        self.replay_fork_with_options(
            namespace_id,
            source_namespace_id,
            &MergeForkOptions::default(),
        )
        .await
    }

    /// Replays the fork `source_namespace_id`'s unmerged commits into
    /// `namespace_id`, a rebase's new fork for the fork, as one replay
    /// commit, through `options.through_seq` or the fork's head, under
    /// `options.commit_id` or a generated commit ID. While the commit's
    /// receipt is retained, a matching retry returns the original replay
    /// commit and its stored conflict report, with the new fork's metadata
    /// read again, so it can be newer.
    pub async fn replay_fork_with_options(
        &self,
        namespace_id: &NamespaceId,
        source_namespace_id: &NamespaceId,
        options: &MergeForkOptions,
    ) -> Result<ReplayForkResponse> {
        let url = self.namespace_url(namespace_id, "/replays");
        // The request's commit ID resolves an ambiguous resend through the
        // replay commit's durable receipt.
        self.send_json(
            self.request(operations::REPLAY_FORK, &url)
                .header(headers::ACTOR, self.mutation_actor()?.as_str())
                .json(&ReplayForkRequest {
                    source_namespace_id: source_namespace_id.clone(),
                    source_through_seq: options.through_seq,
                    commit_id: options.commit_id.clone().unwrap_or_else(CommitId::generate),
                    message: options.message.clone(),
                })?,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::scripted_transport::{self, Outcome};
    use loonfs_types::options::ListNamespacesOptions;
    use loonfs_types::{ErrorCode, NamespaceId};

    /// Checks that a namespace read and a next-range query send
    /// `consistency` only when they're `strong`, and that the next-range
    /// query identifies the fork with `source_namespace_id`.
    #[tokio::test]
    async fn live_reads_send_the_consistency_parameter_only_when_strong() {
        let namespace_id = NamespaceId::parse("demo").expect("namespace id");
        let fork_id = NamespaceId::parse("fork").expect("fork id");
        let transport =
            scripted_transport::script((0..4).map(|_| Outcome::Refused(ErrorCode::ServerError)));
        let eventual = scripted_transport::client(&transport);
        for client in [eventual.clone(), eventual.strong()] {
            client
                .get_namespace(&namespace_id)
                .await
                .expect_err("refused");
            client
                .next_merge_range(&namespace_id, &fork_id)
                .await
                .expect_err("refused");
        }
        let queries: Vec<_> = transport
            .sent()
            .into_iter()
            .map(|request| {
                request
                    .url
                    .split_once('?')
                    .map_or(String::new(), |(_, query)| query.to_owned())
            })
            .collect();
        assert_eq!(
            queries,
            [
                "",
                "source_namespace_id=fork",
                "consistency=strong",
                "source_namespace_id=fork&consistency=strong",
            ]
        );
    }

    /// Checks that the namespace listing asks for the namespace listing's
    /// default page size and passes each page's cursor to the next request.
    #[tokio::test]
    async fn the_namespace_listing_asks_for_its_default_page_size_and_follows_the_cursor() {
        let transport = scripted_transport::script([
            Outcome::Success(br#"{"namespaces":[],"next_cursor":"c"}"#.to_vec()),
            Outcome::Success(br#"{"namespaces":[]}"#.to_vec()),
        ]);
        let client = scripted_transport::client(&transport);
        let mut pager = client.list_namespaces();
        while let Some(page) = pager.next().await {
            page.expect("page");
        }
        let urls: Vec<_> = transport
            .sent()
            .into_iter()
            .map(|request| request.url)
            .collect();
        assert_eq!(
            urls,
            [
                "http://example.invalid/v0/namespaces?limit=100",
                "http://example.invalid/v0/namespaces?limit=100&cursor=c",
            ]
        );
    }

    /// Checks that the namespace listing sends `include_deleted=true` only
    /// when the options ask for deleted namespaces.
    #[tokio::test]
    async fn the_namespace_listing_sends_include_deleted_only_when_it_is_set() {
        for (include_deleted, url) in [
            (false, "http://example.invalid/v0/namespaces?limit=100"),
            (
                true,
                "http://example.invalid/v0/namespaces?limit=100&include_deleted=true",
            ),
        ] {
            let transport =
                scripted_transport::script([Outcome::Success(br#"{"namespaces":[]}"#.to_vec())]);
            let client = scripted_transport::client(&transport);
            client
                .list_namespaces_with_options(&ListNamespacesOptions { include_deleted })
                .page()
                .await
                .expect("page");
            let urls: Vec<_> = transport
                .sent()
                .into_iter()
                .map(|request| request.url)
                .collect();
            assert_eq!(urls, [url]);
        }
    }
}
