//! The snapshot inventory, maintenance jobs, the close of a writer
//! session, store probes, and grep maintenance.

use crate::operations;
use crate::transport::QueryBuilder;
use crate::{Client, ClientError, Result};
use loonfs_types::{
    AdvanceRetentionRequest, AdvanceRetentionResponse, BuildId, CloseWriterSessionResponse,
    DueMaintenanceResponse, GcRequest, GcResponse, InstallRequest, InstallResponse,
    ListSnapshotRecordsResponse, MetadataMaintenanceRequest, MetadataMaintenanceResponse,
    NamespaceDiagnostics, NamespaceId, PageRequest, Pager, PoolGcResponse, PoolId, RetentionWindow,
    RunMaintenanceJobRequest, RunMaintenanceJobResponse, RunPoolMaintenanceJobRequest,
    RunPoolMaintenanceJobResponse, SetRetentionWindowRequest, SetRetentionWindowResponse,
    SnapshotId, SnapshotRecord,
};
use loonfs_types::{GrepIndex, ProbeStoreRequest, ProbeStoreResponse};

/// A pager over existing snapshots.
pub type SnapshotRecordsPager = Pager<ListSnapshotRecordsResponse, ClientError>;

/// Returns the response of the job that a typed maintenance method asked
/// for, or a protocol error when the server ran a different one.
macro_rules! job_response {
    ($response:expr, $job:ident::$variant:ident) => {
        match $response {
            $job::$variant(response) => Ok(response),
            _ => Err(ClientError::Protocol(format!(
                "the server returned another job's response to a `{}` maintenance job",
                stringify!($variant)
            ))),
        }
    };
}

impl Client {
    /// Returns namespace state and storage details used by maintenance.
    pub async fn get_namespace_diagnostics(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<NamespaceDiagnostics> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/diagnostics",
            self.base_url
        );
        self.send_json(self.request(operations::GET_NAMESPACE_DIAGNOSTICS, &url))
            .await
    }

    /// Returns the maintenance that the namespace's writer has due (a fold,
    /// a metadata compaction unit, a retention advance under the
    /// namespace's window, and index work on a server whose configuration
    /// includes the grep index, whether or not its writer builds), and when each item that isn't due yet becomes due
    /// (maintenance API group).
    ///
    /// The report is a read, so it claims nothing.
    pub async fn get_due_maintenance(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<DueMaintenanceResponse> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/due",
            self.base_url
        );
        self.send_json(self.request(operations::GET_DUE_MAINTENANCE, &url))
            .await
    }

    /// Lists every snapshot, including fork snapshots and expired
    /// snapshots that garbage collection has not yet deleted (maintenance API
    /// group).
    pub fn list_snapshot_records(&self, namespace_id: &NamespaceId) -> SnapshotRecordsPager {
        Pager::with_state(
            (self.clone(), namespace_id.clone()),
            |(client, namespace_id), request| async move {
                client.snapshot_records_page(&namespace_id, request).await
            },
        )
    }

    async fn snapshot_records_page(
        &self,
        namespace_id: &NamespaceId,
        request: PageRequest<String>,
    ) -> Result<ListSnapshotRecordsResponse> {
        let mut query = QueryBuilder::new(format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/snapshots",
            self.base_url
        ));
        query.page(&request);
        self.send_json(self.request(operations::LIST_SNAPSHOT_RECORDS, &query.build()))
            .await
    }

    /// Returns one existing snapshot of any owner, as the snapshot inventory returns it,
    /// through the maintenance API. A missing id returns
    /// `snapshot_not_found`.
    pub async fn get_snapshot_record(
        &self,
        namespace_id: &NamespaceId,
        snapshot_id: &SnapshotId,
    ) -> Result<SnapshotRecord> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/snapshots/{snapshot_id}",
            self.base_url
        );
        self.send_json(self.request(operations::GET_SNAPSHOT_RECORD, &url))
            .await
    }

    /// Runs one maintenance job against a namespace (maintenance API group).
    ///
    /// Retrying this request starts a distinct attempt.
    pub async fn run_maintenance_job(
        &self,
        namespace_id: &NamespaceId,
        request: &RunMaintenanceJobRequest,
    ) -> Result<RunMaintenanceJobResponse> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/jobs",
            self.base_url
        );
        self.send_json(
            self.request(operations::RUN_MAINTENANCE_JOB, &url)
                .json(request)?,
        )
        .await
    }

    /// Closes the server's writer session of the namespace, for a planned
    /// move of the namespace to another server (maintenance API group).
    ///
    /// The server claims the namespace back at its next write, maintenance
    /// job, or job of its maintenance round, so a caller stops those first.
    /// Idempotent.
    ///
    /// The server runs the close's drain without its request deadline, so
    /// the client sends the request without the operation deadline. An
    /// attempt ends after 60 seconds in which the server sends nothing, or at
    /// the configured request timeout, and the client then sends the request
    /// again, up to 4 attempts in all, with backoffs of at most 250, 500 and
    /// 1,000 ms. A request sent again joins the close that's running, or
    /// returns `not_open` once that close has ended, which for a caller
    /// that moves the namespace means the same as `closed` (this server has
    /// no open session for it). So without a request timeout, the client
    /// waits at most about 242 seconds before it returns the timeout.
    pub async fn close_writer_session(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<CloseWriterSessionResponse> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/writer_session/close",
            self.base_url
        );
        self.send_json(self.request(operations::CLOSE_WRITER_SESSION, &url))
            .await
    }

    /// Folds the WAL tail when it's due, and compacts metadata until nothing
    /// is due or the job reaches its work limit.
    ///
    /// See [`Self::maintain_metadata_with_options`].
    pub async fn maintain_metadata(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<MetadataMaintenanceResponse> {
        self.maintain_metadata_with_options(namespace_id, &MetadataMaintenanceRequest::default())
            .await
    }

    /// Folds the WAL tail when it reaches the length that `options` sets, and
    /// compacts metadata until nothing is due or the job reaches its work
    /// limit.
    ///
    /// A server whose `writer_builds` setting is off folds the tail and runs
    /// no compaction unit.
    ///
    /// The runtime's options for this job include a compaction policy that
    /// the wire request has no field for, so this method takes the request
    /// body. Retrying this request starts a distinct attempt.
    pub async fn maintain_metadata_with_options(
        &self,
        namespace_id: &NamespaceId,
        options: &MetadataMaintenanceRequest,
    ) -> Result<MetadataMaintenanceResponse> {
        let response = self
            .run_maintenance_job(
                namespace_id,
                &RunMaintenanceJobRequest::Metadata(options.clone()),
            )
            .await?;
        job_response!(response, RunMaintenanceJobResponse::Metadata)
    }

    /// Runs one garbage collection of a namespace.
    ///
    /// Retrying this request starts a distinct attempt.
    pub async fn gc(&self, namespace_id: &NamespaceId) -> Result<GcResponse> {
        let response = self
            .run_maintenance_job(
                namespace_id,
                &RunMaintenanceJobRequest::Gc(GcRequest::default()),
            )
            .await?;
        job_response!(response, RunMaintenanceJobResponse::Gc)
    }

    /// Runs one garbage collection of a pool.
    ///
    /// A pool with nothing under its prefix returns `pool_not_found`. Retrying this
    /// request starts a distinct attempt.
    pub async fn gc_pool(&self, pool_id: &PoolId) -> Result<PoolGcResponse> {
        let response = self
            .run_pool_maintenance_job(
                pool_id,
                &RunPoolMaintenanceJobRequest::Gc(GcRequest::default()),
            )
            .await?;
        job_response!(response, RunPoolMaintenanceJobResponse::Gc)
    }

    /// Runs one pool maintenance job on `pool_id`.
    ///
    /// Retrying this request starts a distinct attempt.
    pub async fn run_pool_maintenance_job(
        &self,
        pool_id: &PoolId,
        request: &RunPoolMaintenanceJobRequest,
    ) -> Result<RunPoolMaintenanceJobResponse> {
        let url = format!("{}/v0/maintenance/pools/{pool_id}/jobs", self.base_url);
        self.send_json(
            self.request(operations::RUN_POOL_MAINTENANCE_JOB, &url)
                .json(request)?,
        )
        .await
    }

    /// Advances the namespace's retention floor toward the folded manifest
    /// head.
    ///
    /// See [`Self::advance_retention_floor_with_options`].
    pub async fn advance_retention_floor(
        &self,
        namespace_id: &NamespaceId,
    ) -> Result<AdvanceRetentionResponse> {
        self.advance_retention_floor_with_options(namespace_id, &AdvanceRetentionRequest::default())
            .await
    }

    /// Advances the namespace's retention floor toward the target that
    /// `options` sets: the folded manifest head, a sequence, a time, or the
    /// namespace's own retention window.
    ///
    /// The floor doesn't pass a commit that's less than 24 hours old.
    /// Retrying this request starts a distinct attempt.
    pub async fn advance_retention_floor_with_options(
        &self,
        namespace_id: &NamespaceId,
        options: &AdvanceRetentionRequest,
    ) -> Result<AdvanceRetentionResponse> {
        let response = self
            .run_maintenance_job(
                namespace_id,
                &RunMaintenanceJobRequest::Retention(options.clone()),
            )
            .await?;
        job_response!(response, RunMaintenanceJobResponse::Retention)
    }

    /// Sets the namespace's retention window, or clears it when
    /// `retention_window_ms` is `None`, so that no advance under the
    /// namespace's window moves the namespace's floor.
    ///
    /// Retrying this request starts a distinct attempt.
    pub async fn set_retention_window(
        &self,
        namespace_id: &NamespaceId,
        retention_window_ms: Option<RetentionWindow>,
    ) -> Result<SetRetentionWindowResponse> {
        let response = self
            .run_maintenance_job(
                namespace_id,
                &RunMaintenanceJobRequest::RetentionWindow(SetRetentionWindowRequest {
                    retention_window_ms,
                }),
            )
            .await?;
        job_response!(response, RunMaintenanceJobResponse::RetentionWindow)
    }

    /// Installs the build result that a builder wrote to the namespace's
    /// store under `build_id`, as the namespace's writer (maintenance API
    /// group).
    ///
    /// The server claims the namespace first when it isn't the writer. It
    /// reads the result with one GET, and returns `build_not_found` when
    /// the store has no result under `build_id`. It returns `installed`
    /// with the number of the manifest that it published and whether a
    /// compaction unit is due on that manifest, or `refused` with the
    /// reason. A result whose inputs are gone is refused, including a result
    /// that an earlier attempt of this request installed, so the caller
    /// plans again from the namespace's current manifest. The request sends
    /// one HEAD for each output and, when it installs, one manifest put.
    /// Retrying this request starts a distinct attempt.
    pub async fn install(
        &self,
        namespace_id: &NamespaceId,
        build_id: &BuildId,
    ) -> Result<InstallResponse> {
        let response = self
            .run_maintenance_job(
                namespace_id,
                &RunMaintenanceJobRequest::Install(InstallRequest {
                    build_id: build_id.clone(),
                }),
            )
            .await?;
        job_response!(response, RunMaintenanceJobResponse::Install)
    }

    /// Proves the server's backing store honours the object-store contract
    /// LoonFS depends on (maintenance API group).
    ///
    /// The probe writes and deletes objects under a scratch prefix, so it
    /// runs only when asked. A store that fails a check reports that
    /// check reported failed rather than with an error: the probe ran, and
    /// the result is that the store is wrong.
    /// Retrying this request starts a distinct attempt.
    pub async fn probe_store(&self, request: &ProbeStoreRequest) -> Result<ProbeStoreResponse> {
        let url = format!("{}/v0/maintenance/store/probe", self.base_url);
        self.send_json(self.request(operations::PROBE_STORE, &url).json(request)?)
            .await
    }

    /// Returns whether the namespace's grep index is disabled, being built, or
    /// active (maintenance API group).
    ///
    /// This operation does not change the index.
    pub async fn get_grep_index(&self, namespace_id: &NamespaceId) -> Result<GrepIndex> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/grep/index",
            self.base_url
        );
        self.send_json(self.request(operations::GET_GREP_INDEX, &url))
            .await
    }

    /// Enables the namespace's grep index (maintenance API group).
    ///
    /// The server's maintenance builds the index later; this call does not
    /// wait for it. Idempotent.
    pub async fn enable_grep_index(&self, namespace_id: &NamespaceId) -> Result<GrepIndex> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/grep/index/enable",
            self.base_url
        );
        self.send_json(self.request(operations::ENABLE_GREP_INDEX, &url))
            .await
    }

    /// Disables the namespace's grep index (maintenance API group); garbage
    /// collection reclaims the segments.
    ///
    /// Idempotent.
    pub async fn disable_grep_index(&self, namespace_id: &NamespaceId) -> Result<GrepIndex> {
        let url = format!(
            "{}/v0/maintenance/namespaces/{namespace_id}/grep/index/disable",
            self.base_url
        );
        self.send_json(self.request(operations::DISABLE_GREP_INDEX, &url))
            .await
    }
}
