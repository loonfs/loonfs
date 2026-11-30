//! The server config file's top-level settings, its `[auth]` and
//! `[transport]` tables, and their defaults.

use super::{GrepConfig, MemorySizing, MetadataCacheConfig, StoreConfig};
use crate::{Result, ServerError};
use loonfs::metrics::MetricsRecorder;
use loonfs::ExecutionBudget;
use loonfs_objectstore::ConfiguredObjectStore;
use loonfs_types::config::ConfigFieldError;
use loonfs_types::{SecretString, WriterId};
use serde::{Deserialize, Serialize};
use std::num::{NonZeroU64, NonZeroUsize};
use std::sync::Arc;

/// The server config file.
///
/// # Secret precedence
///
/// The `[auth]` table's `token` and `content_token_secret` may be supplied
/// through the `LOONFS_AUTH_TOKEN` and `LOONFS_CONTENT_TOKEN_SECRET`
/// environment variables instead of the file. A non-blank value in the file
/// takes precedence; blank environment values are ignored. Object-store
/// credentials follow the source explicitly selected by the nested
/// `credentials` table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub bind: String,
    pub memory_limit_bytes: Option<usize>,
    /// How the server authenticates requests. Without an `[auth]` table,
    /// the server takes a bearer token from `LOONFS_AUTH_TOKEN` when that is
    /// set, and otherwise serves without authentication, which validation
    /// accepts only on a loopback bind.
    #[serde(default)]
    pub auth: Option<AuthConfig>,
    /// Signs content tokens; unset or empty here falls back to
    /// `LOONFS_CONTENT_TOKEN_SECRET`.
    #[serde(default)]
    pub content_token_secret: SecretString,
    /// The start of the server's writer ID. The server adds a hyphen and an
    /// ID that it generates when it starts, so each run of the server has a
    /// writer ID of its own.
    pub writer_id: WriterId,
    /// Maximum public reads running at once. Reads past this limit wait.
    /// Defaults to the runtime's
    /// [`DEFAULT_MAX_CONCURRENT_READS`](loonfs::DEFAULT_MAX_CONCURRENT_READS),
    /// 64.
    pub max_concurrent_reads: Option<NonZeroUsize>,
    #[serde(default = "default_max_in_flight_requests")]
    pub max_in_flight_requests: NonZeroUsize,
    #[serde(default = "default_max_connections")]
    pub max_connections: NonZeroUsize,
    /// Maximum WAL folds this server runs concurrently. A sustained
    /// `loonfs.execution_budget.folds_waiting` gauge means this cap is too
    /// low. Defaults to the runtime's
    /// [`DEFAULT_MAX_CONCURRENT_FOLDS`](loonfs::DEFAULT_MAX_CONCURRENT_FOLDS),
    /// 2.
    pub max_concurrent_folds: Option<NonZeroUsize>,
    /// Maximum metadata compaction units this server runs at once, whether
    /// writer sessions, the maintenance scheduler, or maintenance requests
    /// start them. A compaction never takes a fold permit. Defaults to the runtime's
    /// [`DEFAULT_MAX_CONCURRENT_COMPACTIONS`](loonfs::DEFAULT_MAX_CONCURRENT_COMPACTIONS),
    /// 2.
    pub max_concurrent_compactions: Option<NonZeroUsize>,
    /// Maximum content object writes this server runs at once, including the
    /// content that folds write. A sustained
    /// `loonfs.execution_budget.content_writes_waiting` gauge means this cap
    /// is too low. Defaults to the runtime's
    /// [`DEFAULT_MAX_CONCURRENT_CONTENT_WRITES`](loonfs::DEFAULT_MAX_CONCURRENT_CONTENT_WRITES),
    /// 32.
    pub max_concurrent_content_writes: Option<NonZeroUsize>,
    /// Maximum publication requests admitted and not yet settled, across
    /// every namespace. Defaults to 8,192.
    pub max_admitted_requests: Option<NonZeroUsize>,
    /// Approximate retained bytes of the publication requests admitted and
    /// not yet settled, across every namespace. A merge isn't charged to it.
    /// Derived when sized, and otherwise 64 MiB.
    pub max_admitted_bytes: Option<NonZeroUsize>,
    /// The merge allowance, which limits the estimated peak memory of the
    /// merges that the server plans and publishes at once. A merge's
    /// estimate is five times its planned WAL bytes, or the memory that
    /// planning the merge uses, whichever is larger. A merge whose estimate
    /// exceeds the allowance returns `merge_too_large`, and a merge whose
    /// reservation doesn't fit beside other merges' reservations returns
    /// `server_busy`. Defaults to the runtime's
    /// [`DEFAULT_MAX_MERGE_BYTES`](loonfs::DEFAULT_MAX_MERGE_BYTES), 512 MiB,
    /// with or without a memory limit.
    pub max_merge_bytes: Option<NonZeroUsize>,
    /// Maximum publication batches running at once. Defaults to 8.
    pub max_concurrent_publications: Option<NonZeroUsize>,
    /// The per-namespace admission limits of the server's runtime. The
    /// write-stop wait isn't a key of this table. The server sets the wait to
    /// half of `request_deadline_ms`, so a commit that waits for the whole
    /// wait returns `maintenance_required` before the server cancels the
    /// request at its deadline with `outcome_unknown`.
    #[serde(default)]
    pub publication: loonfs::PublicationPolicy,
    /// The inline content policy of the server's runtime. The inline
    /// threshold is 64 KiB by default. With a threshold of 0, LoonFS uploads
    /// every nonempty file, and appended bytes stay in the WAL until a fold.
    #[serde(default)]
    pub inline_content: loonfs::InlineContentPolicy,
    /// Limits of the one metadata cache the server's runtime reads through.
    #[serde(default)]
    pub metadata_cache: MetadataCacheConfig,
    /// Whether this server builds grep indexes and serves grep queries, plus
    /// the bounded-step budgets its index builds run under. A config with no
    /// `[grep]` table composes no grep at all.
    #[serde(default)]
    pub grep: Option<GrepConfig>,
    /// Whether this server serves the maintenance API group. The jobs that
    /// publish run as the namespace's writer, so a job claims a namespace
    /// that this server doesn't write.
    #[serde(default = "default_serve_maintenance_api")]
    pub serve_maintenance_api: bool,
    /// Whether each round of this server's scheduler makes the collection
    /// pass, a collection of every namespace and every pool in the store,
    /// which makes every collection that the scheduler makes. A collection
    /// claims nothing, so any one server of a store can make the pass, and a
    /// store needs it in one process. Defaults to `true`.
    #[serde(default = "default_collection_pass")]
    pub collection_pass: bool,
    /// Whether each round of this server's scheduler sends every namespace in
    /// the store the operations that its due report shows due: a `metadata`
    /// operation for a fold or a compaction unit, a retention advance under
    /// the namespace's window, and index work. An operation runs as the
    /// namespace's writer, so it claims a namespace that another server
    /// writes. Keep it `true` only on a store with one server. With more than
    /// one server on a store, set it to `false` on every server and send the
    /// maintenance jobs to each namespace's writer. A server with it `false`
    /// still folds the namespaces that it writes, and compacts and indexes
    /// them unless [`Self::writer_builds`] is `false`.
    /// With this and [`Self::serve_maintenance_api`] both `false`, no floor
    /// advances unless another process calls the maintenance jobs. Defaults
    /// to `true`.
    #[serde(default = "default_send_operations")]
    pub send_operations: bool,
    /// Whether this server's writer sessions build the compaction output and
    /// the grep index segments of the namespaces that the server writes. With
    /// it `false`, the server folds and installs, and builders (processes
    /// that build outside the writer) build and send their results as
    /// `install` jobs. If no builder runs, runs accumulate until a fold's manifest passes
    /// the manifest size limit, and then commits stop at the write stop.
    /// Defaults to `true`.
    #[serde(default = "default_writer_builds")]
    pub writer_builds: bool,
    /// Minimum time between publication starts in one namespace, in
    /// milliseconds.
    ///
    /// A request to an idle namespace publishes immediately. A request that
    /// arrives less than the interval after the last publication started
    /// waits until the interval has passed, and the next WAL object includes
    /// the commits queued in that time. A longer interval writes fewer,
    /// larger WAL objects and keeps the namespace's fold rate low. (The
    /// interval bounds how many WAL objects the namespace writes each second,
    /// and so how many folds it needs, and each fold costs segment and
    /// manifest puts and reads.) A shorter interval
    /// lowers commit latency and raises throughput. Measured on S3 with 256
    /// clients that each wait for their commits, one namespace published 244
    /// commits per second with a median commit latency of 1,049 ms at an
    /// interval of 1,000 ms. At 100 ms, it published 1,330 commits per second
    /// with a median latency of 183 ms, and at 15 ms (the embedded default),
    /// 1,930 per second with a median latency of 127 ms. The default of
    /// 200 ms writes at most five WAL objects a second per namespace and
    /// avoids most of the latency and throughput cost of a 1,000 ms interval.
    #[serde(default = "default_min_publish_interval_ms")]
    pub min_publish_interval_ms: u64,
    /// Maximum time a metadata or query request may run, in milliseconds.
    /// Streamed content and long-running operator work are exempt.
    #[serde(default = "default_request_deadline_ms")]
    pub request_deadline_ms: NonZeroU64,
    /// Maximum time, in milliseconds, that a connection may wait for its TLS
    /// handshake and its first request, or for the head of its next request,
    /// before the server closes it. It doesn't apply while a request is in
    /// flight. Defaults to 60000.
    #[serde(default = "default_connection_idle_timeout_ms")]
    pub connection_idle_timeout_ms: NonZeroU64,
    /// Maximum time graceful shutdown waits for accepted requests to drain
    /// and then for the maintenance scheduler to stop, in milliseconds,
    /// counted from the shutdown signal. Requests and maintenance steps still
    /// running at the deadline are dropped. Writer and cache settlement continue
    /// afterward.
    #[serde(default = "default_shutdown_deadline_ms")]
    pub shutdown_deadline_ms: NonZeroU64,
    /// Largest request body accepted for service-proxied upload content
    /// requests (`PUT .../uploads/{upload_id}/content`). Enforced
    /// incrementally while the body streams to the store, so it bounds the
    /// accepted transfer size, not per-request memory (streamed writes keep
    /// at most one internal part). Clients may use `direct_put` or direct
    /// multipart for larger transfers when the capability is advertised.
    /// Advertised as the `upload.service_proxied.max_content_bytes` capability limit.
    #[serde(default = "default_max_upload_bytes")]
    pub max_upload_bytes: NonZeroU64,
    /// Largest file content a service-proxied read (`GET .../filesystem/
    /// content` and inode revision content) will stream and return. Checked
    /// against resolved metadata before fetching content bytes; over-limit reads
    /// return `content_too_large`. Advertised to clients as the
    /// `download.service_proxied.max_content_bytes` capability limit.
    /// Defaults to the runtime's
    /// [`DEFAULT_MAX_READ_CONTENT_BYTES`](loonfs::DEFAULT_MAX_READ_CONTENT_BYTES),
    /// 256 MiB.
    pub max_download_bytes: Option<NonZeroU64>,
    /// How many proxied upload bodies the server will stream at once;
    /// requests past the cap return `server_busy` before any transfer.
    /// Worst-case upload memory is this times one streamed part, since
    /// bodies forward to the store incrementally instead of buffering.
    #[serde(default = "default_max_concurrent_uploads")]
    pub max_concurrent_uploads: NonZeroUsize,
    /// How many proxied content streams the server will serve at once;
    /// requests past the cap return `server_busy` before any fetch.
    /// Content memory follows this count times the internal read chunk size,
    /// independent of `max_download_bytes`. Admission lasts until the body
    /// finishes or is dropped.
    #[serde(default = "default_max_concurrent_downloads")]
    pub max_concurrent_downloads: NonZeroUsize,
    /// How many namespaces the maintenance scheduler runs steps on at once.
    /// Folds and compactions also wait for the fold and compaction permits.
    /// Defaults to 8.
    #[serde(default = "default_max_concurrent_maintenance")]
    pub max_concurrent_maintenance: NonZeroUsize,
    /// Milliseconds between the scheduler's runs of each open session's due
    /// steps. Defaults to 5000.
    #[serde(default = "default_maintenance_interval_ms")]
    pub maintenance_interval_ms: NonZeroU64,
    /// Milliseconds before a metadata step that left work runs again.
    /// Defaults to 300000.
    #[serde(default = "default_metadata_retry_interval_ms")]
    pub metadata_retry_interval_ms: NonZeroU64,
    /// Milliseconds between rounds, which list every namespace in the store,
    /// send each one its due operations and collect it, and then collect
    /// every pool, as `send_operations` and `collection_pass` set. The first
    /// round runs at start. Defaults to 86400000 (24 hours).
    #[serde(default = "default_round_interval_ms")]
    pub round_interval_ms: NonZeroU64,
    /// Retention window, in milliseconds, that the server records in each
    /// namespace that it creates without a window of its own. With
    /// `send_operations` on, each round advances every active namespace's
    /// floor to the last commit at or before the current time minus the
    /// namespace's window, and leaves the floor of a namespace without a
    /// window where it is. Absent, a
    /// namespace created without a window has no window. The window must be
    /// at least 86400000, the grace window.
    pub retention_window_ms: Option<loonfs::RetentionWindow>,
    /// Idle milliseconds before a caught-up session with no request handle
    /// closes. A later write opens a new session. Defaults to 30 minutes.
    #[serde(default = "default_idle_session_close_after_ms")]
    pub idle_session_close_after_ms: NonZeroU64,
    /// Decoded metadata bytes one compaction keeps in memory at once,
    /// whatever the size of its window. Derived when sized.
    pub max_compaction_input_bytes: Option<usize>,
    /// Minimum interval between checks for a successor to a cached manifest,
    /// in milliseconds. Zero checks on every read. Unset keeps the runtime
    /// default of 1000. At most 1200000, the revalidation bound.
    pub manifest_revalidation_interval_ms: Option<u64>,
    /// The maximum staleness, in milliseconds, of an eventual read, the
    /// consistency of every read that doesn't ask for `strong`. Zero confirms
    /// the namespace head on every read. Unset keeps the runtime default of
    /// 1000. At most 1200000, the revalidation bound.
    pub max_staleness_ms: Option<u64>,
    /// The fold age, in milliseconds: how old the oldest unfolded commit of
    /// a WAL tail can be before maintenance folds the tail, whatever its
    /// size. The maintenance scheduler and explicit `metadata` requests use
    /// the same age. Defaults to the runtime's
    /// [`DEFAULT_FOLD_AGE_MS`](loonfs::DEFAULT_FOLD_AGE_MS), 15 minutes, and
    /// must be less than
    /// [`MAX_TAIL_COMMIT_AGE_MS`](loonfs::MAX_TAIL_COMMIT_AGE_MS), 42300000.
    #[serde(default = "default_fold_age_ms")]
    pub fold_age_ms: NonZeroU64,
    /// How the server's listener receives requests. Without a `[transport]`
    /// table, the server serves plaintext HTTP, which validation accepts
    /// only on a loopback bind, because the requests include the bearer token
    /// and the presigned object-store URLs that the upload routes return.
    #[serde(default)]
    pub transport: Option<TransportConfig>,
    pub store: StoreConfig,
}

/// The server's `[auth]` table: how the server authenticates requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuthConfig {
    /// Every request except the health and readiness probes sends `token`
    /// as `Authorization: Bearer <token>`. A blank or omitted `token` falls
    /// back to `LOONFS_AUTH_TOKEN`.
    BearerToken {
        #[serde(default)]
        token: SecretString,
    },
    /// The server serves every request without authentication, on any
    /// bind.
    Open,
}

/// The server's `[transport]` table: how the server's listener receives
/// requests.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum TransportConfig {
    /// The server terminates TLS with this identity.
    Tls(TlsServerConfig),
    /// The server serves plaintext HTTP on any bind, because TLS terminates
    /// in a proxy in front of it.
    PlaintextBehindProxy,
}

/// The server's TLS identity: one certificate chain and its private key, both
/// read at startup.
///
/// A file that is missing, unreadable, or not the PEM it claims to be fails the
/// process rather than degrading to plaintext.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsServerConfig {
    /// PEM certificate chain, leaf first.
    pub cert_path: String,
    /// PEM private key: PKCS#8, PKCS#1 (RSA), or SEC1.
    pub key_path: String,
}

fn default_serve_maintenance_api() -> bool {
    true
}

fn default_collection_pass() -> bool {
    loonfs_http::SchedulerConfig::default().collection_pass
}

fn default_send_operations() -> bool {
    loonfs_http::SchedulerConfig::default().send_operations
}

fn default_writer_builds() -> bool {
    true
}

fn default_min_publish_interval_ms() -> u64 {
    200
}

fn default_request_deadline_ms() -> NonZeroU64 {
    const { NonZeroU64::new(loonfs_http::DEFAULT_REQUEST_DEADLINE_MS).unwrap() }
}

fn default_connection_idle_timeout_ms() -> NonZeroU64 {
    const { NonZeroU64::new(60_000).unwrap() }
}

/// Default for `shutdown_deadline_ms`, so a graceful shutdown waits at most
/// 10 minutes for accepted requests and the maintenance scheduler. That is long
/// enough for an accepted request to finish the provider operation it already
/// started. The assertion below checks this default only, because an operator
/// can configure any positive value.
const DEFAULT_SHUTDOWN_DEADLINE_MS: u64 = 600_000;

const _: () = assert!(
    DEFAULT_SHUTDOWN_DEADLINE_MS as u128
        > loonfs_objectstore::PROVIDER_OPERATION_DEADLINE.as_millis()
);

fn default_shutdown_deadline_ms() -> NonZeroU64 {
    const { NonZeroU64::new(DEFAULT_SHUTDOWN_DEADLINE_MS).unwrap() }
}

fn default_max_upload_bytes() -> NonZeroU64 {
    // The download default, so anything the proxy accepted, the proxy will
    // serve back. Content ingested past this through `direct_put` needs a
    // raised limit to be read through the server.
    const { NonZeroU64::new(loonfs::DEFAULT_MAX_READ_CONTENT_BYTES).unwrap() }
}

fn default_max_in_flight_requests() -> NonZeroUsize {
    loonfs_http::DEFAULT_MAX_IN_FLIGHT_REQUESTS
}

fn default_max_connections() -> NonZeroUsize {
    const { NonZeroUsize::new(1024).unwrap() }
}

fn default_max_concurrent_uploads() -> NonZeroUsize {
    loonfs_http::DEFAULT_MAX_CONCURRENT_UPLOADS
}

fn default_max_concurrent_downloads() -> NonZeroUsize {
    loonfs_http::DEFAULT_MAX_CONCURRENT_DOWNLOADS
}

fn default_max_concurrent_maintenance() -> NonZeroUsize {
    loonfs_http::DEFAULT_MAX_CONCURRENT_MAINTENANCE
}

fn default_maintenance_interval_ms() -> NonZeroU64 {
    loonfs_http::DEFAULT_MAINTENANCE_INTERVAL_MS
}

fn default_metadata_retry_interval_ms() -> NonZeroU64 {
    loonfs_http::DEFAULT_METADATA_RETRY_INTERVAL_MS
}

fn default_round_interval_ms() -> NonZeroU64 {
    loonfs_http::DEFAULT_ROUND_INTERVAL_MS
}

fn default_idle_session_close_after_ms() -> NonZeroU64 {
    loonfs_http::DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS
}

fn default_fold_age_ms() -> NonZeroU64 {
    loonfs::DEFAULT_FOLD_AGE_MS
}

impl ServerConfig {
    /// Builds the object store selected by this server configuration.
    pub fn object_store(&self) -> Result<ConfiguredObjectStore> {
        self.store.configured_object_store().map_err(|err| {
            ServerError::Config(ConfigFieldError::Invalid {
                field: "store",
                reason: err.public_message().into_owned(),
            })
        })
    }

    /// Returns the settings of the server's one runtime.
    pub(crate) fn runtime_config(&self) -> loonfs::RuntimeConfig {
        let defaults = loonfs::RuntimeConfig::default();
        loonfs::RuntimeConfig {
            // Every read the server serves goes through this runtime, so the
            // read cap covers every proxied content read.
            max_read_content_bytes: self
                .max_download_bytes
                .map_or(defaults.max_read_content_bytes, NonZeroU64::get),
            manifest_revalidation_interval_ms: self
                .manifest_revalidation_interval_ms
                .unwrap_or(defaults.manifest_revalidation_interval_ms),
            max_staleness_ms: self.max_staleness_ms.unwrap_or(defaults.max_staleness_ms),
            trace_mode: loonfs::TraceMode::Remote,
            min_publish_interval_ms: self.min_publish_interval_ms,
            publication: loonfs::PublicationPolicy {
                write_stop_wait_budget_ms: self.request_deadline_ms.get() / 2,
                ..self.publication.clone()
            },
            inline_content: self.inline_content.clone(),
            fold_age_ms: self.fold_age_ms,
            writer_builds: self.writer_builds,
            default_retention_window_ms: self.retention_window_ms,
        }
    }

    /// Returns the cadence and limits of the maintenance scheduler.
    pub(crate) fn scheduler_config(&self) -> loonfs_http::SchedulerConfig {
        loonfs_http::SchedulerConfig {
            max_concurrent_maintenance: self.max_concurrent_maintenance,
            maintenance_interval_ms: self.maintenance_interval_ms,
            metadata_retry_interval_ms: self.metadata_retry_interval_ms,
            round_interval_ms: self.round_interval_ms,
            idle_session_close_after_ms: self.idle_session_close_after_ms,
            collection_pass: self.collection_pass,
            send_operations: self.send_operations,
        }
    }

    /// Builds the execution budget of the server's one runtime from its read,
    /// fold, compaction, content write, and compaction input limits, its
    /// admission totals, and its merge allowance, reporting to `recorder`.
    pub(crate) fn execution_budget(
        &self,
        memory: &MemorySizing,
        recorder: Arc<dyn MetricsRecorder>,
    ) -> ExecutionBudget {
        let positive = |value: usize| {
            NonZeroUsize::new(value).expect("validated budget limits should be nonzero")
        };
        let mut builder = ExecutionBudget::builder()
            .max_compaction_input_bytes(positive(memory.compaction_input.bytes))
            .max_admitted_bytes(positive(memory.admitted.bytes))
            .max_merge_bytes(positive(memory.merge.bytes))
            // Scheduled and explicit collections share one limit, which is
            // the count that the memory sizing multiplies the collection
            // budget by.
            .max_concurrent_collections(self.max_concurrent_maintenance)
            .metrics_recorder(recorder);
        if let Some(limit) = self.max_concurrent_reads {
            builder = builder.max_concurrent_reads(limit);
        }
        if let Some(limit) = self.max_concurrent_folds {
            builder = builder.max_concurrent_folds(limit);
        }
        if let Some(limit) = self.max_concurrent_compactions {
            builder = builder.max_concurrent_compactions(limit);
        }
        if let Some(limit) = self.max_concurrent_content_writes {
            builder = builder.max_concurrent_content_writes(limit);
        }
        if let Some(limit) = self.max_admitted_requests {
            builder = builder.max_admitted_requests(limit);
        }
        if let Some(limit) = self.max_concurrent_publications {
            builder = builder.max_concurrent_publications(limit);
        }
        builder.build()
    }
}
