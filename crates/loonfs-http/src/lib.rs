//! The LoonFS HTTP API as a library: the routes and handlers that serve a
//! LoonFS runtime, the OpenAPI document that describes them, the maintenance
//! [`Scheduler`] that a host builds over its [`Namespaces`] table, the probe
//! routes, the metrics route, and the order of a host's shutdown
//! ([`serve_until_shutdown`]). A host passes its configuration, its listener
//! and its shutdown signal. The crate's README describes how a host composes
//! these parts.

#![warn(missing_docs)]

mod host;
mod http;
mod scheduler;
mod state;

pub use host::serve_until_shutdown;
pub use http::metrics::HttpMetrics;
#[cfg(feature = "openapi")]
pub use http::openapi_document;
pub use http::request_limit::RequestLimit;
pub use http::usage::{UsageRecorder, UsageReport};
pub use http::{
    authenticate_routes, error_response, metrics_routes, observe_routes, panic_message,
    probe_routes, render_metrics, render_metrics_snapshot, router, METRICS_CONTENT_TYPE,
};
pub use scheduler::{
    CollectionReport, GrepIndexing, RunningScheduler, Scheduler, SchedulerConfig, SchedulerState,
    DEFAULT_IDLE_SESSION_CLOSE_AFTER_MS, DEFAULT_MAINTENANCE_INTERVAL_MS,
    DEFAULT_MAX_CONCURRENT_MAINTENANCE, DEFAULT_METADATA_RETRY_INTERVAL_MS,
    DEFAULT_ROUND_INTERVAL_MS,
};
pub use state::{
    AuthPolicy, HeldNamespace, HostState, HttpConfig, HttpHandles, HttpState, Namespaces,
    WriterSessions, DEFAULT_MAX_CONCURRENT_DOWNLOADS, DEFAULT_MAX_CONCURRENT_UPLOADS,
    DEFAULT_MAX_IN_FLIGHT_REQUESTS, DEFAULT_REQUEST_DEADLINE_MS,
};
