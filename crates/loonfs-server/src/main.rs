//! The LoonFS development server: one process that serves the HTTP API over
//! one object store.
//!
//! The server is the smallest host of the API, for local development and for
//! the CLI's tests. It composes `loonfs-http` with the library's defaults,
//! serves plaintext HTTP on the address in its config, and has no settings
//! beyond that address, its credentials and its store. A host with other
//! needs composes `loonfs-http` itself, as that crate's README describes.

use axum::serve::ListenerExt as _;
use clap::Parser;
use loonfs::{DecodedBlockCacheConfig, LoonFs, RuntimeConfig, TraceMode};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBlockCache, GrepService, GrepStepBudget, GrepWorker,
    DEFAULT_GREP_BLOCK_CACHE_DECODED_BYTES,
};
use loonfs_http::{
    metrics_routes, probe_routes, router, serve_until_shutdown, AuthPolicy, GrepIndexing,
    HttpConfig, HttpHandles, HttpMetrics, HttpState, Namespaces, Scheduler, SchedulerConfig,
    SchedulerState,
};
use loonfs_objectstore::StoreConfig;
use loonfs_types::{SecretString, WriterId};
use serde::Deserialize;
use std::error::Error;
use std::future::Future;
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

/// The label of the server's writer ID. Each run adds an ID that it
/// generates, so two runs write different writer blocks.
const WRITER_ID_LABEL: &str = "loonfs-server";

/// How long a shutdown waits for the requests in flight and for each open
/// writer session's fold, in milliseconds. A fold still running then is
/// dropped, and its tail stays for the next writer's claim.
const SHUTDOWN_DEADLINE_MS: u64 = 30_000;

/// The log filter when `RUST_LOG` is unset: `info` from every LoonFS crate.
const DEFAULT_LOG_FILTER: &str = "loonfs=info";

#[derive(Debug, Parser)]
#[command(name = "loonfs-server", version)]
struct Args {
    /// The config file to load.
    #[arg(long)]
    config: PathBuf,
}

/// The server's config file. These four settings are all of them, and a file
/// with any other setting doesn't load.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// The address that the server listens on, such as `127.0.0.1:9400`.
    bind: SocketAddr,
    /// How the server authenticates requests.
    auth: Auth,
    /// The secret that the server signs content tokens with.
    content_token_secret: SecretString,
    /// The object store that the server reads and writes.
    store: StoreConfig,
}

/// The config file's `[auth]` table.
#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Auth {
    /// Every request except the health and readiness probes sends `token`
    /// as `Authorization: Bearer <token>`.
    BearerToken { token: SecretString },
    /// The server serves every request without authentication.
    Open,
}

impl Config {
    /// Reads and checks the config file at `path`.
    fn load(path: &Path) -> Result<Self, Box<dyn Error>> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| format!("can't read the config file {}: {error}", path.display()))?;
        Self::parse(&text)
            .map_err(|error| format!("invalid config file {}: {error}", path.display()).into())
    }

    /// Decodes `text` and checks that the token and the secret aren't blank.
    /// The store's settings are checked when the store is built.
    fn parse(text: &str) -> Result<Self, Box<dyn Error>> {
        let config: Self = toml::from_str(text)?;
        if matches!(&config.auth, Auth::BearerToken { token } if token.is_blank()) {
            return Err("`auth.token` must not be blank".into());
        }
        if config.content_token_secret.is_blank() {
            return Err("`content_token_secret` must not be blank".into());
        }
        Ok(config)
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(DEFAULT_LOG_FILTER));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    match serve(&args.config).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            let _ = writeln!(std::io::stderr(), "loonfs-server: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Composes the HTTP API over the config's store, serves it until ctrl-c or
/// SIGTERM, and then shuts down in the order of [`serve_until_shutdown`].
async fn serve(config_path: &Path) -> Result<(), Box<dyn Error>> {
    let config = Config::load(config_path)?;
    let auth_policy = match config.auth {
        Auth::BearerToken { token } => AuthPolicy::BearerToken(token),
        Auth::Open => AuthPolicy::Open,
    };
    let store_kind = config.store.kind();
    let configured = config.store.configured_object_store()?;
    let direct_transfers = configured.direct_transfers();
    let store = configured.into_shared();

    let metrics = HttpMetrics::new();
    let writer_id = WriterId::generate(&WriterId::parse(WRITER_ID_LABEL)?)?;
    let runtime = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(writer_id.clone())
        .config(RuntimeConfig {
            trace_mode: TraceMode::Remote,
            ..RuntimeConfig::default()
        })
        .store_kind(store_kind)
        .metrics_recorder(metrics.recorder())
        .build()
        .await?;
    let grep_indexing = GrepIndexing::new(
        GrepWorker::new(
            runtime.object_store(),
            runtime.read_only(),
            GrepStepBudget::default(),
        ),
        GramIndexBuildPolicy::default(),
    );
    let grep_service = Arc::new(GrepService::new(Arc::new(GrepBlockCache::new(
        DecodedBlockCacheConfig::new(DEFAULT_GREP_BLOCK_CACHE_DECODED_BYTES),
    ))));
    let namespaces = Arc::new(Namespaces::<SchedulerState>::new(runtime.clone()));
    let scheduler = Scheduler::new(
        SchedulerConfig::default(),
        Arc::clone(&namespaces),
        Some(grep_indexing.clone()),
        metrics.recorder().as_ref(),
    );
    let state = HttpState::new(
        HttpConfig::new(config.content_token_secret, auth_policy),
        HttpHandles {
            maintenance: runtime.maintenance(),
            runtime,
            namespaces,
            direct_transfers,
            grep_service: Some(grep_service),
            grep_indexing: Some(grep_indexing),
            metrics,
            usage_recorder: None,
        },
    );
    let app = router(state.clone())
        .merge(probe_routes(&state))
        .merge(metrics_routes(&state));

    let shutdown = shutdown_signal()?;
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    tracing::info!(
        bind = %listener.local_addr()?,
        store = store_kind.as_str(),
        writer_id = %writer_id,
        "loonfs-server is listening"
    );
    serve_until_shutdown(
        &state,
        &scheduler,
        SHUTDOWN_DEADLINE_MS,
        |stop_accepting| async move {
            // A streamed response leaves in more than one segment, and
            // Nagle's algorithm would hold each later segment for the
            // client's delayed acknowledgement.
            let listener = listener.tap_io(|stream| {
                if let Err(error) = stream.set_nodelay(true) {
                    tracing::debug!(%error, "failed to set `TCP_NODELAY` on a connection");
                }
            });
            if let Err(error) = axum::serve(listener, app)
                .with_graceful_shutdown(stop_accepting)
                .await
            {
                tracing::error!(%error, "the listener failed");
            }
        },
        shutdown,
    )
    .await?;
    Ok(())
}

/// Installs the handlers for ctrl-c and, on Unix, SIGTERM, and returns a
/// future that resolves when either signal arrives.
fn shutdown_signal() -> std::io::Result<impl Future<Output = ()>> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        Ok(async move {
            tokio::select! {
                _ = interrupt.recv() => {}
                _ = terminate.recv() => {}
            }
        })
    }
    #[cfg(not(unix))]
    {
        let mut ctrl_c = tokio::signal::windows::ctrl_c()?;
        Ok(async move {
            ctrl_c.recv().await;
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Auth, Config};

    const EXAMPLE: &str = include_str!("../config/local-fs.example.toml");

    #[test]
    fn each_example_config_loads() {
        for (name, text) in [
            ("local-fs", EXAMPLE),
            ("aws-s3", include_str!("../config/aws-s3.example.toml")),
            (
                "azure-blob",
                include_str!("../config/azure-blob.example.toml"),
            ),
            (
                "cloudflare-r2",
                include_str!("../config/cloudflare-r2.example.toml"),
            ),
            ("gcp-gcs", include_str!("../config/gcp-gcs.example.toml")),
        ] {
            let config = Config::parse(text).unwrap_or_else(|error| panic!("{name}: {error}"));
            assert_eq!(config.bind.to_string(), "127.0.0.1:9400", "{name}");
            assert!(matches!(config.auth, Auth::BearerToken { .. }), "{name}");
        }
    }

    /// Checks that a setting of the server before its reduction fails the
    /// load with the setting's name, so a config that asks for TLS or a
    /// limit never starts a server without it.
    #[test]
    fn a_setting_that_the_server_no_longer_has_fails_the_load() {
        for (setting, name) in [
            ("writer_id = \"node-1\"\n", "writer_id"),
            ("max_in_flight_requests = 8\n", "max_in_flight_requests"),
            (
                "\n[transport]\nkind = \"tls\"\ncert_path = \"c\"\nkey_path = \"k\"\n",
                "transport",
            ),
        ] {
            // A top-level key has to come before the first table.
            let text = if setting.starts_with('\n') {
                format!("{EXAMPLE}{setting}")
            } else {
                format!("{setting}{EXAMPLE}")
            };
            let error = Config::parse(&text).expect_err("an unknown setting");
            assert!(error.to_string().contains(name), "{name}: {error}");
        }
    }

    #[test]
    fn a_blank_token_or_secret_fails_the_load() {
        for (from, to, name) in [
            ("token = \"dev-token\"", "token = \" \"", "auth.token"),
            (
                "content_token_secret = \"dev-content-token-secret\"",
                "content_token_secret = \"\"",
                "content_token_secret",
            ),
        ] {
            assert!(EXAMPLE.contains(from), "the example has `{from}`");
            let error = Config::parse(&EXAMPLE.replace(from, to)).expect_err("a blank value");
            assert!(error.to_string().contains(name), "{name}: {error}");
        }
    }

    #[test]
    fn an_open_server_needs_no_token() {
        let text = EXAMPLE.replace(
            "kind = \"bearer_token\"\ntoken = \"dev-token\"",
            "kind = \"open\"",
        );
        let config = Config::parse(&text).expect("an open config loads");
        assert!(matches!(config.auth, Auth::Open));
    }
}
