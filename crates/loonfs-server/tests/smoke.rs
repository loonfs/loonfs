//! The development server binary, started from a config file.

#![allow(clippy::panic, reason = "an integration test binary is test code")]

use loonfs_test_support::http::{raw_agent, reserve_loopback_address};
use std::process::{Child, Command};
use std::time::{Duration, Instant};

const TOKEN: &str = "smoke-token";

/// The spawned server, which is killed if the test ends before it stops the
/// server itself.
struct Server(Child);

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Polls `done` until it returns `true`, for at most 20 seconds.
#[allow(
    clippy::disallowed_methods,
    reason = "the poll of a spawned server binary runs to a wall-clock deadline"
)]
fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !done() {
        assert!(Instant::now() < deadline, "timed out waiting until {what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Sends `GET {url}{path}`, with `token` as the bearer token when there is
/// one, and returns the response's status and body, or `None` when the
/// server doesn't respond.
fn get(url: &str, path: &str, token: Option<&str>) -> Option<(u16, String)> {
    let request = raw_agent().get(&format!("{url}{path}"));
    let request = match token {
        Some(token) => request.set("authorization", &format!("Bearer {token}")),
        None => request,
    };
    let response = match request.call() {
        Ok(response) | Err(ureq::Error::Status(_, response)) => response,
        Err(ureq::Error::Transport(_)) => return None,
    };
    let status = response.status();
    Some((status, response.into_string().expect("a text body")))
}

/// Checks that the binary serves the API from a config file with its four
/// settings: the probes need no token, a contract route refuses a request
/// without the token and serves one with it, and the metrics route returns
/// the request counters. On Unix, SIGTERM then ends the process with a
/// success status, after its shutdown.
#[test]
fn the_server_serves_from_its_config_and_shuts_down_on_sigterm() {
    let directory = tempfile::tempdir().expect("tempdir");
    let bind = reserve_loopback_address();
    let config = directory.path().join("server.toml");
    std::fs::write(
        &config,
        format!(
            r#"bind = "{bind}"
content_token_secret = "smoke-content-token-secret"

[auth]
kind = "bearer_token"
token = "{TOKEN}"

[store]
kind = "local_fs"
root = "{}"
"#,
            directory.path().join("store").display()
        ),
    )
    .expect("write the config");
    let mut server = Server(
        Command::new(env!("CARGO_BIN_EXE_loonfs-server"))
            .arg("--config")
            .arg(&config)
            .spawn()
            .expect("spawn loonfs-server"),
    );
    let url = format!("http://{bind}");
    let get = |path: &str, token: Option<&str>| get(&url, path, token);

    wait_until("the server answers its health probe", || {
        get("/health", None).is_some()
    });
    assert_eq!(get("/readiness", None), Some((200, "ready".to_owned())));
    assert_eq!(
        get("/v0/namespaces", None).map(|(status, _)| status),
        Some(401),
        "a contract route needs the token"
    );
    assert_eq!(
        get("/v0/namespaces", Some(TOKEN)),
        Some((200, r#"{"namespaces":[]}"#.to_owned()))
    );
    assert_eq!(
        get("/metrics", None).map(|(status, _)| status),
        Some(401),
        "the metrics route needs the token"
    );
    let (status, metrics) = get("/metrics", Some(TOKEN)).expect("a scrape");
    assert_eq!(status, 200);
    assert!(
        metrics.contains("loonfs_server_requests_total{method=\"GET\",route=\"/v0/namespaces\","),
        "{metrics}"
    );

    #[cfg(unix)]
    {
        let sent = Command::new("kill")
            .args(["-TERM", &server.0.id().to_string()])
            .status()
            .expect("send SIGTERM");
        assert!(sent.success());
        wait_until("the server exits", || {
            server.0.try_wait().expect("poll the server").is_some()
        });
        let status = server.0.wait().expect("the server's exit status");
        assert!(status.success(), "a shutdown on SIGTERM exits with success");
    }
}
