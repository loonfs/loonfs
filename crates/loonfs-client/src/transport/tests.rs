//! Transport retry, identity, streaming, and timeout contracts.

use super::*;
use crate::namespace_path::NamespacePath;
use crate::operations::Operation;
use crate::{scripted_transport, ClientConfig, PayloadSource};
use crate::{CommitOptions, CreateDirectoryOptions, DeleteNamespaceOptions};
use futures::FutureExt as _;
use loonfs_test_support::clock::ManualClock;
use loonfs_types::CommitId;
use loonfs_types::CommitSeq;
use loonfs_types::CompleteUploadBody;
use loonfs_types::CreateUploadBody;
use loonfs_types::ErrorCode;
use loonfs_types::ObjectTransfer;
use loonfs_types::SnapshotId;
use loonfs_types::UploadId;
use std::assert_matches;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

#[derive(Debug)]
struct Layered {
    message: &'static str,
    cause: Option<Box<Layered>>,
}

impl std::fmt::Display for Layered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message)
    }
}

impl std::error::Error for Layered {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|cause| cause as &(dyn std::error::Error + 'static))
    }
}

/// Test clock that reports an expired deadline after its first read.
#[derive(Debug, Default)]
struct ExpiredAfterFirstRead {
    reads: AtomicU64,
}

impl MonotonicTimer for ExpiredAfterFirstRead {
    fn monotonic_now_ms(&self) -> u64 {
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            0
        } else {
            100
        }
    }
}

fn deadline_client(transport: &crate::scripted_transport::ScriptedTransport) -> Client {
    let mut client = scripted_transport::client(transport);
    client.transport_retry = TransportRetryPolicy {
        max_retries: 1,
        initial_backoff_ms: 0,
        max_backoff_ms: 0,
        operation_deadline_ms: 100,
    };
    client.timer = Arc::new(ExpiredAfterFirstRead::default());
    client
}

#[test]
fn send_errors_surface_the_root_cause_and_the_url() {
    let error = Layered {
        message: "error sending request",
        cause: Some(Box::new(Layered {
            message: "client error (Connect)",
            cause: Some(Box::new(Layered {
                message: "tcp connect error: Connection refused (os error 61)",
                cause: None,
            })),
        })),
    };

    let connect = render_send_error("http://127.0.0.1:9/v0/namespaces", &error, true, false);
    assert!(
        connect.contains("http://127.0.0.1:9/v0/namespaces"),
        "{connect}"
    );
    assert!(connect.contains("Connection refused"), "{connect}");
    assert!(connect.contains("`server_url`"), "{connect}");

    let timeout = render_send_error("http://h/v0", &error, false, true);
    assert!(timeout.contains("timed out"), "{timeout}");

    // A layer that restates its child is not repeated.
    let repeated = Layered {
        message: "outer: inner detail",
        cause: Some(Box::new(Layered {
            message: "inner detail",
            cause: None,
        })),
    };
    let rendered = render_send_error("http://h/v0", &repeated, false, false);
    assert!(rendered.contains("http://h/v0"), "{rendered}");
    assert!(rendered.contains("outer: inner detail"), "{rendered}");
    assert_eq!(rendered.matches("inner detail").count(), 1, "{rendered}");
}

/// Checks that the client retries the codes that clear on their own, and sends a request that
/// fails with `store_contention` once, because the server already retried its compare-and-swap.
#[tokio::test]
async fn store_contention_is_not_retried_by_the_client() {
    let namespace_id = loonfs_types::NamespaceId::parse("demo").expect("namespace id");
    let upload_id =
        loonfs_types::UploadId::parse("upl_00000000000000000000000001").expect("upload id");
    for (code, attempts) in [
        (ErrorCode::CommitQueueFull, 4),
        (ErrorCode::ServerBusy, 4),
        (ErrorCode::ShuttingDown, 4),
        (ErrorCode::StoreContention, 1),
    ] {
        let transport = scripted_transport::refusals(code, 4);
        let mut client = deadline_client(&transport);
        client.transport_retry = TransportRetryPolicy {
            initial_backoff_ms: 0,
            max_backoff_ms: 0,
            ..DEFAULT
        };
        client.timer = Arc::new(StdMonotonicTimer::default());
        let error = client
            .abort_upload(&namespace_id, &upload_id)
            .await
            .expect_err("every attempt is refused");
        assert_eq!(error.code(), Some(code));
        assert_eq!(transport.attempts(), attempts, "{code}");
    }
}

#[tokio::test]
async fn transport_retries_stop_when_the_operation_deadline_is_spent() {
    let transport = scripted_transport::failures(1);
    let client = deadline_client(&transport);

    client
        .call(&client.request(
            Operation::retry(Method::GET),
            "http://example.invalid/control",
        ))
        .await
        .expect_err("the spent deadline must preserve the first failure");

    assert_eq!(transport.attempts(), 1);
}

/// Checks that a content read retries without the operation deadline, both
/// buffered and streamed, and that a streamed read resends until its response
/// head arrives.
#[tokio::test]
async fn content_transfer_retries_are_exempt_from_the_operation_deadline() {
    let transport = scripted_transport::failure_then_success(b"content".to_vec());
    let client = deadline_client(&transport);
    let content = client.request(
        Operation::retry_without_deadline(Method::GET),
        "http://example.invalid/content",
    );

    let response = client
        .call(&content)
        .await
        .expect("the count-bounded content retry succeeds");
    assert_eq!(response.bytes, b"content");
    assert_eq!(transport.attempts(), 2);

    let transport = scripted_transport::failure_then_success(b"content".to_vec());
    let client = deadline_client(&transport);
    let mut stream = client
        .call_for_streamed_response(&content)
        .await
        .expect("the streamed read resends until a response head arrives")
        .body;
    let mut streamed = Vec::new();
    while let Some(chunk) = stream.next().await {
        streamed.extend_from_slice(&chunk.expect("a body chunk"));
    }
    assert_eq!(streamed, b"content");
    assert_eq!(transport.attempts(), 2);
}

fn service_client<S>(service: S, request_timeout_ms: Option<u64>) -> Client
where
    S: tower::Service<Request<Body>, Response = Response<Body>, Error = TransportError>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    Client::with_transport(
        ClientConfig {
            server_url: "http://127.0.0.1".to_owned(),
            auth_token: Some("test-token".into()),
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: request_timeout_ms.and_then(std::num::NonZeroU64::new),
            disable_transient_retry: true,
            ca_cert_path: None,
        },
        service,
        loonfs_types::Context::Service,
    )
    .expect("valid config")
}

#[tokio::test]
async fn services_receive_identical_body_and_identity_on_retries_but_not_provider_requests() {
    use loonfs_types::{Context, PrincipalId, PrincipalSet};
    use std::collections::BTreeSet;
    use std::sync::Mutex;

    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let service = tower::service_fn(move |request: Request<Body>| {
        let recorded = recorded.clone();
        async move {
            let (parts, body) = request.into_parts();
            let bytes = body.collect().await?.to_bytes();
            let mut recorded = recorded.lock().expect("requests lock");
            recorded.push((parts.method, parts.uri, parts.headers, bytes));
            if recorded.len() == 1 {
                let body = Body::from_stream(futures::stream::iter([
                    Ok(Bytes::from_static(b"partial")),
                    Err(std::io::Error::other("connection reset")),
                ]));
                Ok(Response::new(body))
            } else {
                Ok(Response::new(Body::from(Bytes::from_static(b"{}"))))
            }
        }
    });
    let mut client = service_client(service, None).with_context(Context::Principals(
        PrincipalSet::new(BTreeSet::from([
            PrincipalId::parse("usr_demo").expect("principal")
        ]))
        .expect("principals"),
    ));
    client.transport_retry_enabled = true;
    client.transport_retry.initial_backoff_ms = 0;
    client.transport_retry.max_backoff_ms = 0;
    let request = client
        .request(Operation::retry(Method::POST), "http://127.0.0.1/commits")
        .header("Loonfs-Actor", "actor")
        .json(&serde_json::json!({"key": "value"}))
        .expect("serialize the body");
    let decoded: serde_json::Value = client
        .send_json(request)
        .await
        .expect("body failure retried");
    assert_eq!(decoded, serde_json::json!({}));
    client
        .call(&WireRequest::presigned(
            Method::GET,
            "https://provider.invalid/object?signature=opaque",
            SendPolicy::Once,
        ))
        .await
        .expect("provider request");

    let requests = requests.lock().expect("requests lock");
    assert_eq!(requests.len(), 3);
    assert_eq!(requests[0], requests[1]);
    assert_eq!(requests[0].0, Method::POST);
    assert_eq!(requests[0].3, br#"{"key":"value"}"#.as_slice());
    let headers: Vec<_> = requests[0]
        .2
        .iter()
        .map(|(name, value)| (name.as_str(), value.to_str().expect("text")))
        .collect();
    assert_eq!(
        headers,
        vec![
            ("authorization", "Bearer test-token"),
            ("loonfs-principals", "usr_demo"),
            ("loonfs-actor", "actor"),
            ("content-type", "application/json"),
            ("content-length", "15"),
        ]
    );
    assert!(requests[0].2["authorization"].is_sensitive());
    assert!(requests[2].2.is_empty());
    assert_eq!(
        requests[2].1.to_string(),
        "https://provider.invalid/object?signature=opaque"
    );
}

/// Checks that a client built in the service context sends
/// `Loonfs-Context: service`, and that a client built with principals sends
/// `Loonfs-Principals` and no context.
#[tokio::test]
async fn a_client_sends_the_header_of_the_context_it_was_built_with() {
    use loonfs_types::{Context, PrincipalSet};
    use std::sync::Mutex;

    let principals: PrincipalSet = "usr_ada,grp_finance".parse().expect("principals");
    for (context, expected) in [
        (Context::Service, ("loonfs-context", "service")),
        (
            Context::Principals(principals),
            ("loonfs-principals", "grp_finance,usr_ada"),
        ),
    ] {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = requests.clone();
        let service = tower::service_fn(move |request: Request<Body>| {
            recorded
                .lock()
                .expect("requests lock")
                .push(request.headers().clone());
            async { Ok(Response::new(Body::from(Bytes::from_static(b"{}")))) }
        });
        let client = Client::with_transport(
            ClientConfig {
                server_url: "http://127.0.0.1".to_owned(),
                auth_token: None,
                actor_id: Some(loonfs_test_support::test_actor()),
                request_timeout_ms: None,
                disable_transient_retry: true,
                ca_cert_path: None,
            },
            service,
            context,
        )
        .expect("valid config");
        let request = client.request(Operation::retry(Method::GET), "http://127.0.0.1/entry");
        let _: serde_json::Value = client.send_json(request).await.expect("response");
        let requests = requests.lock().expect("requests lock");
        let identity: Vec<_> = requests[0]
            .iter()
            .filter(|(name, _)| name.as_str().starts_with("loonfs-"))
            .map(|(name, value)| (name.as_str(), value.to_str().expect("text")))
            .collect();
        assert_eq!(identity, vec![expected]);
    }
}

#[tokio::test]
async fn health_and_capabilities_omit_principal_context_headers() {
    use loonfs_types::{Context, PrincipalSet};
    use std::sync::Mutex;

    let requests = Arc::new(Mutex::new(Vec::new()));
    let recorded = requests.clone();
    let service = tower::service_fn(move |request: Request<Body>| {
        recorded
            .lock()
            .expect("requests lock")
            .push(request.headers().clone());
        let body = if request.uri().path() == "/v0/capabilities" {
            br#"{"protocol_version":"v0","api_groups":["filesystem/v0"]}"#.as_slice()
        } else {
            b"{}".as_slice()
        };
        async move { Ok(Response::new(Body::from(Bytes::from_static(body)))) }
    });
    let principals: PrincipalSet = "usr_ada".parse().expect("principals");
    let client = Client::with_transport(
        ClientConfig {
            server_url: "http://127.0.0.1".to_owned(),
            auth_token: None,
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: true,
            ca_cert_path: None,
        },
        service,
        Context::Principals(principals),
    )
    .expect("valid config");
    client.get_health().await.expect("health");
    client.get_capabilities().await.expect("capabilities");

    let requests = requests.lock().expect("requests lock");
    assert_eq!(requests.len(), 2);
    for headers in requests.iter() {
        assert!(
            !headers.contains_key("loonfs-context") && !headers.contains_key("loonfs-principals"),
            "deployment endpoints should not carry context headers: {headers:?}"
        );
    }
}

/// Checks that a retry waits the whole `Retry-After` the server asked for,
/// even above the policy's backoff cap, and that a wait the operation's
/// deadline can't fit returns the error without sending again.
#[tokio::test(start_paused = true)]
async fn retries_wait_the_whole_retry_after_or_stop_when_the_deadline_cannot_fit_it() {
    let transport = scripted_transport::script([
        scripted_transport::Outcome::RefusedRetryAfter(ErrorCode::ServerBusy, 10),
        scripted_transport::Outcome::Success(b"{}".to_vec()),
    ]);
    let mut client = scripted_transport::client(&transport);
    client.transport_retry = TransportRetryPolicy {
        initial_backoff_ms: 0,
        max_backoff_ms: 2_000,
        ..DEFAULT
    };
    let request = client.request(
        Operation::retry(Method::GET),
        "http://example.invalid/control",
    );
    let mut call = std::pin::pin!(client.call(&request));
    assert!(futures::poll!(&mut call).is_pending());
    assert_eq!(transport.attempts(), 1);
    tokio::time::advance(Duration::from_millis(9_999)).await;
    assert!(
        futures::poll!(&mut call).is_pending(),
        "the retry waits the whole Retry-After, not the backoff cap"
    );
    tokio::time::advance(Duration::from_millis(1)).await;
    call.now_or_never()
        .expect("the wait is over")
        .expect("the second attempt succeeds");
    assert_eq!(transport.attempts(), 2);

    let transport = scripted_transport::script([scripted_transport::Outcome::RefusedRetryAfter(
        ErrorCode::ServerBusy,
        DEFAULT.operation_deadline_ms / 1_000 + 1,
    )]);
    let client = scripted_transport::client(&transport);
    let request = client.request(
        Operation::retry(Method::GET),
        "http://example.invalid/control",
    );
    let error = client
        .call(&request)
        .now_or_never()
        .expect("a wait past the deadline returns at once")
        .expect_err("the refusal is returned");
    assert_eq!(error.code(), Some(ErrorCode::ServerBusy));
    assert_eq!(transport.attempts(), 1);
}

#[test]
fn retry_after_parses_delta_seconds() {
    let mut headers = http::HeaderMap::new();
    assert_eq!(parse_retry_after_ms(&headers), None);
    headers.insert(http::header::RETRY_AFTER, "5".parse().expect("header"));
    assert_eq!(parse_retry_after_ms(&headers), Some(5_000));
    headers.insert(
        http::header::RETRY_AFTER,
        "Wed, 21 Oct 2015 07:28:00 GMT".parse().expect("header"),
    );
    assert_eq!(parse_retry_after_ms(&headers), None);
}

fn timed_client<S>(service: S, timeout: Option<u64>) -> (Client, Arc<ManualClock>)
where
    S: tower::Service<Request<Body>, Response = Response<Body>, Error = TransportError>
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let clock = Arc::new(ManualClock::new(0));
    let mut client = service_client(service, timeout);
    client.timer = clock.clone();
    (client, clock)
}

async fn advance_time(clock: &ManualClock, elapsed_ms: u64) {
    clock.advance_ms(elapsed_ms);
    tokio::time::advance(Duration::from_millis(elapsed_ms)).await;
}

fn pending_chunks(count: usize) -> (Vec<tokio::sync::oneshot::Sender<Bytes>>, PayloadStream) {
    let (senders, receivers): (Vec<_>, Vec<_>) =
        (0..count).map(|_| tokio::sync::oneshot::channel()).unzip();
    let chunks = futures::stream::iter(receivers)
        .then(|receiver| async { receiver.await.map_err(std::io::Error::other) })
        .boxed();
    (senders, chunks)
}

#[tokio::test(start_paused = true)]
async fn service_timeouts_cover_readiness_headers_and_streamed_bodies() {
    for (timeout, elapsed_ms) in [(None, 60_001), (Some(25), 25)] {
        let transport =
            scripted_transport::script([scripted_transport::Outcome::Success(Vec::new())]);
        let (client, clock) = timed_client(transport.clone(), timeout);
        let request = client.request(
            Operation::retry_without_deadline(Method::PUT),
            "http://127.0.0.1/content",
        );
        let upload = client.call_streamed_once(&request, futures::stream::pending().boxed(), None);
        tokio::pin!(upload);
        assert!(futures::poll!(&mut upload).is_pending());
        advance_time(&clock, elapsed_ms).await;
        let error = upload
            .now_or_never()
            .expect("request should finish")
            .expect_err("upload timeout");
        assert_matches!(error, ClientError::Http(message) if message.contains("timed out"));
        assert_eq!(transport.attempts(), 1);
        assert_eq!(transport.sent()[0].body_bytes(), 0);

        let service = tower::service_fn(|_: Request<Body>| {
            std::future::pending::<std::result::Result<Response<Body>, TransportError>>()
        });
        let (client, clock) = timed_client(service, timeout);
        let headers = client.get_health();
        tokio::pin!(headers);
        assert!(futures::poll!(&mut headers).is_pending());
        advance_time(&clock, elapsed_ms).await;
        let error = headers
            .now_or_never()
            .expect("request should finish")
            .expect_err("header timeout");
        assert_matches!(error, ClientError::Http(message) if message.contains("timed out"));

        let service = tower::service_fn(|_: Request<Body>| async {
            Ok(Response::new(Body::from_stream(
                futures::stream::pending::<std::io::Result<Bytes>>(),
            )))
        });
        let (client, clock) = timed_client(service, timeout);
        let mut stream = client
            .call_for_streamed_response(&client.request(
                Operation::retry_without_deadline(Method::GET),
                "http://127.0.0.1/content",
            ))
            .await
            .expect("response headers")
            .body;
        let chunk = stream.next();
        tokio::pin!(chunk);
        assert!(futures::poll!(&mut chunk).is_pending());
        advance_time(&clock, elapsed_ms).await;
        let error = chunk
            .now_or_never()
            .expect("request should finish")
            .expect("body result")
            .expect_err("body timeout");
        assert!(error.to_string().contains("timed out"));
    }
    #[derive(Clone)]
    struct PendingService;
    impl tower::Service<Request<Body>> for PendingService {
        type Response = Response<Body>;
        type Error = TransportError;
        type Future = std::future::Pending<std::result::Result<Self::Response, Self::Error>>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<std::result::Result<(), Self::Error>> {
            std::task::Poll::Pending
        }

        fn call(&mut self, _: Request<Body>) -> Self::Future {
            std::future::pending()
        }
    }
    for (timeout, elapsed_ms) in [(None, 60_001), (Some(25), 25)] {
        let (client, clock) = timed_client(PendingService, timeout);
        let request = client.get_health();
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        advance_time(&clock, elapsed_ms).await;
        let error = request
            .now_or_never()
            .expect("request should finish")
            .expect_err("readiness timeout");
        assert_matches!(error, ClientError::Http(message) if message.contains("timed out"));
    }
}

#[tokio::test(start_paused = true)]
async fn upload_progress_resets_inactivity_without_resetting_the_request_deadline() {
    for timeout in [None, Some(90_000)] {
        let transport = scripted_transport::script([scripted_transport::Outcome::Success(
            b"uploaded".to_vec(),
        )]);
        let (client, clock) = timed_client(transport.clone(), timeout);
        let (senders, chunks) = pending_chunks(5);
        let request = client.request(
            Operation::retry_without_deadline(Method::PUT),
            "http://127.0.0.1/content",
        );
        let upload = client.call_streamed_once(&request, chunks, Some(15));
        tokio::pin!(upload);
        for (index, sender) in senders.into_iter().enumerate() {
            assert!(futures::poll!(&mut upload).is_pending());
            if timeout.is_some() && index == 2 {
                advance_time(&clock, 30_000).await;
                let error = upload
                    .as_mut()
                    .now_or_never()
                    .expect("request should finish at its deadline")
                    .expect_err("total deadline");
                assert_matches!(
                    error,
                    ClientError::Http(message) if message.contains("timed out")
                );
                assert_eq!(transport.sent()[0].body_chunks, vec![3; 2]);
                break;
            }
            advance_time(&clock, if index == 0 { 20_000 } else { 40_000 }).await;
            sender
                .send(Bytes::from_static(b"one"))
                .expect("body reader");
        }
        if timeout.is_none() {
            assert_eq!(
                upload
                    .now_or_never()
                    .expect("upload should finish")
                    .expect("progressing upload"),
                b"uploaded"
            );
            assert_eq!(clock.now_ms(), 180_000);
            assert_eq!(transport.sent()[0].body_chunks, vec![3; 5]);
        }
        assert_eq!(transport.attempts(), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn response_progress_resets_inactivity_without_resetting_total_deadlines() {
    for (configured, attempt) in [(None, None), (Some(90_000), None), (None, Some(90_000))] {
        let (senders, chunks) = pending_chunks(3);
        let (headers_ready, headers_wait) = tokio::sync::oneshot::channel::<()>();
        let response = Arc::new(std::sync::Mutex::new(Some((headers_wait, chunks))));
        let service = tower::service_fn(move |_: Request<Body>| {
            let (headers_wait, chunks) = response
                .lock()
                .expect("response lock")
                .take()
                .expect("one response");
            async move {
                headers_wait.await.expect("response headers");
                Ok(Response::new(Body::from_stream(chunks)))
            }
        });
        let (client, clock) = timed_client(service, configured);
        let request = client
            .build(
                &client.request(Operation::retry(Method::GET), "http://127.0.0.1/content"),
                Body::empty(),
                Some(0),
            )
            .expect("request");
        let response = client.send(request, attempt.map(Duration::from_millis));
        tokio::pin!(response);
        assert!(futures::poll!(&mut response).is_pending());
        advance_time(&clock, 40_000).await;
        headers_ready.send(()).expect("header wait");
        let response = response
            .now_or_never()
            .expect("headers should arrive")
            .map_err(|failure| failure.error)
            .expect("response");
        let mut body = response.body;
        for (index, sender) in senders.into_iter().enumerate() {
            let chunk = body.frame();
            tokio::pin!(chunk);
            assert!(futures::poll!(&mut chunk).is_pending());
            if (configured.is_some() || attempt.is_some()) && index == 1 {
                advance_time(&clock, 10_000).await;
                let error = chunk
                    .now_or_never()
                    .expect("request should finish at its deadline")
                    .expect("body result")
                    .expect_err("total deadline");
                assert!(error.is_timeout());
                break;
            }
            advance_time(&clock, 40_000).await;
            sender
                .send(Bytes::from_static(b"one"))
                .expect("body reader");
            let frame = chunk
                .now_or_never()
                .expect("chunk should arrive")
                .expect("body result")
                .expect("progressing response");
            assert_eq!(frame.into_data().expect("data frame"), b"one".as_slice());
        }
        if configured.is_none() && attempt.is_none() {
            assert!(body
                .frame()
                .now_or_never()
                .expect("body should finish")
                .is_none());
            assert_eq!(clock.now_ms(), 160_000);
        }
    }
}

#[test]
fn retries_cover_transport_failures_and_unavailability_only() {
    let api = |code: &str| ClientError::Api {
        status: 503,
        response: Box::new(ErrorResponse {
            code: code.to_owned(),
            feature: None,
            message: String::new(),
            param: None,
            request_id: None,
            details: None,
        }),
    };
    assert!(ClientError::Http("reset".to_owned()).retryable_without_operator_action());
    assert!(api("server_busy").retryable_without_operator_action());
    assert!(api("commit_queue_full").retryable_without_operator_action());
    assert!(api("shutting_down").retryable_without_operator_action());
    assert!(!api("server_error").retryable_without_operator_action());
    assert!(!api("store_contention").retryable_without_operator_action());
    assert!(!api("maintenance_required").retryable_without_operator_action());
    assert!(!api("index_lagging").retryable_without_operator_action());
    // An unknown outcome, including a request that the server cancelled at
    // its deadline, uses 503 but is not safe to retry automatically. The
    // caller must first determine whether a mutation completed.
    assert!(!api("outcome_unknown").retryable_without_operator_action());
    // Reading or writing local data failed, so a resend would fail the same
    // way.
    assert!(!ClientError::Io("disk full".to_owned()).retryable_without_operator_action());
    // A non-envelope status is retried when it says the request didn't
    // arrive in time or the responder is busy or failing for the moment, and
    // not when it refuses the request.
    let non_envelope = |status: u16, provider_code: Option<&str>| ClientError::HttpStatus {
        status,
        provider_code: provider_code.map(str::to_owned),
        detail: "expected value at line 1 column 1".to_owned(),
    };
    assert!(non_envelope(502, None).retryable_without_operator_action());
    assert!(non_envelope(503, Some("SlowDown")).retryable_without_operator_action());
    assert!(non_envelope(408, None).retryable_without_operator_action());
    assert!(!non_envelope(400, Some("ExpiredToken")).retryable_without_operator_action());
    assert!(!non_envelope(403, Some("AccessDenied")).retryable_without_operator_action());
    for refused in [501, 505, 507, 511] {
        assert!(
            !non_envelope(refused, None).retryable_without_operator_action(),
            "{refused}"
        );
    }
}

/// Checks that a request without an operation deadline waits a
/// `Retry-After` of 30 minutes, and that a longer one returns the error
/// without sending again.
#[tokio::test(start_paused = true)]
async fn a_retry_after_above_thirty_minutes_ends_the_retries() {
    let limit_seconds = MAX_RETRY_AFTER_MS / 1_000;
    let transport = scripted_transport::script([
        scripted_transport::Outcome::RefusedRetryAfter(ErrorCode::ServerBusy, limit_seconds),
        scripted_transport::Outcome::Success(b"{}".to_vec()),
    ]);
    let client = scripted_transport::client(&transport);
    let request = client.request(
        Operation::retry_without_deadline(Method::GET),
        "http://example.invalid/control",
    );
    let mut call = std::pin::pin!(client.call(&request));
    assert!(futures::poll!(&mut call).is_pending());
    tokio::time::advance(Duration::from_millis(MAX_RETRY_AFTER_MS)).await;
    call.now_or_never()
        .expect("the wait is over")
        .expect("the second attempt succeeds");
    assert_eq!(transport.attempts(), 2);

    let transport = scripted_transport::script([scripted_transport::Outcome::RefusedRetryAfter(
        ErrorCode::ServerBusy,
        limit_seconds + 1,
    )]);
    let client = scripted_transport::client(&transport);
    let request = client.request(
        Operation::retry_without_deadline(Method::GET),
        "http://example.invalid/control",
    );
    let error = client
        .call(&request)
        .now_or_never()
        .expect("a wait above the limit returns at once")
        .expect_err("the refusal is returned");
    assert_eq!(error.code(), Some(ErrorCode::ServerBusy));
    assert_eq!(transport.attempts(), 1);
}

#[tokio::test]
async fn a_request_that_cant_be_built_is_refused_without_a_send() {
    let transport = scripted_transport::script([]);
    let client = scripted_transport::client(&transport);
    let request = WireRequest::presigned(
        Method::PUT,
        "http://example.invalid/an object",
        SendPolicy::RetryWithoutDeadline,
    )
    .header("x-signed", "line\nbreak");
    let error = client
        .call(&request)
        .await
        .expect_err("the presigned request isn't valid");
    assert_matches!(&error, ClientError::Protocol(message) if message.contains("can't be built"));
    assert!(!error.retryable_without_operator_action());
    assert_eq!(transport.attempts(), 0);
}

/// Returns a presigned PUT transfer to the relative URL `/object`.
fn presigned_put_to_a_relative_url() -> ObjectTransfer {
    ObjectTransfer::PresignedUrl {
        method: "PUT".to_owned(),
        url: "/object".to_owned(),
        headers: std::collections::BTreeMap::new(),
        expires_at_ms: 1,
    }
}

#[tokio::test]
async fn a_presigned_put_to_a_relative_url_is_refused_without_a_send() {
    let (client, calls) = scripted_transport::counted_reqwest_client();
    let error = client
        .upload_via_presigned_url(&presigned_put_to_a_relative_url(), b"direct")
        .await
        .expect_err("a relative presigned URL");
    assert_matches!(
        &error,
        ClientError::Protocol(message) if message.contains("`/object`"),
        "unexpected error: {error}"
    );
    assert!(!error.retryable_without_operator_action());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_part_upload_to_a_relative_url_is_refused_without_a_send() {
    let (client, calls) = scripted_transport::counted_reqwest_client();
    let error = client
        .upload_part_via_presigned_url(
            1,
            &presigned_put_to_a_relative_url(),
            loonfs_types::Checksum::crc32c(b"part"),
            Bytes::from_static(b"part"),
        )
        .await
        .expect_err("a relative presigned URL");
    assert_matches!(
        &error,
        ClientError::Protocol(message) if message.contains("`/object`"),
        "unexpected error: {error}"
    );
    assert!(!error.retryable_without_operator_action());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_failed_read_of_the_source_is_a_local_failure() {
    let transport =
        scripted_transport::script([scripted_transport::Outcome::Success(b"unused".to_vec())]);
    let client = scripted_transport::client(&transport);
    let request = client.request(
        Operation::retry_without_deadline(Method::PUT),
        "http://127.0.0.1/content",
    );
    let source = futures::stream::iter([
        Ok(Bytes::from_static(b"some")),
        Err(std::io::Error::other("disk read failed")),
    ])
    .boxed();
    let error = client
        .call_streamed_once(&request, source, None)
        .await
        .expect_err("the source failed");
    assert_matches!(
        &error,
        ClientError::Io(message) if message.contains("disk read failed"),
        "unexpected error: {error}"
    );
    assert!(!error.retryable_without_operator_action());
}

#[tokio::test]
async fn transport_failures_resend_up_to_the_attempt_cap() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let max_attempts = DEFAULT.max_retries as usize + 1;
    let transport = crate::scripted_transport::failures(max_attempts);
    let retrying = scripted_transport::client(&transport);
    let error = retrying
        .get_namespace(&namespace_id)
        .await
        .expect_err("dropped connections must fail");
    assert_matches!(error, ClientError::Http(_));
    assert_eq!(transport.attempts(), max_attempts);

    let transport = crate::scripted_transport::failures(1);
    let single_shot = Client::with_transport(
        ClientConfig {
            server_url: "http://example.invalid".to_owned(),
            auth_token: None,
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: true,
            ca_cert_path: None,
        },
        transport.clone(),
        loonfs_types::Context::Service,
    )
    .expect("valid client config");
    single_shot
        .get_namespace(&namespace_id)
        .await
        .expect_err("dropped connection must fail without retry");
    assert_eq!(transport.attempts(), 1);
}

/// Sends `call` through a transport that drops the first connection and
/// answers the second, and returns the number of attempts the call made.
async fn attempts<T>(call: impl AsyncFnOnce(Client) -> Result<T>) -> usize {
    let transport = scripted_transport::failure_then_success(b"{}".to_vec());
    let _ = call(scripted_transport::client(&transport)).await;
    transport.attempts()
}

/// Checks that each client method sends with its operation's retry policy:
/// once where a resend could apply the request twice, and again after a
/// dropped connection where a resend is safe.
#[tokio::test]
async fn retry_policy_sets_how_often_each_client_method_sends() {
    let namespace_id = &NamespaceId::parse("demo").expect("valid namespace id");
    let fork_id = &NamespaceId::parse("fork").expect("valid id");
    let upload_id = &UploadId::parse("upl_00000000000000000000000001").expect("valid upload id");
    let delete_options = &DeleteNamespaceOptions {
        expected_head_seq: Some(CommitSeq(7)),
    };
    let directory = &NamespacePath::parse("demo", "/docs").expect("valid namespace path");
    let directory_options = &CreateDirectoryOptions {
        commit: CommitOptions {
            commit_id: Some(
                CommitId::parse("c_00000000000000000000000000000001").expect("valid commit id"),
            ),
            ..Default::default()
        },
        ..Default::default()
    };
    let snapshot_options = &crate::CreateSnapshotOptions {
        name: Some("backup".to_owned()),
        ttl_ms: std::num::NonZeroU64::new(10_000),
    };
    let snapshot_id =
        &SnapshotId::parse("snp_0000000000000g000000000001").expect("valid snapshot id");
    let presigned = &ObjectTransfer::PresignedUrl {
        method: "PUT".to_owned(),
        url: "http://example.invalid/upload".to_owned(),
        headers: std::collections::BTreeMap::new(),
        expires_at_ms: 1,
    };
    let cases = [
        (
            "create_namespace",
            attempts(async |client| client.create_namespace(Some(namespace_id)).await).await,
            1,
        ),
        (
            "fork_namespace",
            attempts(async |client| client.fork_namespace(namespace_id, Some(fork_id)).await).await,
            1,
        ),
        (
            "delete_namespace_with_options",
            attempts(async |client| {
                client
                    .delete_namespace_with_options(namespace_id, delete_options)
                    .await
            })
            .await,
            1,
        ),
        (
            "create_directory_with_options with a commit id",
            attempts(async |client| {
                client
                    .create_directory_with_options(directory, directory_options)
                    .await
            })
            .await,
            2,
        ),
        (
            "create_upload",
            attempts(async |client| {
                client
                    .create_upload(namespace_id, &CreateUploadBody::ServiceProxied {})
                    .await
            })
            .await,
            1,
        ),
        (
            "create_direct_put_upload_target",
            attempts(async |client| {
                client
                    .create_direct_put_upload_target(namespace_id, Some(6))
                    .await
            })
            .await,
            1,
        ),
        (
            "upload_via_presigned_url",
            attempts(async |client| client.upload_via_presigned_url(presigned, b"direct").await)
                .await,
            1,
        ),
        (
            "put_upload_content",
            attempts(async |client| {
                client
                    .put_upload_content(namespace_id, upload_id, b"content")
                    .await
            })
            .await,
            2,
        ),
        (
            "complete_upload",
            attempts(async |client| {
                client
                    .complete_upload(
                        namespace_id,
                        upload_id,
                        &CompleteUploadBody::ServiceProxied {},
                    )
                    .await
            })
            .await,
            2,
        ),
        (
            "create_snapshot_with_options",
            attempts(async |client| {
                client
                    .create_snapshot_with_options(namespace_id, snapshot_options)
                    .await
            })
            .await,
            1,
        ),
        (
            "delete_snapshot",
            attempts(async |client| client.delete_snapshot(namespace_id, snapshot_id).await).await,
            2,
        ),
        (
            "get_namespace_diagnostics",
            attempts(async |client| client.get_namespace_diagnostics(namespace_id).await).await,
            2,
        ),
        (
            "get_due_maintenance",
            attempts(async |client| client.get_due_maintenance(namespace_id).await).await,
            2,
        ),
    ];
    for (name, actual, expected) in cases {
        assert_eq!(actual, expected, "{name}");
    }
}

/// Builds a client for `http://example.invalid` with no actor, sending every
/// request through `transport`.
fn client_without_actor(transport: &scripted_transport::ScriptedTransport) -> Client {
    Client::with_transport(
        ClientConfig {
            server_url: "http://example.invalid".to_owned(),
            auth_token: None,
            actor_id: None,
            request_timeout_ms: None,
            disable_transient_retry: true,
            ca_cert_path: None,
        },
        transport.clone(),
        loonfs_types::Context::Service,
    )
    .expect("valid client config")
}

/// Checks that a mutation sends the client's actor as `Loonfs-Actor`, and
/// that `with_actor` sends its own actor while the original client keeps
/// sending the configured one.
#[tokio::test]
async fn a_mutation_sends_the_actor_of_its_client() {
    let directory = NamespacePath::parse("demo", "/docs").expect("valid namespace path");
    let other = loonfs_types::ActorId::parse("other-actor").expect("valid actor id");
    let transport = scripted_transport::script(
        std::iter::repeat_with(|| scripted_transport::Outcome::Success(b"{}".to_vec())).take(3),
    );
    let client = scripted_transport::client(&transport);
    let overridden = client.with_actor(other.clone());
    assert_eq!(client.actor(), Some(&loonfs_test_support::test_actor()));
    assert_eq!(overridden.actor(), Some(&other));

    for sender in [&client, &overridden, &client] {
        let _ = sender.create_directory(&directory).await;
    }

    let actors: Vec<_> = transport
        .sent()
        .iter()
        .map(|sent| sent.header("Loonfs-Actor").map(str::to_owned))
        .collect();
    assert_eq!(
        actors,
        vec![
            Some("test-actor".to_owned()),
            Some("other-actor".to_owned()),
            Some("test-actor".to_owned()),
        ]
    );
}

/// Checks that a client without an actor reads, and refuses a mutation with
/// a missing `actor` field before it sends a request.
#[tokio::test]
async fn a_client_without_an_actor_reads_but_refuses_a_mutation() {
    let spec = NamespacePath::parse("demo", "/notes.txt").expect("valid namespace path");
    let transport =
        scripted_transport::script([scripted_transport::Outcome::Success(b"content".to_vec())]);
    let client = client_without_actor(&transport);
    assert_eq!(client.actor(), None);

    let error = client
        .create_directory(&spec)
        .await
        .expect_err("a mutation needs an actor");
    assert_matches!(
        error,
        ClientError::ConfigField(loonfs_types::config::ConfigFieldError::Missing {
            field: "actor_id"
        })
    );
    assert_eq!(transport.attempts(), 0);

    assert_eq!(
        client
            .read_file(&spec)
            .await
            .expect("a read needs no actor"),
        b"content"
    );
    assert_eq!(transport.attempts(), 1);
    assert_eq!(transport.sent()[0].header("Loonfs-Actor"), None);
}

/// Checks that a streamed write on a client without an actor fails before
/// the source is polled or a request is sent, so a caller streaming standard
/// input keeps its bytes.
#[tokio::test]
async fn a_client_without_an_actor_refuses_a_streamed_write_before_reading_it() {
    let spec = NamespacePath::parse("demo", "/notes.txt").expect("valid namespace path");
    let transport = scripted_transport::script(std::iter::empty());
    let client = client_without_actor(&transport);
    let polls = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&polls);
    let stream = futures::stream::poll_fn(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        std::task::Poll::Ready(Some(Ok(bytes::Bytes::from_static(b"content"))))
    });
    let error = client
        .put_file_stream(&spec, PayloadSource::stream(Box::pin(stream)))
        .await
        .expect_err("a streamed write needs an actor");
    assert_matches!(
        error,
        ClientError::ConfigField(loonfs_types::config::ConfigFieldError::Missing {
            field: "actor_id"
        })
    );
    assert_eq!(transport.attempts(), 0);
    assert_eq!(polls.load(Ordering::SeqCst), 0);
}

/// Checks that a namespace created or forked without an ID sends a body
/// without one, so the server generates the ID.
#[tokio::test]
async fn a_namespace_created_or_forked_without_an_id_sends_none() {
    let source = NamespaceId::parse("demo").expect("valid namespace id");
    let transport = scripted_transport::script(
        std::iter::repeat_with(|| scripted_transport::Outcome::Success(b"{}".to_vec())).take(3),
    );
    let client = scripted_transport::client(&transport);
    let _ = client.create_namespace(None).await;
    let _ = client.fork_namespace(&source, None).await;
    let _ = client
        .fork_namespace_for_rebase(&source, &source, None)
        .await;

    let bodies: Vec<serde_json::Value> = transport
        .sent()
        .iter()
        .map(|sent| serde_json::from_slice(&sent.body).expect("json body"))
        .collect();
    assert_eq!(
        bodies,
        vec![
            serde_json::json!({}),
            serde_json::json!({}),
            serde_json::json!({"source_namespace_id": "demo"}),
        ]
    );
}

/// Checks that a close of a writer session is sent without the operation
/// deadline: two attempts that each end at the 60-second inactivity timeout
/// take longer than the 90-second deadline, and the third attempt, which
/// joins the server's close, returns `closed`.
#[tokio::test(start_paused = true)]
async fn a_close_of_a_writer_session_retries_past_the_operation_deadline_until_an_attempt_returns()
{
    let calls = Arc::new(AtomicU64::new(0));
    let service = tower::service_fn({
        let calls = Arc::clone(&calls);
        move |_: Request<Body>| {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if call < 2 {
                    std::future::pending::<()>().await;
                }
                let body = serde_json::json!({
                    "namespace_id": "demo",
                    "outcome": "closed",
                    "drained_commits": 1,
                    "tail_folded": true,
                });
                Ok::<_, TransportError>(
                    Response::builder()
                        .status(StatusCode::OK)
                        .header(http::header::CONTENT_TYPE, "application/json")
                        .body(Body::from(Bytes::from(body.to_string())))
                        .expect("response"),
                )
            }
        }
    });
    let clock = Arc::new(ManualClock::new(0));
    let mut client = Client::with_transport(
        ClientConfig {
            server_url: "http://127.0.0.1".to_owned(),
            auth_token: Some("test-token".into()),
            actor_id: None,
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path: None,
        },
        service,
        loonfs_types::Context::Service,
    )
    .expect("valid config");
    client.timer = clock.clone();
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");

    let close = client.close_writer_session(&namespace_id);
    tokio::pin!(close);
    for attempt in 1..=2 {
        while calls.load(Ordering::SeqCst) < attempt {
            assert!(futures::poll!(&mut close).is_pending());
            tokio::time::advance(Duration::from_millis(250)).await;
        }
        assert!(futures::poll!(&mut close).is_pending());
        advance_time(&clock, 60_001).await;
    }
    let response = close.await.expect("the third attempt's close");
    assert_eq!(
        response.outcome,
        loonfs_types::CloseWriterSessionOutcome::Closed {
            drained_commits: 1,
            tail_folded: true,
        }
    );
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
