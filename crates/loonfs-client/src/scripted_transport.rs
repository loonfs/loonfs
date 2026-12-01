//! Scripted services and request observations for client tests.

use crate::{Body, Client, ClientConfig, TransportError};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::StreamExt as _;
use http::{Request, Response};
use http_body_util::BodyExt as _;
use loonfs_types::{ErrorCode, ErrorResponse};
use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tower::{Service, ServiceExt as _};

pub(crate) enum Outcome {
    TransportFailure,
    Success(Vec<u8>),
    /// A 200 response whose body sends these bytes and then fails, as a
    /// connection that drops while the body is read does.
    BodyFailure(Vec<u8>),
    PartAccepted(String),
    /// A 206 response with this `Content-Range` header and body.
    PartialContent(String, Vec<u8>),
    /// A 503 error envelope with this code.
    Refused(ErrorCode),
    /// A 503 error envelope with this code and a `Retry-After` of this many
    /// seconds.
    RefusedRetryAfter(ErrorCode, u64),
    /// A storage provider's XML error with this status and code.
    ProviderRefused(http::StatusCode, &'static str),
}

struct State {
    outcomes: VecDeque<Outcome>,
    sent: Vec<SentRequest>,
}

#[derive(Debug, Clone)]
pub(crate) struct SentRequest {
    pub url: String,
    pub headers: Vec<(String, String)>,
    pub body_chunks: Vec<usize>,
    pub body: Vec<u8>,
}

impl SentRequest {
    pub(crate) fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    pub(crate) fn body_bytes(&self) -> usize {
        self.body_chunks.iter().sum()
    }

    pub(crate) fn largest_body_chunk(&self) -> usize {
        self.body_chunks.iter().copied().max().unwrap_or(0)
    }
}

#[derive(Clone)]
pub(crate) struct ScriptedTransport(Arc<Mutex<State>>);

impl ScriptedTransport {
    pub(crate) fn attempts(&self) -> usize {
        self.0
            .lock()
            .expect("script lock should not be poisoned")
            .sent
            .len()
    }

    pub(crate) fn sent(&self) -> Vec<SentRequest> {
        self.0
            .lock()
            .expect("script lock should not be poisoned")
            .sent
            .clone()
    }
}

pub(crate) fn failures(count: usize) -> ScriptedTransport {
    script(std::iter::repeat_with(|| Outcome::TransportFailure).take(count))
}

pub(crate) fn refusals(code: ErrorCode, count: usize) -> ScriptedTransport {
    script(std::iter::repeat_with(|| Outcome::Refused(code)).take(count))
}

pub(crate) fn failure_then_success(body: Vec<u8>) -> ScriptedTransport {
    script([Outcome::TransportFailure, Outcome::Success(body)])
}

/// A client for `http://example.invalid` that sends every request through
/// `transport`.
pub(crate) fn client(transport: &ScriptedTransport) -> Client {
    Client::with_transport(
        ClientConfig {
            server_url: "http://example.invalid".to_owned(),
            auth_token: None,
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: false,
            ca_cert_path: None,
        },
        transport.clone(),
        loonfs_types::Context::Service,
    )
    .expect("valid client config")
}

/// Returns a client for `http://127.0.0.1:1` that sends every request
/// through the reqwest transport, and a counter of the calls that reach the
/// transport.
pub(crate) fn counted_reqwest_client() -> (Client, Arc<AtomicUsize>) {
    let config = ClientConfig {
        server_url: "http://127.0.0.1:1".to_owned(),
        auth_token: None,
        actor_id: Some(loonfs_test_support::test_actor()),
        request_timeout_ms: None,
        disable_transient_retry: false,
        ca_cert_path: None,
    };
    let reqwest = crate::reqwest_transport::service(&config).expect("the reqwest transport");
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = {
        let calls = calls.clone();
        tower::service_fn(move |request: Request<Body>| {
            calls.fetch_add(1, Ordering::SeqCst);
            reqwest.clone().oneshot(request)
        })
    };
    let client = Client::with_transport(config, counted, loonfs_types::Context::Service)
        .expect("valid client config");
    (client, calls)
}

pub(crate) fn script(outcomes: impl IntoIterator<Item = Outcome>) -> ScriptedTransport {
    ScriptedTransport(Arc::new(Mutex::new(State {
        outcomes: outcomes.into_iter().collect(),
        sent: Vec::new(),
    })))
}

impl Service<Request<Body>> for ScriptedTransport {
    type Response = Response<Body>;
    type Error = TransportError;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: Request<Body>) -> Self::Future {
        let (outcome, index) = {
            let mut state = self.0.lock().expect("script lock should not be poisoned");
            let index = state.sent.len();
            state.sent.push(SentRequest {
                url: request.uri().to_string(),
                headers: request
                    .headers()
                    .iter()
                    .map(|(name, value)| {
                        (
                            name.to_string(),
                            value.to_str().expect("header should be text").to_owned(),
                        )
                    })
                    .collect(),
                body_chunks: Vec::new(),
                body: Vec::new(),
            });
            (
                state
                    .outcomes
                    .pop_front()
                    .expect("script should cover every request"),
                index,
            )
        };
        let state = self.0.clone();
        Box::pin(async move {
            let mut body = request.into_body();
            while let Some(frame) = body.frame().await {
                let frame = frame?;
                if let Some(bytes) = frame.data_ref() {
                    let mut state = state.lock().expect("script lock should not be poisoned");
                    let sent = &mut state.sent[index];
                    sent.body_chunks.push(bytes.len());
                    sent.body.extend_from_slice(bytes);
                }
            }
            match outcome {
                Outcome::TransportFailure => Err(TransportError::new(std::io::Error::other(
                    "injected transport failure",
                ))),
                Outcome::Success(bytes) => Ok(Response::new(Body::from(Bytes::from(bytes)))),
                Outcome::BodyFailure(bytes) => Ok(Response::new(Body::from_stream(
                    futures::stream::iter([
                        Ok(Bytes::from(bytes)),
                        Err(std::io::Error::other("connection reset")),
                    ])
                    .boxed(),
                ))),
                Outcome::PartAccepted(etag) => Ok(Response::builder()
                    .header(http::header::ETAG, etag)
                    .body(Body::empty())
                    .expect("etag should be a valid header value")),
                Outcome::PartialContent(content_range, bytes) => Ok(Response::builder()
                    .status(http::StatusCode::PARTIAL_CONTENT)
                    .header(http::header::CONTENT_RANGE, content_range)
                    .body(Body::from(Bytes::from(bytes)))
                    .expect("a content range should be a valid header value")),
                Outcome::Refused(code) => Ok(refusal(code, None)),
                Outcome::RefusedRetryAfter(code, seconds) => Ok(refusal(code, Some(seconds))),
                Outcome::ProviderRefused(status, code) => Ok(Response::builder()
                    .status(status)
                    .body(Body::from(Bytes::from(format!(
                        "<Error><Code>{code}</Code></Error>"
                    ))))
                    .expect("a provider error response should build")),
            }
        })
    }
}

/// Builds a 503 error envelope with `code`, with a `Retry-After` header when
/// `retry_after_seconds` is set.
fn refusal(code: ErrorCode, retry_after_seconds: Option<u64>) -> Response<Body> {
    let body = serde_json::to_vec(&ErrorResponse {
        code: code.as_str().to_owned(),
        feature: None,
        message: "scripted refusal".to_owned(),
        param: None,
        request_id: None,
        details: None,
    })
    .expect("serialize error envelope");
    let mut response = Response::builder().status(http::StatusCode::SERVICE_UNAVAILABLE);
    if let Some(seconds) = retry_after_seconds {
        response = response.header(http::header::RETRY_AFTER, seconds.to_string());
    }
    response
        .body(Body::from(Bytes::from(body)))
        .expect("a 503 response should build")
}
