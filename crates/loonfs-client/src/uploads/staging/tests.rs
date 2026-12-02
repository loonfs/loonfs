//! Upload memory bounds, transport selection, and retry behavior.
//!
//! Test chunks record when they are created and dropped. This measures the
//! payload bytes retained by the uploader without depending on allocator
//! behavior.

use super::*;
use crate::scripted_transport::{self, client, Outcome};
use crate::uploads::staging::multipart::DIRECT_MULTIPART_PARTS_IN_FLIGHT;
use crate::{ClientConfig, NamespacePath};
use bytes::Bytes;
use futures::stream::StreamExt;
use loonfs_test_support::ids::content_ref;
use loonfs_types::options::PutFileOptions;
use loonfs_types::SignedUploadPart;
use loonfs_types::{Commit, SignUploadPartsResponse};
use loonfs_types::{
    CommitId, CommitSeq, ContentId, ContentRefKind, FilesystemOperation, API_GROUP_FILESYSTEM_V0,
    PROTOCOL_VERSION,
};
use std::assert_matches;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

/// Small part size used to keep multipart tests inexpensive.
const TEST_PART_BYTES: u64 = 1024 * 1024;
/// Payload just above the streaming threshold, split into eight full parts
/// and one partial part.
const TEST_PAYLOAD_BYTES: usize = loonfs_types::usize_from_u64(MIN_STREAMING_PUT_BYTES) + 1_000;
/// Parts [`TEST_PAYLOAD_BYTES`] is cut into at [`TEST_PART_BYTES`].
const TEST_PAYLOAD_PARTS: u32 = 9;

/// Tracks payload chunks retained by the uploader.
#[derive(Debug, Default)]
struct Retention {
    live_bytes: AtomicU64,
    peak_live_bytes: AtomicU64,
    live_chunks: AtomicUsize,
    peak_live_chunks: AtomicUsize,
    total_bytes: AtomicU64,
}

impl Retention {
    fn handed_out(&self, len: usize) {
        let live = self.live_bytes.fetch_add(len as u64, Ordering::SeqCst) + len as u64;
        self.peak_live_bytes.fetch_max(live, Ordering::SeqCst);
        let chunks = self.live_chunks.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak_live_chunks.fetch_max(chunks, Ordering::SeqCst);
        self.total_bytes.fetch_add(len as u64, Ordering::SeqCst);
    }

    fn released(&self, len: usize) {
        self.live_bytes.fetch_sub(len as u64, Ordering::SeqCst);
        self.live_chunks.fetch_sub(1, Ordering::SeqCst);
    }

    fn peak_live_bytes(&self) -> u64 {
        self.peak_live_bytes.load(Ordering::SeqCst)
    }

    fn peak_live_chunks(&self) -> usize {
        self.peak_live_chunks.load(Ordering::SeqCst)
    }

    fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::SeqCst)
    }
}

/// A chunk that updates retention counters when dropped.
struct WatchedChunk {
    bytes: Vec<u8>,
    retention: Arc<Retention>,
}

impl AsRef<[u8]> for WatchedChunk {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Drop for WatchedChunk {
    fn drop(&mut self) {
        self.retention.released(self.bytes.len());
    }
}

/// Builds a source that records retained payload bytes.
///
/// Source chunks match the part size so the uploader can reuse each buffer.
/// This keeps the counters aligned with buffers retained by in-flight parts.
fn watched_source(payload: &[u8], chunk_bytes: usize) -> (PayloadSource, Arc<Retention>) {
    let retention = Arc::new(Retention::default());
    let chunks: Vec<Vec<u8>> = payload
        .chunks(chunk_bytes)
        .map(<[u8]>::to_vec)
        .collect::<Vec<_>>();
    let handed = Arc::clone(&retention);
    let stream = futures::stream::iter(chunks.into_iter().map(move |bytes| {
        handed.handed_out(bytes.len());
        Ok(Bytes::from_owner(WatchedChunk {
            bytes,
            retention: Arc::clone(&handed),
        }))
    }))
    .boxed();
    (PayloadSource::stream(stream), retention)
}

fn payload(len: usize) -> Vec<u8> {
    (0..251_u8).cycle().take(len).collect()
}

fn namespace_id() -> NamespaceId {
    loonfs_test_support::ids::namespace_id("demo")
}

fn spec() -> NamespacePath {
    NamespacePath::parse("demo", "/big.bin").expect("valid namespace path")
}

fn upload_id() -> UploadId {
    UploadId::parse("upl_00000000000000000000000001").expect("valid upload id")
}

/// A client whose failures are the test's own, not the retry policy's, so a
/// scripted conversation is exactly as long as it reads.
fn client_without_retry(transport: &crate::scripted_transport::ScriptedTransport) -> Client {
    let mut client = client(transport);
    client.transport_retry_enabled = false;
    client
}

fn json(value: &impl serde::Serialize) -> Outcome {
    Outcome::Success(serde_json::to_vec(value).expect("serialize scripted response"))
}

/// A capability document advertising whichever upload transports the test
/// wants the deployment to offer.
fn capabilities(direct_multipart: bool) -> Outcome {
    capabilities_for(Advertised {
        direct_multipart,
        ..Advertised::default()
    })
}

/// What a scripted deployment says about its upload transports.
#[derive(Default, Clone, Copy)]
struct Advertised {
    direct_multipart: bool,
    /// Whether the deployment advertises `direct_put`.
    direct_put: bool,
    /// The service's own buffering cap, when the deployment advertises one.
    proxy_max_bytes: Option<u64>,
    /// The provider's single-request ceiling, when it advertises one.
    direct_put_max_bytes: Option<u64>,
    /// The inline content limit, when the deployment takes inline content.
    inline_max_bytes: Option<u64>,
}

fn capabilities_for(advertised: Advertised) -> Outcome {
    json(&capability_document(advertised))
}

fn capability_document(advertised: Advertised) -> CapabilityDocument {
    let mut features = std::collections::BTreeMap::from([(
        FEATURE_UPLOADS_DIRECT_MULTIPART.to_owned(),
        advertised.direct_multipart,
    )]);
    if advertised.direct_put {
        features.insert(FEATURE_UPLOADS_DIRECT_PUT.to_owned(), true);
    }
    let mut limits = std::collections::BTreeMap::new();
    if let Some(cap) = advertised.proxy_max_bytes {
        limits.insert(
            LIMIT_UPLOAD_SERVICE_PROXIED_MAX_CONTENT_BYTES.to_owned(),
            cap,
        );
    }
    if let Some(cap) = advertised.direct_put_max_bytes {
        limits.insert(LIMIT_UPLOAD_DIRECT_PUT_MAX_CONTENT_BYTES.to_owned(), cap);
    }
    if let Some(cap) = advertised.inline_max_bytes {
        features.insert(loonfs_types::FEATURE_COMMIT_INLINE_CONTENT.to_owned(), true);
        limits.insert(
            loonfs_types::LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION.to_owned(),
            cap,
        );
    }
    CapabilityDocument {
        protocol_version: PROTOCOL_VERSION.to_owned(),
        api_groups: vec![API_GROUP_FILESYSTEM_V0.to_owned()],
        features,
        limits,
    }
}

fn create_direct_put_upload(checksum_algorithm: ChecksumAlgorithm) -> Outcome {
    json(&UploadSession {
        namespace_id: namespace_id(),
        upload_id: upload_id(),
        mode: UploadMode::DirectPut,
        status: UploadSessionStatus::Open {
            expires_at_ms: 1000,
            checksum_algorithm,
            part_size_bytes: None,
            content_ref: None,
            transfer: Some(ObjectTransfer::PresignedUrl {
                method: "PUT".to_owned(),
                url: "http://object.invalid/content".to_owned(),
                headers: std::collections::BTreeMap::new(),
                expires_at_ms: u64::MAX,
            }),
        },
    })
}

fn begin_multipart() -> Outcome {
    json(&UploadSession {
        namespace_id: namespace_id(),
        upload_id: upload_id(),
        mode: UploadMode::DirectMultipart,
        status: UploadSessionStatus::Open {
            expires_at_ms: 1000,
            checksum_algorithm: ChecksumAlgorithm::Crc64nvme,
            part_size_bytes: Some(TEST_PART_BYTES),
            transfer: None,
            content_ref: None,
        },
    })
}

fn begin_proxied() -> Outcome {
    json(&UploadSession {
        namespace_id: namespace_id(),
        upload_id: upload_id(),
        mode: UploadMode::ServiceProxied,
        status: UploadSessionStatus::Open {
            expires_at_ms: 1000,
            checksum_algorithm: loonfs_types::ChecksumAlgorithm::Crc64nvme,
            part_size_bytes: None,
            transfer: None,
            content_ref: None,
        },
    })
}

/// Authorizes `count` parts starting at `first`, as one wave's signing
/// response would.
fn signed_parts(first: u32, count: u32) -> Outcome {
    json(&SignUploadPartsResponse {
        namespace_id: namespace_id(),
        upload_id: upload_id(),
        parts: (first..first + count)
            .map(|part_number| SignedUploadPart {
                part_number,
                transfer: ObjectTransfer::PresignedUrl {
                    method: "PUT".to_owned(),
                    url: format!("http://provider.invalid/part/{part_number}"),
                    headers: std::collections::BTreeMap::new(),
                    expires_at_ms: 1,
                },
            })
            .collect(),
    })
}

fn completed(content_ref: ContentRef) -> Outcome {
    json(&UploadSession {
        namespace_id: namespace_id(),
        upload_id: upload_id(),
        mode: UploadMode::DirectMultipart,
        status: UploadSessionStatus::Completed {
            completed_at_ms: 1,
            content_ref,
            content_token: None,
        },
    })
}

#[tokio::test]
async fn a_direct_put_uses_the_checksum_algorithm_returned_at_begin() {
    let first = Bytes::from_static(b"one ");
    let second = Bytes::from_static(b"pass");
    let source = PayloadSource::stream(
        futures::stream::iter([Ok(first.clone()), Ok(second.clone())]).boxed(),
    );
    let (source, observation) = observed_direct_put_source(source, ChecksumAlgorithm::Crc32c);
    let (mut stream, _) = source.into_stream();
    let mut sent = Vec::new();
    while let Some(chunk) = stream.next().await {
        sent.extend_from_slice(&chunk.expect("source chunk"));
    }

    let claim = observation
        .lock()
        .expect("direct PUT observation lock")
        .finish();
    assert_eq!(sent, b"one pass");
    assert_eq!(claim.size_bytes, sent.len() as u64);
    assert_eq!(claim.checksum, Checksum::crc32c(&sent));
}

fn commit_succeeded() -> Outcome {
    json(&Commit {
        namespace_id: namespace_id(),
        commit_id: CommitId::parse("c_00000000000000000000000000000001").expect("valid commit id"),
        committed_seq: CommitSeq(1),
        committed_by: loonfs_test_support::test_actor(),
        committed_at_ms: 1_752_624_000_000,
        message: None,
        merge: None,
        events: Vec::new(),
    })
}

/// The order in which a multipart put signs and uploads `parts`, a run of
/// consecutive part numbers, against the scripted transport, which answers
/// every request at once: one signing request for the first window, and then,
/// as each part finishes, the signing request for the part that takes its
/// place.
fn window_script(parts: &[u32]) -> Vec<Outcome> {
    let window = DIRECT_MULTIPART_PARTS_IN_FLIGHT;
    let first = u32::try_from(parts.len().min(window)).expect("the window should fit u32");
    let mut script = vec![signed_parts(parts[0], first)];
    for (index, part_number) in parts.iter().enumerate() {
        script.push(Outcome::PartAccepted(format!("\"etag-{part_number}\"")));
        if let Some(next) = parts.get(index + window) {
            script.push(signed_parts(*next, 1));
        }
    }
    script
}

/// The scripted conversation a direct-multipart put has: capabilities,
/// begin, the signing requests and part uploads, then completion and the
/// commit.
fn multipart_script(parts: u32, uploaded: ContentRef) -> Vec<Outcome> {
    let mut script = vec![capabilities(true), begin_multipart()];
    script.extend(window_script(&(1..=parts).collect::<Vec<_>>()));
    script.push(completed(uploaded));
    script.push(commit_succeeded());
    script
}

/// A journal that keeps what it is told, so a test can hand it back as the
/// record of an interrupted run.
#[derive(Debug, Default)]
struct RecordingJournal {
    began: Mutex<Option<(UploadId, u64, ChecksumAlgorithm)>>,
    parts: Mutex<Vec<CompletedUploadPart>>,
    request: Mutex<Option<CreateCommitRequest>>,
    actor_id: Mutex<Option<loonfs_types::ActorId>>,
}

impl RecordingJournal {
    fn resume(&self) -> MultipartUploadResume {
        let began = self.began.lock().expect("journal lock").clone();
        let (upload_id, part_size_bytes, checksum_algorithm) =
            began.expect("the session was opened");
        MultipartUploadResume {
            upload_id,
            part_size_bytes,
            checksum_algorithm,
            parts: self.parts.lock().expect("journal lock").clone(),
        }
    }

    fn part_numbers(&self) -> Vec<u32> {
        self.parts
            .lock()
            .expect("journal lock")
            .iter()
            .map(|part| part.part_number)
            .collect()
    }

    fn part_algorithms(&self) -> Vec<ChecksumAlgorithm> {
        self.parts
            .lock()
            .expect("journal lock")
            .iter()
            .map(|part| part.checksum.algorithm())
            .collect()
    }
}

impl PutFileJournal for RecordingJournal {
    fn commit_prepared(
        &self,
        request: &CreateCommitRequest,
        actor_id: &loonfs_types::ActorId,
        _upload_id: Option<&UploadId>,
    ) -> std::io::Result<()> {
        *self.request.lock().expect("journal lock") = Some(request.clone());
        *self.actor_id.lock().expect("journal lock") = Some(actor_id.clone());
        Ok(())
    }

    fn began(
        &self,
        upload_id: &UploadId,
        part_size_bytes: u64,
        checksum_algorithm: ChecksumAlgorithm,
    ) -> std::io::Result<()> {
        *self.began.lock().expect("journal lock") =
            Some((upload_id.clone(), part_size_bytes, checksum_algorithm));
        Ok(())
    }

    fn part_completed(&self, part: &CompletedUploadPart) -> std::io::Result<()> {
        self.parts.lock().expect("journal lock").push(part.clone());
        Ok(())
    }
}

/// The conversation a resumed upload has: no capability document and no
/// `begin` (it rejoins the session that its record describes), and signing
/// plus uploads only for the parts still missing.
fn resumed_script(missing: &[u32], uploaded: ContentRef) -> Vec<Outcome> {
    let mut script = window_script(missing);
    script.push(completed(uploaded));
    script.push(commit_succeeded());
    script
}

#[tokio::test]
async fn a_resumed_multipart_put_uploads_only_the_parts_that_are_missing() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let uploaded = content_ref(&payload);
    let journal = RecordingJournal::default();

    // The first run uploads parts 1 to 5 and is cut off when it signs part 9:
    // the script runs out where the interruption did. After the first
    // signing request, each uploaded part is followed by the signing request
    // of the part that takes its place.
    let uploaded_parts: u32 = 5;
    let mut first = vec![capabilities(true), begin_multipart()];
    first.extend(
        window_script(&(1..=TEST_PAYLOAD_PARTS).collect::<Vec<_>>())
            .into_iter()
            .take(loonfs_types::usize_from_u64(2 * u64::from(uploaded_parts))),
    );
    // A failed signing request leaves the session open. No abort is sent.
    first.push(Outcome::TransportFailure);
    let transport = scripted_transport::script(first);
    let interrupted = client_without_retry(&transport)
        .put_file_stream_resumable(
            &spec(),
            PayloadSource::stream(
                futures::stream::once({
                    let payload = payload.clone();
                    async move { Ok(Bytes::from(payload)) }
                })
                .boxed(),
            ),
            &PutFileOptions::default(),
            &journal,
            None,
        )
        .await;
    interrupted.expect_err("part 9 never got signed");
    assert_eq!(
        journal.part_numbers(),
        (1..=uploaded_parts).collect::<Vec<_>>(),
        "the journal holds exactly the parts that were uploaded"
    );
    let resume = journal.resume();
    assert_eq!(resume.part_size_bytes, TEST_PART_BYTES);

    // The rerun sends only parts 6 onward.
    let missing: Vec<u32> = (uploaded_parts + 1..=TEST_PAYLOAD_PARTS).collect();
    let (source, retention) =
        watched_source(&payload, loonfs_types::usize_from_u64(TEST_PART_BYTES));
    let transport = scripted_transport::script(resumed_script(&missing, uploaded));
    let resumed_journal = RecordingJournal::default();
    client(&transport)
        .put_file_stream_resumable(
            &spec(),
            source,
            &PutFileOptions::default(),
            &resumed_journal,
            Some(&resume),
        )
        .await
        .expect("a resumed multipart put should succeed");

    assert_eq!(
        resumed_journal.part_numbers(),
        missing,
        "only the missing parts were uploaded"
    );
    assert_eq!(
        retention.total_bytes(),
        TEST_PAYLOAD_BYTES as u64,
        "every byte is still folded into the whole-object checksum"
    );
    // One signing request + one PUT per missing part + completion + commit,
    // and no capability document or `begin`: the session was rejoined.
    assert_eq!(transport.attempts(), 1 + missing.len() + 2);
}

#[tokio::test]
async fn a_resumed_multipart_put_uses_the_recorded_checksum_algorithm() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let uploaded = ContentRef {
        kind: ContentRefKind::BlobV1,
        content_id: ContentId::generate(),
        size_bytes: payload.len() as u64,
        checksum: Checksum::crc32c(&payload),
    };
    let missing: Vec<u32> = (1..=TEST_PAYLOAD_PARTS).collect();
    let transport = scripted_transport::script(resumed_script(&missing, uploaded));
    let resume = MultipartUploadResume {
        upload_id: upload_id(),
        part_size_bytes: TEST_PART_BYTES,
        checksum_algorithm: ChecksumAlgorithm::Crc32c,
        parts: Vec::new(),
    };
    let (source, retention) =
        watched_source(&payload, loonfs_types::usize_from_u64(TEST_PART_BYTES));
    let journal = RecordingJournal::default();

    client(&transport)
        .put_file_stream_resumable(
            &spec(),
            source,
            &PutFileOptions::default(),
            &journal,
            Some(&resume),
        )
        .await
        .expect("the resumed multipart put should succeed");

    assert_eq!(journal.part_numbers(), missing);
    assert!(journal
        .part_algorithms()
        .into_iter()
        .all(|algorithm| algorithm == ChecksumAlgorithm::Crc32c));
    assert_eq!(retention.total_bytes(), TEST_PAYLOAD_BYTES as u64);
    // A signing request for the first window and one for each part after
    // it + one PUT per part + completion + commit, and no capability
    // document or `begin`: the session was rejoined.
    assert_eq!(
        transport.attempts(),
        (1 + missing.len() - DIRECT_MULTIPART_PARTS_IN_FLIGHT) + missing.len() + 2
    );
}

/// Checks that a resumed upload whose record has a part refuses an empty
/// source: it sends no request, so the saved session stays open, and it
/// commits nothing.
#[tokio::test]
async fn a_resumed_multipart_put_refuses_an_empty_source() {
    let transport = scripted_transport::script(Vec::new());
    let resume = MultipartUploadResume {
        upload_id: upload_id(),
        part_size_bytes: TEST_PART_BYTES,
        checksum_algorithm: ChecksumAlgorithm::Crc64nvme,
        parts: vec![CompletedUploadPart {
            part_number: 1,
            etag: "etag-1".to_owned(),
            checksum: Checksum::crc64nvme(&payload(loonfs_types::usize_from_u64(TEST_PART_BYTES))),
        }],
    };
    let journal = RecordingJournal::default();

    let error = client(&transport)
        .put_file_stream_resumable(
            &spec(),
            PayloadSource::stream(futures::stream::empty().boxed()),
            &PutFileOptions::default(),
            &journal,
            Some(&resume),
        )
        .await
        .expect_err("an empty source isn't the source that the upload began with");

    assert_matches!(error, ClientError::Io(message) if message.contains("original source"));
    assert_eq!(transport.attempts(), 0);
}

#[tokio::test]
async fn a_direct_multipart_put_holds_only_its_window() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let (source, retention) =
        watched_source(&payload, loonfs_types::usize_from_u64(TEST_PART_BYTES));
    let transport =
        scripted_transport::script(multipart_script(TEST_PAYLOAD_PARTS, content_ref(&payload)));

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("a scripted multipart put should succeed");

    let window_bound = DIRECT_MULTIPART_PARTS_IN_FLIGHT as u64 * TEST_PART_BYTES;
    assert_eq!(
        retention.total_bytes(),
        TEST_PAYLOAD_BYTES as u64,
        "every payload byte crossed the source boundary exactly once"
    );
    assert!(
        retention.peak_live_bytes() <= window_bound,
        "the put held {} bytes at once, past its {window_bound}-byte window",
        retention.peak_live_bytes()
    );
    assert!(
        retention.peak_live_chunks() <= DIRECT_MULTIPART_PARTS_IN_FLIGHT,
        "the put held {} parts at once",
        retention.peak_live_chunks()
    );
}

#[tokio::test]
async fn a_proxied_put_streams_its_body() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let chunk_bytes = 16 * 1024;
    let (source, retention) = watched_source(&payload, chunk_bytes);
    let uploaded = content_ref(&payload);
    let transport = scripted_transport::script(vec![
        capabilities(false),
        begin_proxied(),
        json(&UploadSession {
            namespace_id: namespace_id(),
            upload_id: upload_id(),
            mode: loonfs_types::UploadMode::ServiceProxied,
            status: UploadSessionStatus::Open {
                expires_at_ms: 1000,
                checksum_algorithm: loonfs_types::ChecksumAlgorithm::Crc64nvme,
                part_size_bytes: None,
                transfer: None,
                content_ref: Some(uploaded.clone()),
            },
        }),
        completed(uploaded),
        commit_succeeded(),
    ]);

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("a scripted proxied put should succeed");

    assert_eq!(
        retention.total_bytes(),
        TEST_PAYLOAD_BYTES as u64,
        "the whole payload was forwarded"
    );
    assert!(
        retention.peak_live_bytes() <= (2 * chunk_bytes) as u64,
        "a forwarded body should never accumulate; peak was {}",
        retention.peak_live_bytes()
    );
}

#[tokio::test]
async fn an_unknown_length_payload_past_the_proxy_cap_takes_direct_put() {
    let payload = payload(64 * 1024);
    let uploaded = content_ref(&payload);
    let (source, retention) = watched_source(&payload, 4 * 1024);
    assert_eq!(source.size_bytes(), None);

    let transport = scripted_transport::script(vec![
        // GCS supports CRC-32C direct PUTs but not multipart uploads.
        capabilities_for(Advertised {
            direct_put: true,
            direct_multipart: false,
            proxy_max_bytes: Some(1_024),
            direct_put_max_bytes: Some(5 * 1024 * 1024 * 1024 * 1024),
            inline_max_bytes: None,
        }),
        create_direct_put_upload(ChecksumAlgorithm::Crc32c),
        Outcome::Success(Vec::new()),
        completed(uploaded),
        commit_succeeded(),
    ]);

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("an unmeasured payload past the proxy cap should take the direct write");

    let object_write = transport
        .sent()
        .into_iter()
        .find(|sent| sent.url.starts_with("http://object.invalid/"))
        .expect("the payload went straight to object storage");
    assert_eq!(object_write.body_bytes(), payload.len());
    assert_eq!(retention.total_bytes(), payload.len() as u64);
    assert!(
        retention.peak_live_bytes() <= 8 * 1024,
        "the upload accumulated the payload; peak was {}",
        retention.peak_live_bytes()
    );
}

/// Checks that a source whose reported length no upload transport accepts
/// is refused after the capability document, before a session opens or a
/// byte of the source is read, though the deployment takes inline content
/// of a smaller length.
#[tokio::test]
async fn a_source_whose_length_fits_no_transport_is_refused_before_it_is_read() {
    let payload = payload(2_000);
    let (mut source, retention) = watched_source(&payload, 512);
    source.size_bytes = Some(payload.len() as u64);
    let transport = scripted_transport::script(vec![capabilities_for(Advertised {
        proxy_max_bytes: Some(1_024),
        inline_max_bytes: Some(256),
        ..Advertised::default()
    })]);

    let error = client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect_err("no transport accepts the source's length");

    assert_matches!(
        error,
        ClientError::UploadTooLarge {
            size_bytes: 2_000,
            ..
        }
    );
    assert_eq!(transport.attempts(), 1);
    assert_eq!(retention.total_bytes(), 0);
}

/// Checks that a payload below the size at which cutting pays is cut into
/// parts when no single request takes it, and refused only when the
/// deployment takes no parts either.
#[test]
fn a_payload_that_no_single_request_takes_is_cut_into_parts() {
    let size_bytes = Some(2 * 1024 * 1024);
    let advertised = Advertised {
        proxy_max_bytes: Some(1024 * 1024),
        ..Advertised::default()
    };
    let with_parts = capability_document(Advertised {
        direct_multipart: true,
        ..advertised
    });
    assert_eq!(
        Client::transport_for(&with_parts, size_bytes).expect("multipart takes the payload"),
        UploadTransport::Multipart
    );
    assert_matches!(
        Client::transport_for(&capability_document(advertised), size_bytes),
        Err(ClientError::UploadTooLarge { .. })
    );
}

#[tokio::test]
async fn an_unknown_length_payload_takes_direct_put_without_a_preflight_read() {
    let payload = payload(1_000);
    let uploaded = content_ref(&payload);
    let (source, _) = watched_source(&payload, 512);
    assert_eq!(source.size_bytes(), None);

    let transport = scripted_transport::script(vec![
        capabilities_for(Advertised {
            direct_put: true,
            direct_multipart: false,
            proxy_max_bytes: Some(4_096),
            direct_put_max_bytes: Some(5 * 1024 * 1024 * 1024 * 1024),
            inline_max_bytes: None,
        }),
        create_direct_put_upload(ChecksumAlgorithm::Crc32c),
        Outcome::Success(Vec::new()),
        completed(uploaded),
        commit_succeeded(),
    ]);

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("an unmeasured payload should take the direct write");

    let object_write = transport
        .sent()
        .into_iter()
        .find(|sent| sent.url.starts_with("http://object.invalid/"))
        .expect("the payload went straight to object storage");
    assert_eq!(object_write.body_bytes(), payload.len());
}

#[tokio::test]
async fn a_direct_put_streams_its_payload_without_ever_holding_it() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let uploaded = content_ref(&payload);
    let (source, retention) =
        watched_source(&payload, loonfs_types::usize_from_u64(TEST_PART_BYTES));
    let transport = scripted_transport::script(vec![
        capabilities_for(Advertised {
            direct_put: true,
            proxy_max_bytes: Some(1_024),
            direct_put_max_bytes: Some(5 * 1024 * 1024 * 1024),
            ..Advertised::default()
        }),
        create_direct_put_upload(ChecksumAlgorithm::Crc64nvme),
        Outcome::Success(Vec::new()),
        completed(uploaded),
        commit_succeeded(),
    ]);

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("a large streamed direct put should succeed");

    assert_eq!(retention.total_bytes(), TEST_PAYLOAD_BYTES as u64);
    assert!(
        retention.peak_live_bytes() <= 2 * TEST_PART_BYTES,
        "the upload accumulated the payload; peak was {}",
        retention.peak_live_bytes()
    );

    let object_write = transport
        .sent()
        .into_iter()
        .find(|sent| sent.url.starts_with("http://object.invalid/"))
        .expect("the payload went straight to object storage");
    assert_eq!(object_write.body_bytes(), TEST_PAYLOAD_BYTES);
    assert!(
        object_write.body_chunks.len() > 1,
        "a payload sent in one piece was assembled whole somewhere"
    );
    assert!(
        object_write.largest_body_chunk() <= loonfs_types::usize_from_u64(TEST_PART_BYTES),
        "one body piece was larger than a source read: {} bytes",
        object_write.largest_body_chunk()
    );
}

#[tokio::test]
async fn a_capability_failure_does_not_downgrade_a_measured_upload_to_the_proxy() {
    let transport = scripted_transport::script([Outcome::Success(b"not json".to_vec())]);

    let error = client(&transport)
        .put_file(&spec(), b"payload")
        .await
        .expect_err("capability discovery failure must remain visible");

    assert_matches!(error, ClientError::Json(_));
    assert_eq!(transport.attempts(), 1);
}

#[tokio::test]
async fn a_file_backed_direct_put_reads_the_file_once_without_spooling_it() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let uploaded = content_ref(&payload);
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("payload.bin");
    std::fs::write(&path, &payload).expect("write the payload");
    let source = PayloadSource::open_file(&path).await.expect("open payload");

    let transport = scripted_transport::script(vec![
        capabilities_for(Advertised {
            direct_put: true,
            proxy_max_bytes: Some(1_024),
            direct_put_max_bytes: Some(5 * 1024 * 1024 * 1024),
            ..Advertised::default()
        }),
        create_direct_put_upload(ChecksumAlgorithm::Crc64nvme),
        Outcome::Success(Vec::new()),
        completed(uploaded),
        commit_succeeded(),
    ]);

    client(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("a file-backed direct put should succeed");

    let object_write = transport
        .sent()
        .into_iter()
        .find(|sent| sent.url.starts_with("http://object.invalid/"))
        .expect("the payload went straight to object storage");
    assert_eq!(object_write.body_bytes(), TEST_PAYLOAD_BYTES);
    assert!(object_write.largest_body_chunk() <= crate::payload::SOURCE_CHUNK_BYTES);
}

/// Sends one request to a socket that only reads and reports the request
/// head, so the framing the client chose is observable.
async fn request_head_for<Sent>(send: impl FnOnce(Client) -> Sent) -> String
where
    Sent: std::future::Future,
{
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind a probe socket");
    let address = listener.local_addr().expect("probe address");
    let served = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept the request");
        let mut buffer = vec![0u8; 4096];
        let read = tokio::io::AsyncReadExt::read(&mut socket, &mut buffer)
            .await
            .expect("read the request head");
        let _ = tokio::io::AsyncWriteExt::write_all(
            &mut socket,
            b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\n\r\n{}",
        )
        .await;
        String::from_utf8_lossy(&buffer[..read]).to_lowercase()
    });

    let client = Client::new(
        ClientConfig {
            server_url: format!("http://{address}"),
            auth_token: None,
            actor_id: Some(loonfs_test_support::test_actor()),
            request_timeout_ms: None,
            disable_transient_retry: true,
            ca_cert_path: None,
        },
        loonfs_types::Context::Service,
    )
    .expect("valid client config");
    // The response is not the point; the request head is.
    let _ = send(client).await;
    served.await.expect("probe task")
}

async fn streamed_request_head(source: PayloadSource) -> String {
    request_head_for(|client| async move {
        client
            .put_upload_content_stream(&namespace_id(), &upload_id(), source)
            .await
    })
    .await
}

#[tokio::test]
async fn a_sized_source_frames_its_body_with_a_content_length() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("payload.bin");
    std::fs::write(&path, b"0123456789").expect("write payload");
    let source = PayloadSource::open_file(path).await.expect("open payload");
    let head = streamed_request_head(source).await;

    assert!(head.contains("content-length: 10"), "{head}");
    assert!(
        !head.contains("chunked"),
        "a body of known length is not chunked: {head}"
    );
}

#[tokio::test]
async fn an_unsized_source_frames_its_body_chunked() {
    let stream = futures::stream::iter(vec![Ok(Bytes::from_static(b"0123456789"))]).boxed();
    let head = streamed_request_head(PayloadSource::stream(stream)).await;

    assert!(head.contains("transfer-encoding: chunked"), "{head}");
    assert!(
        !head.contains("content-length"),
        "a body of unknown length cannot declare one: {head}"
    );
}

#[tokio::test]
async fn a_post_without_a_body_sends_content_length_zero() {
    let head = request_head_for(|client| async move {
        client.abort_upload(&namespace_id(), &upload_id()).await
    })
    .await;

    assert!(head.starts_with("post "), "{head}");
    assert!(head.contains("content-length: 0\r\n"), "{head}");
}

#[tokio::test]
async fn a_get_sends_no_content_length() {
    let head =
        request_head_for(
            |client| async move { client.get_upload(&namespace_id(), &upload_id()).await },
        )
        .await;

    assert!(head.starts_with("get "), "{head}");
    assert!(!head.contains("content-length"), "{head}");
}

struct FailingJournal {
    fail_at_begin: bool,
}

impl PutFileJournal for FailingJournal {
    fn commit_prepared(
        &self,
        _: &CreateCommitRequest,
        _: &loonfs_types::ActorId,
        _: Option<&UploadId>,
    ) -> std::io::Result<()> {
        Err(std::io::Error::other("journal disk full"))
    }

    fn began(&self, _: &UploadId, _: u64, _: ChecksumAlgorithm) -> std::io::Result<()> {
        if self.fail_at_begin {
            Err(std::io::Error::other("journal disk full"))
        } else {
            Ok(())
        }
    }
    fn part_completed(&self, _: &CompletedUploadPart) -> std::io::Result<()> {
        Err(std::io::Error::other("journal disk full"))
    }
}

/// Checks the two retries of a direct multipart part: the provider's refusal
/// of the part's signature, a 403 or the 400 for an expired temporary
/// credential, gets a fresh signature, and the provider's SlowDown is sent
/// again on the same URL by the transport. A transport failure, which the
/// transport has already retried, is neither.
#[tokio::test]
async fn a_part_is_signed_again_after_the_provider_refuses_it_and_not_after_a_transport_failure() {
    let bytes = payload(loonfs_types::usize_from_u64(TEST_PART_BYTES));
    let source = || {
        let bytes = Bytes::from(bytes.clone());
        PayloadSource::stream(futures::stream::once(async move { Ok(bytes) }).boxed())
    };

    for refusal in [
        Outcome::ProviderRefused(http::StatusCode::FORBIDDEN, "AccessDenied"),
        Outcome::ProviderRefused(http::StatusCode::BAD_REQUEST, "ExpiredToken"),
    ] {
        let transport = scripted_transport::script([
            capabilities(true),
            begin_multipart(),
            signed_parts(1, 1),
            refusal,
            signed_parts(1, 1),
            Outcome::PartAccepted("\"etag-1\"".to_owned()),
            completed(content_ref(&bytes)),
            commit_succeeded(),
        ]);
        client_without_retry(&transport)
            .put_file_stream_resumable(
                &spec(),
                source(),
                &PutFileOptions::default(),
                &RecordingJournal::default(),
                None,
            )
            .await
            .expect("a fresh signature uploads the part");
        let sent = transport.sent();
        let part_uploads = sent
            .iter()
            .filter(|sent| sent.url.ends_with("/part/1"))
            .count();
        let signatures = sent
            .iter()
            .filter(|sent| sent.url.ends_with("/parts"))
            .count();
        assert_eq!((part_uploads, signatures), (2, 2));
    }

    let transport = scripted_transport::script([
        capabilities(true),
        begin_multipart(),
        signed_parts(1, 1),
        Outcome::ProviderRefused(http::StatusCode::SERVICE_UNAVAILABLE, "SlowDown"),
        Outcome::PartAccepted("\"etag-1\"".to_owned()),
        completed(content_ref(&bytes)),
        commit_succeeded(),
    ]);
    client(&transport)
        .put_file_stream_resumable(
            &spec(),
            source(),
            &PutFileOptions::default(),
            &RecordingJournal::default(),
            None,
        )
        .await
        .expect("the transport sends the part again after SlowDown");
    let sent = transport.sent();
    let part_uploads = sent
        .iter()
        .filter(|sent| sent.url.ends_with("/part/1"))
        .count();
    let signatures = sent
        .iter()
        .filter(|sent| sent.url.ends_with("/parts"))
        .count();
    assert_eq!(
        (part_uploads, signatures),
        (2, 1),
        "SlowDown is retried on the same signature"
    );

    let script = vec![
        capabilities(true),
        begin_multipart(),
        signed_parts(1, 1),
        Outcome::TransportFailure,
    ];
    let expected_attempts = script.len();
    let transport = scripted_transport::script(script);
    let error = client_without_retry(&transport)
        .put_file_stream_resumable(
            &spec(),
            source(),
            &PutFileOptions::default(),
            &RecordingJournal::default(),
            None,
        )
        .await
        .expect_err("the part upload failed");
    assert_matches!(error, ClientError::Http(_));
    assert_eq!(
        transport.attempts(),
        expected_attempts,
        "a transport failure is not signed again"
    );
}

#[tokio::test]
async fn journal_failures_stop_uploads_without_aborting_the_resumable_session() {
    for fail_at_begin in [true, false] {
        let mut script = vec![capabilities(true), begin_multipart()];
        if !fail_at_begin {
            script.push(signed_parts(1, 4));
            script.push(Outcome::PartAccepted("etag-1".to_owned()));
        }
        let expected_attempts = script.len();
        let transport = scripted_transport::script(script);
        let bytes = vec![0; loonfs_types::usize_from_u64(TEST_PART_BYTES) * 5];
        let error = client_without_retry(&transport)
            .put_file_stream_resumable(
                &spec(),
                PayloadSource::stream(
                    futures::stream::once(async move { Ok(Bytes::from(bytes)) }).boxed(),
                ),
                &PutFileOptions::default(),
                &FailingJournal { fail_at_begin },
                None,
            )
            .await
            .expect_err("journal error");
        assert_matches!(error, ClientError::Io(message) if message.contains("journal disk full"));
        assert_eq!(
            transport.attempts(),
            expected_attempts,
            "no later part, completion, commit, or abort may be sent"
        );
    }
}

#[tokio::test]
async fn a_one_shot_upload_aborts_its_session_once_when_completion_fails() {
    let payload = payload(TEST_PAYLOAD_BYTES);
    let mut multipart = multipart_script(TEST_PAYLOAD_PARTS, content_ref(&payload));
    multipart.truncate(multipart.len() - 2);
    let direct_put = vec![
        capabilities_for(Advertised {
            direct_put: true,
            ..Advertised::default()
        }),
        create_direct_put_upload(ChecksumAlgorithm::Crc32c),
        Outcome::Success(Vec::new()),
    ];
    let proxied = vec![capabilities(false), begin_proxied(), begin_proxied()];
    for mut script in [multipart, direct_put, proxied] {
        script.push(Outcome::TransportFailure);
        script.push(json(&UploadSession {
            namespace_id: namespace_id(),
            upload_id: upload_id(),
            mode: UploadMode::ServiceProxied,
            status: UploadSessionStatus::Aborted { aborted_at_ms: 1 },
        }));
        let transport = scripted_transport::script(script);
        let error = client_without_retry(&transport)
            .put_file(&spec(), &payload)
            .await
            .expect_err("the completion failed");
        assert_matches!(
            &error,
            ClientError::Http(message) if message.contains("/complete"),
            "expected the completion's error, got {error:?}"
        );
        let sent = transport.sent();
        let aborts = sent.iter().filter(|sent| sent.url.ends_with("/abort"));
        assert_eq!(aborts.count(), 1);
        assert!(sent[sent.len() - 1].url.ends_with("/abort"));
    }
}

#[tokio::test]
async fn a_lost_commit_ack_replays_the_saved_request_without_reopening_the_upload() {
    let bytes = payload(1_000);
    let uploaded = content_ref(&bytes);
    let proof = ContentToken {
        content_ref: uploaded.clone(),
        token: "saved-proof".to_owned(),
    };
    let (source, _) = watched_source(&bytes, 512);
    let transport = scripted_transport::script(vec![
        capabilities(false),
        begin_proxied(),
        json(&UploadSession {
            namespace_id: namespace_id(),
            upload_id: upload_id(),
            mode: loonfs_types::UploadMode::ServiceProxied,
            status: UploadSessionStatus::Open {
                expires_at_ms: 1000,
                checksum_algorithm: loonfs_types::ChecksumAlgorithm::Crc64nvme,
                part_size_bytes: None,
                transfer: None,
                content_ref: Some(uploaded.clone()),
            },
        }),
        json(&UploadSession {
            namespace_id: namespace_id(),
            upload_id: upload_id(),
            mode: UploadMode::ServiceProxied,
            status: UploadSessionStatus::Completed {
                completed_at_ms: 1,
                content_ref: uploaded.clone(),
                content_token: Some(proof.clone()),
            },
        }),
        Outcome::TransportFailure,
    ]);
    let journal = RecordingJournal::default();
    let mut options = PutFileOptions::default();
    options.commit.commit_id = Some(CommitId::parse("saved-put").expect("ID"));
    options.commit.message = Some("original message".to_owned());
    options.behavior = loonfs_types::DestinationBehavior::Replace;
    options.expected_inode_id = Some(loonfs_types::InodeId(7));
    options.expected_revision_no = Some(loonfs_types::RevisionNo(9));
    client_without_retry(&transport)
        .put_file_stream_resumable(&spec(), source, &options, &journal, None)
        .await
        .expect_err("lost acknowledgement");
    assert_eq!(transport.attempts(), 5);
    let saved = journal
        .request
        .lock()
        .expect("journal")
        .clone()
        .expect("request saved before submission");
    assert_eq!(Some(&saved.commit_id), options.commit.commit_id.as_ref());
    let saved_actor = journal
        .actor_id
        .lock()
        .expect("journal")
        .clone()
        .expect("saved actor");
    assert_eq!(saved_actor, loonfs_test_support::test_actor());
    assert_eq!(saved.message, options.commit.message);
    assert_eq!(
        saved.operations,
        vec![FilesystemOperation::PutFile {
            path: spec().absolute_path().clone(),
            content: loonfs_types::FileContent::Ref(uploaded),
            behavior: options.behavior,
            expected_inode_id: options.expected_inode_id,
            expected_revision_no: options.expected_revision_no,
        }]
    );
    assert_eq!(saved.content_tokens, vec![proof]);
    let transport = scripted_transport::script(vec![commit_succeeded()]);
    client_without_retry(&transport)
        .with_actor(saved_actor)
        .commit(&namespace_id(), &saved)
        .await
        .expect("replay exact request");
    assert_eq!(transport.attempts(), 1);
    assert!(transport.sent()[0].url.ends_with("/commits"));
}

#[tokio::test]
async fn a_commit_journal_failure_prevents_submission_of_completed_content() {
    let transport = scripted_transport::script(Vec::new());
    let error = client_without_retry(&transport)
        .commit_completed_upload(
            &spec(),
            content_ref(b"data"),
            None,
            &PutFileOptions::default(),
            Some(&FailingJournal {
                fail_at_begin: false,
            }),
        )
        .await
        .expect_err("cannot save commit request");
    assert!(error.to_string().contains("before submission"));
    assert_eq!(transport.attempts(), 0);
}

fn inline_capabilities() -> Outcome {
    json(&CapabilityDocument {
        protocol_version: PROTOCOL_VERSION.to_owned(),
        api_groups: vec![API_GROUP_FILESYSTEM_V0.to_owned()],
        features: [(loonfs_types::FEATURE_COMMIT_INLINE_CONTENT.to_owned(), true)].into(),
        limits: [(
            loonfs_types::LIMIT_COMMIT_MAX_INLINE_CONTENT_BYTES_PER_OPERATION.to_owned(),
            4,
        )]
        .into(),
    })
}

#[tokio::test]
async fn inline_preparation_sends_only_the_commit_and_journals_every_byte() {
    for bytes in [b"".as_slice(), b"same".as_slice()] {
        let transport = scripted_transport::script([
            inline_capabilities(),
            commit_succeeded(),
            commit_succeeded(),
            commit_succeeded(),
        ]);
        let client = client_without_retry(&transport);
        client.get_capabilities().await.expect("capabilities");
        let prepared = client
            .prepare_content(&namespace_id(), bytes)
            .await
            .expect("prepare");
        assert!(prepared.content_ref().is_none());
        assert_eq!(transport.attempts(), 1);
        let mut options = PutFileOptions::default();
        options.commit.commit_id = Some(CommitId::parse("inline-retry").expect("id"));
        client
            .put_file_prepared_with_options(&spec(), prepared, &options)
            .await
            .expect("publish");
        let journal = RecordingJournal::default();
        client
            .put_file_stream_resumable(
                &spec(),
                PayloadSource::stream(
                    futures::stream::iter([Ok(Bytes::copy_from_slice(bytes))]).boxed(),
                ),
                &options,
                &journal,
                None,
            )
            .await
            .expect("stream");
        client
            .put_file_with_options(&spec(), bytes, &options)
            .await
            .expect("put bytes");
        assert_eq!(transport.attempts(), 4);
        assert!(transport.sent()[1..]
            .iter()
            .all(|request| request.url.ends_with("/commits")));
        let request = journal
            .request
            .lock()
            .expect("journal")
            .clone()
            .expect("saved");
        assert!(request.content_tokens.is_empty());
        assert_matches!(
            &request.operations[0],
            FilesystemOperation::PutFile {
                content: loonfs_types::FileContent::Inline(content),
                ..
            } if content == bytes
        );
        let saved = serde_json::to_vec(&request).expect("encode journal");
        let recovered: CreateCommitRequest =
            serde_json::from_slice(&saved).expect("decode journal");
        assert_eq!(recovered, request);
        let transport = scripted_transport::script([commit_succeeded()]);
        client_without_retry(&transport)
            .commit(&namespace_id(), &recovered)
            .await
            .expect("recover");
        assert_eq!(transport.attempts(), 1);
    }
}

#[tokio::test]
async fn streams_over_the_inline_limit_upload_the_buffered_prefix_and_remainder() {
    let bytes = b"larger than the inline limit";
    let transport = scripted_transport::script([
        inline_capabilities(),
        begin_proxied(),
        completed(content_ref(bytes)),
        completed(content_ref(bytes)),
        commit_succeeded(),
    ]);
    let (source, _) = watched_source(bytes, 11);
    client_without_retry(&transport)
        .put_file_stream(&spec(), source)
        .await
        .expect("put");
    let sent = transport.sent();
    assert_eq!(sent.len(), 5);
    assert_eq!(sent[2].body_bytes(), bytes.len());
    assert!(sent[1].url.ends_with("/uploads"));
    assert!(sent[4].url.ends_with("/commits"));
}

#[tokio::test]
async fn staging_rejects_a_non_completed_completion_response() {
    let namespace_id = NamespaceId::parse("demo").expect("valid namespace id");
    let upload_id = UploadId::parse("upl_00000000000000000000000001").expect("valid upload id");
    let statuses = [
        (
            "open",
            UploadSessionStatus::Open {
                expires_at_ms: 1_000,
                checksum_algorithm: loonfs_types::ChecksumAlgorithm::Crc64nvme,
                part_size_bytes: None,
                transfer: None,
                content_ref: None,
            },
        ),
        (
            "aborted",
            UploadSessionStatus::Aborted {
                aborted_at_ms: 2_000,
            },
        ),
    ];

    for (status_name, status) in statuses {
        let response = UploadSession {
            namespace_id: namespace_id.clone(),
            upload_id: upload_id.clone(),
            mode: loonfs_types::UploadMode::ServiceProxied,
            status,
        };
        let transport =
            crate::scripted_transport::script([crate::scripted_transport::Outcome::Success(
                serde_json::to_vec(&response).expect("serialize response"),
            )]);
        let client = client(&transport);

        let error = client
            .complete_staged(&namespace_id, &upload_id)
            .await
            .expect_err("a completion response must report completed");
        assert_matches!(
            &error,
            ClientError::Protocol(message)
                if message.contains(upload_id.as_str()) && message.contains(status_name),
            "expected protocol error, got {error:?}"
        );
        assert_eq!(transport.attempts(), 1);
    }
}
