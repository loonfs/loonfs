//! Diagnosis harness (test only, ignored by default): where a merge's store
//! reads come from.
//!
//! Builds the lab's clean-merge shape in an in-memory store, then merges a
//! fork of N changed files into the namespace, cold (a new runtime with empty
//! caches) or warm (the runtime that wrote everything). Every store request
//! during the merge is recorded with its key, range, bytes, start and end
//! time, the number of metadata segment GETs in flight when it started, and
//! the LoonFS frames of the call stack that sent it. Every manifest PUT is
//! decoded so each segment key maps to its family, owner, run and the phase
//! that first listed it. The output is JSON lines in `MERGE_DIAG_OUT`.
//!
//! Environment: MERGE_DIAG_N (changed files, default 1000), MERGE_DIAG_MODE
//! (cold|warm), MERGE_DIAG_FILES (namespace files, default 100000),
//! MERGE_DIAG_LATENCY_MS (latency added to every store request during the
//! merge, default 20), MERGE_DIAG_OUT (output directory).

use loonfs::publish::{CommitCandidate, CommitIntent, FilesystemOperation, InlineContent};
use loonfs::{CommitId, MergeForkOptions, SharedObjectStore};
use loonfs_test_support::ids::namespace_id;
use loonfs_test_support::stores::{
    Intercept, InterceptStore, Interceptor, MemoryStore, OperationContext, OperationKind, Outcome,
};
use loonfs_types::{AbsolutePath, ContentId, NamespaceId};
use std::backtrace::Backtrace;
use std::collections::BTreeMap;
use std::io::Write as _;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PER_DIRECTORY: usize = 100;
const PER_COMMIT: usize = 200;
const FILES_PER_FOLD: usize = 10_000;
const FILE_BYTES: usize = 4_096;

#[derive(Debug)]
struct Record {
    no: usize,
    phase: String,
    op: &'static str,
    key: String,
    range: Option<(u64, u64)>,
    bytes: Option<u64>,
    start_us: u128,
    end_us: Option<u128>,
    in_flight_segment_gets: usize,
    backtrace: Option<Backtrace>,
}

#[derive(Debug, Clone, serde::Serialize)]
struct SegmentInfo {
    family: String,
    owner: String,
    run_seq: u64,
    run_no: u64,
    tier: String,
    data_end: u64,
    row_count: u64,
    first_manifest_of: String,
    first_phase: String,
    min_row_key: String,
    max_row_key: String,
}

#[derive(Debug)]
struct Recorder {
    measuring: AtomicBool,
    latency: Mutex<Duration>,
    phase: Mutex<String>,
    started: Instant,
    records: Mutex<Vec<Record>>,
    segment_gets_in_flight: Arc<AtomicUsize>,
    segments: Mutex<BTreeMap<String, SegmentInfo>>,
    manifests: Mutex<Vec<(String, String, usize)>>,
}

impl Recorder {
    fn new() -> Self {
        Self {
            measuring: AtomicBool::new(false),
            latency: Mutex::new(Duration::ZERO),
            phase: Mutex::new("setup".to_owned()),
            started: Instant::now(),
            records: Mutex::new(Vec::new()),
            segment_gets_in_flight: Arc::new(AtomicUsize::new(0)),
            segments: Mutex::new(BTreeMap::new()),
            manifests: Mutex::new(Vec::new()),
        }
    }

    fn set_phase(&self, phase: &str) {
        *self.phase.lock().unwrap() = phase.to_owned();
    }

    fn catalog_manifest(&self, key: &str, bytes: &[u8]) {
        let Ok(envelope) = loonfs_types::format::manifest::decode_namespace_manifest_json(bytes)
        else {
            return;
        };
        let payload = envelope.payload();
        let phase = self.phase.lock().unwrap().clone();
        let owner_of_manifest = key.to_owned();
        let mut segments = self.segments.lock().unwrap();
        let mut count = 0;
        for run in &payload.runs {
            for segment in &run.segments {
                count += 1;
                let segment_key = loonfs_objectstore::keys::metadata_segment_object_key(segment);
                segments.entry(segment_key).or_insert_with(|| SegmentInfo {
                    family: format!("{:?}", segment.family),
                    owner: segment.owner_namespace_id.to_string(),
                    run_seq: run.run_seq.0,
                    run_no: run.run_no.0,
                    tier: format!("{:?}", run.tier),
                    data_end: segment.index_block.offset.min(segment.filter_block.offset),
                    row_count: segment.row_count,
                    first_manifest_of: owner_of_manifest.clone(),
                    first_phase: phase.clone(),
                    min_row_key: segment.min_row_key.chars().take(60).collect(),
                    max_row_key: segment.max_row_key.chars().take(60).collect(),
                });
            }
        }
        self.manifests
            .lock()
            .unwrap()
            .push((key.to_owned(), phase, count));
    }
}

struct Guard {
    recorder: Arc<RecorderHandle>,
    no: Option<usize>,
    segment_get: bool,
}

#[derive(Debug)]
struct RecorderHandle(Recorder);

impl Drop for Guard {
    fn drop(&mut self) {
        if self.segment_get {
            self.recorder
                .0
                .segment_gets_in_flight
                .fetch_sub(1, Ordering::SeqCst);
        }
        if let Some(no) = self.no {
            let end = self.recorder.0.started.elapsed().as_micros();
            if let Some(record) = self.recorder.0.records.lock().unwrap().get_mut(no) {
                record.end_us = Some(end);
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Watch(Arc<RecorderHandle>);

#[async_trait::async_trait]
impl Interceptor for Watch {
    type Guard = Guard;

    async fn before(&self, context: &OperationContext<'_>) -> (Intercept, Guard) {
        let recorder = &self.0 .0;
        let key = context.key();
        let (op, range, put_bytes) = match context.kind() {
            OperationKind::Get { range } => (
                "get",
                range.map(|r| (r.start_inclusive, r.end_exclusive)),
                None,
            ),
            OperationKind::Put { bytes, .. } => ("put", None, Some(bytes.len() as u64)),
            other => (operation_name(other), None, None),
        };
        if op == "put" && key.contains("/manifests/") {
            if let OperationKind::Put { bytes, .. } = context.kind() {
                recorder.catalog_manifest(key, bytes);
            }
        }
        let segment_get = op == "get" && key.contains("/segments/");
        let in_flight = if segment_get {
            recorder.segment_gets_in_flight.fetch_add(1, Ordering::SeqCst) + 1
        } else {
            recorder.segment_gets_in_flight.load(Ordering::SeqCst)
        };
        let mut guard = Guard {
            recorder: Arc::clone(&self.0),
            no: None,
            segment_get,
        };
        if !recorder.measuring.load(Ordering::SeqCst) {
            return (Intercept::Continue, guard);
        }
        let wants_stack = op == "get" || (op == "put" && key.contains("/content/"));
        let backtrace = wants_stack.then(Backtrace::force_capture);
        {
            let mut records = recorder.records.lock().unwrap();
            let no = records.len();
            records.push(Record {
                no,
                phase: recorder.phase.lock().unwrap().clone(),
                op,
                key: key.to_owned(),
                range,
                bytes: put_bytes.or_else(|| range.map(|(s, e)| e - s)),
                start_us: recorder.started.elapsed().as_micros(),
                end_us: None,
                in_flight_segment_gets: in_flight,
                backtrace,
            });
            guard.no = Some(no);
        }
        let latency = *recorder.latency.lock().unwrap();
        if !latency.is_zero() {
            tokio::time::sleep(latency).await;
        }
        (Intercept::ContinueWithAfter, guard)
    }

    fn after(&self, context: &OperationContext<'_>, outcome: &Outcome) {
        let Outcome::Bytes(bytes) = outcome else {
            return;
        };
        if !matches!(context.kind(), OperationKind::Get { range: None }) {
            return;
        }
        let mut records = self.0 .0.records.lock().unwrap();
        if let Some(record) = records
            .iter_mut()
            .rev()
            .find(|r| r.op == "get" && r.key == context.key() && r.range.is_none() && r.bytes.is_none())
        {
            record.bytes = Some(*bytes as u64);
        }
    }
}

fn operation_name(kind: &OperationKind<'_>) -> &'static str {
    let name = format!("{kind:?}");
    let first = name.split([' ', '{', '(']).next().unwrap_or("other").to_lowercase();
    Box::leak(first.into_boxed_str())
}

/// The LoonFS frames of a backtrace, innermost first, without the store
/// wrappers and the test harness.
fn loonfs_frames(backtrace: &Backtrace) -> Vec<String> {
    let text = backtrace.to_string();
    let mut frames = Vec::new();
    let mut lines = text.lines().peekable();
    while let Some(line) = lines.next() {
        let trimmed = line.trim();
        let Some((_, symbol)) = trimmed.split_once(": ") else {
            continue;
        };
        if !trimmed
            .split(':')
            .next()
            .is_some_and(|n| n.chars().all(|c| c.is_ascii_digit()))
        {
            continue;
        }
        let location = lines
            .peek()
            .filter(|next| next.trim_start().starts_with("at "))
            .map(|next| next.trim_start().trim_start_matches("at ").to_owned());
        if location.is_some() {
            lines.next();
        }
        let Some(location) = location else {
            continue;
        };
        let Some(at) = location.find("/crates/") else {
            continue;
        };
        let location = location[at + "/crates/".len()..].to_owned();
        if !location.starts_with("loonfs")
            || location.starts_with("loonfs-test-support")
            || location.starts_with("loonfs-objectstore")
        {
            continue;
        }
        // Drops the column.
        let location = match location.rsplit_once(':') {
            Some((head, _)) => head.to_owned(),
            None => location,
        };
        let _ = symbol;
        frames.push(location);
    }
    frames.dedup();
    frames
}

fn env_usize(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.replace('_', "").parse().ok())
        .unwrap_or(default)
}

fn main_path(index: usize) -> String {
    format!(
        "/d{:03}/f{:04}.txt",
        index / PER_DIRECTORY,
        index % PER_DIRECTORY
    )
}

/// A file's bytes: the lab's line naming the file, repeated to `size` (which
/// compresses about 70 to 1), or, with MERGE_DIAG_RANDOM_BYTES=1, bytes from
/// a generator seeded by the line, which don't compress.
fn file_bytes(label: &str, path: &str, size: usize) -> Vec<u8> {
    let line = format!("{label} {path}\n");
    if std::env::var("MERGE_DIAG_RANDOM_BYTES").as_deref() != Ok("1") {
        return line.bytes().cycle().take(size).collect();
    }
    let mut state = line
        .bytes()
        .fold(0x9e37_79b9_7f4a_7c15_u64, |h, b| (h ^ u64::from(b)).wrapping_mul(0x100_0000_01b3))
        | 1;
    (0..size)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 24) as u8
        })
        .collect()
}

async fn commit_puts(
    namespace: &loonfs::Namespace<loonfs::Writable>,
    files: &[(String, Vec<u8>)],
    algorithm: loonfs_types::ChecksumAlgorithm,
    id: &str,
) {
    for (batch_no, batch) in files.chunks(PER_COMMIT).enumerate() {
        let mut values = Vec::new();
        let mut operations = Vec::new();
        for (path, bytes) in batch {
            let value = InlineContent::new(
                ContentId::generate(),
                bytes.clone().into(),
                algorithm,
            );
            operations.push(FilesystemOperation::PutFile {
                path: AbsolutePath::parse(path.clone()).expect("path"),
                content: loonfs_types::FileContent::Ref(value.content_ref().clone()),
                behavior: loonfs::DestinationBehavior::Replace,
                expected_inode_id: None,
                expected_revision_no: None,
            });
            values.push(value);
        }
        let intent = CommitIntent {
            commit_id: CommitId::parse(format!("{id}-{batch_no}")).expect("commit id"),
            actor_id: loonfs_test_support::test_actor(),
            subject: None,
            message: None,
            operations,
            preconditions: Vec::new(),
        };
        namespace
            .commit_candidate(CommitCandidate::with_inline_content(
                intent,
                Vec::new(),
                values,
            ))
            .await
            .expect("commit");
    }
}

/// A writer like `loonfs::test_support::writer`, with a segment block cache
/// of `segment_cache_mb` MiB when that is nonzero.
async fn diag_writer(store: SharedObjectStore, segment_cache_mb: usize) -> loonfs::LoonFs<loonfs::Writable> {
    if segment_cache_mb == 0 {
        return loonfs::test_support::writer(store, "diag-writer").await;
    }
    loonfs::LoonFs::builder_with_store(store, loonfs::Context::Service)
        .writer_id(loonfs_types::WriterId::parse("diag-writer").expect("writer id"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .metadata_cache(
            loonfs::MetadataCache::builder()
                .max_segment_bytes(segment_cache_mb * 1024 * 1024)
                .build(),
        )
        .build()
        .await
        .expect("build writer")
        .with_actor(loonfs_types::ActorId::parse("test-actor").expect("actor"))
}

async fn manifest_summary(store: &SharedObjectStore, namespace: &NamespaceId) -> String {
    let manifest = loonfs_core::test_support::namespace_store(store, namespace)
        .load_current_manifest()
        .await
        .expect("manifest");
    let payload = manifest.payload();
    let segments: usize = payload.runs.iter().map(|run| run.segments.len()).sum();
    format!(
        "{namespace}: runs {} segments {} run_seqs {:?}",
        payload.runs.len(),
        segments,
        payload
            .runs
            .iter()
            .map(|run| (run.run_seq.0, format!("{:?}", run.tier), run.segments.len()))
            .collect::<Vec<_>>()
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "diagnosis harness; run by hand with MERGE_DIAG_* set"]
async fn merge_read_attribution() {
    let changes = env_usize("MERGE_DIAG_N", 1_000);
    let files = env_usize("MERGE_DIAG_FILES", 100_000);
    let latency_ms = env_usize("MERGE_DIAG_LATENCY_MS", 20);
    let mode = std::env::var("MERGE_DIAG_MODE").unwrap_or_else(|_| "cold".to_owned());
    let cold = match mode.as_str() {
        "cold" => true,
        "warm" => false,
        other => panic!("MERGE_DIAG_MODE {other}"),
    };
    let out_dir = std::path::PathBuf::from(
        std::env::var("MERGE_DIAG_OUT").unwrap_or_else(|_| "diag-out".to_owned()),
    );
    std::fs::create_dir_all(&out_dir).expect("out dir");
    let label = format!("{mode}-{changes}-{files}");

    let handle = Arc::new(RecorderHandle(Recorder::new()));
    let memory = MemoryStore::new(loonfs_types::ChecksumAlgorithm::Crc64nvme);
    let store: SharedObjectStore = Arc::new(InterceptStore::with_interceptor(
        memory,
        Watch(Arc::clone(&handle)),
    ));
    let algorithm = store.checksum_algorithm();
    let recorder = &handle.0;
    let [main, fork] = ["diag-main", "diag-fork"].map(namespace_id);

    let setup_started = Instant::now();
    let segment_cache_mb = env_usize("MERGE_DIAG_SEGMENT_CACHE_MB", 0);
    let writer = diag_writer(store.clone(), segment_cache_mb).await;
    writer.create_namespace(&main).await.expect("create main");
    let main_ns = writer.open_namespace(&main).await.expect("open main");
    let all: Vec<(String, Vec<u8>)> = (0..files)
        .map(|index| {
            let path = main_path(index);
            let bytes = file_bytes("main", &path, FILE_BYTES);
            (path, bytes)
        })
        .collect();
    for (chunk_no, chunk) in all.chunks(FILES_PER_FOLD).enumerate() {
        commit_puts(&main_ns, chunk, algorithm, &format!("main-{chunk_no}")).await;
        main_ns.fold_wal().await.expect("fold main");
    }
    drop(all);
    writer.drain().await.expect("drain after main");
    eprintln!(
        "DIAG setup main {files} files in {:?}; {}",
        setup_started.elapsed(),
        manifest_summary(&store, &main).await
    );
    writer.fork_namespace(&main, &fork).await.expect("fork");
    let fork_ns = writer.open_namespace(&fork).await.expect("open fork");
    let directories = files.div_ceil(PER_DIRECTORY);
    let edits = changes / 2;
    let creates = changes - edits;
    let mut fork_files = Vec::new();
    for index in 0..edits {
        let path = main_path(index * (files / edits));
        let bytes = file_bytes("edit", &path, FILE_BYTES + 17);
        fork_files.push((path, bytes));
    }
    for index in 0..creates {
        let path = format!("/d{:03}/n{index:05}.txt", index % directories.min(1_000));
        let bytes = file_bytes("create", &path, FILE_BYTES + 9);
        fork_files.push((path, bytes));
    }
    commit_puts(&fork_ns, &fork_files, algorithm, "fork").await;
    if cold {
        // The lab's restart drains the fork's writer, which folds its tail.
        fork_ns.fold_wal().await.expect("fold the fork");
    }
    drop(fork_ns);
    drop(main_ns);
    let merger = if cold {
        writer.shutdown().await.expect("shutdown");
        drop(writer);
        eprintln!(
            "DIAG cold: {} | {}",
            manifest_summary(&store, &main).await,
            manifest_summary(&store, &fork).await
        );
        diag_writer(store.clone(), segment_cache_mb).await
    } else {
        writer.drain().await.expect("drain");
        eprintln!(
            "DIAG warm: {} | {}",
            manifest_summary(&store, &main).await,
            manifest_summary(&store, &fork).await
        );
        writer
    };
    eprintln!("DIAG setup done in {:?}", setup_started.elapsed());

    // The merge, with every store request recorded.
    *recorder.latency.lock().unwrap() = Duration::from_millis(latency_ms as u64);
    recorder.set_phase("open");
    recorder.measuring.store(true, Ordering::SeqCst);
    let target = merger.open_namespace(&main).await.expect("open main");
    let cache_before = merger.metadata_cache().stats().segment_blocks;
    recorder.set_phase("merge");
    let merge_started = Instant::now();
    let commit = target
        .merge_fork_with_options(
            &fork,
            &MergeForkOptions {
                commit_id: Some(CommitId::parse("diag-merge").expect("id")),
                message: Some("merge".to_owned()),
                through_seq: None,
            },
        )
        .await
        .expect("merge");
    let merge_elapsed = merge_started.elapsed();
    let cache_after = merger.metadata_cache().stats().segment_blocks;
    eprintln!("DIAG segment cache before merge {cache_before:?}");
    eprintln!("DIAG segment cache after merge  {cache_after:?}");
    recorder.measuring.store(false, Ordering::SeqCst);
    *recorder.latency.lock().unwrap() = Duration::ZERO;
    recorder.set_phase("after");
    eprintln!(
        "DIAG merge {label}: {} events at seq {} in {merge_elapsed:?}",
        commit.events.len(),
        commit.committed_seq.0
    );
    // Lists the manifests that the merge left, so later compaction outputs
    // are catalogued too.
    merger.drain().await.expect("drain after merge");
    eprintln!(
        "DIAG after: {} | {}",
        manifest_summary(&store, &main).await,
        manifest_summary(&store, &fork).await
    );

    let segments = recorder.segments.lock().unwrap().clone();
    let records = std::mem::take(&mut *recorder.records.lock().unwrap());
    let path = out_dir.join(format!("{label}.jsonl"));
    let mut output = std::io::BufWriter::new(std::fs::File::create(&path).expect("output"));
    for record in &records {
        let info = segments.get(&record.key);
        let line = serde_json::json!({
            "no": record.no,
            "phase": record.phase,
            "op": record.op,
            "key": record.key,
            "range": record.range,
            "bytes": record.bytes,
            "start_us": record.start_us,
            "end_us": record.end_us,
            "in_flight": record.in_flight_segment_gets,
            "segment": info,
            "frames": record.backtrace.as_ref().map(loonfs_frames),
        });
        writeln!(output, "{line}").expect("write");
    }
    let manifests = recorder.manifests.lock().unwrap().clone();
    let summary = serde_json::json!({
        "label": label,
        "merge_ms": merge_elapsed.as_millis(),
        "latency_ms": latency_ms,
        "segments": segments,
        "manifests": manifests,
    });
    std::fs::write(
        out_dir.join(format!("{label}.segments.json")),
        serde_json::to_string(&summary).expect("json"),
    )
    .expect("write segments");
    if let Some(raw) = records
        .iter()
        .find(|r| r.key.contains("/segments/") && r.backtrace.is_some())
        .and_then(|r| r.backtrace.as_ref())
    {
        std::fs::write(out_dir.join(format!("{label}.raw-backtrace.txt")), raw.to_string())
            .expect("raw");
    }
    eprintln!("DIAG wrote {} records to {}", records.len(), path.display());
}
