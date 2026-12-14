//! Live reads with a consistency. A `strong` read confirms the namespace
//! head before it reads, and an `eventual` read (the default) confirms it
//! only when the last confirmation is older than the runtime's maximum
//! staleness.

use crate::writer_position_reads::{self, Parked};
use loonfs::metrics::DefaultMetricsRecorder;
use loonfs::test_support::{counter, writer};
use loonfs::{
    CommitSeq, Consistency, CoreError, Error, ListDiffOptions, LoonFs, MetadataCache, Namespace,
    NamespaceId, ReadOnly, SharedObjectStore, StatOptions, Writable,
};
use loonfs_objectstore::keys::{metadata_manifest_prefix, wal_prefix};
use loonfs_objectstore::ObjectStoreExtension;
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::ids::{namespace_id, page_limit};
use loonfs_test_support::stores::{
    BlockingStore, KeyPredicate, MemoryStore, OperationSelector, RecordedOperation, RecordingStore,
};
use loonfs_types::ChecksumAlgorithm;
use std::assert_matches;
use std::sync::Arc;

/// The manifest check interval of the fixture's reader runtime.
const INTERVAL_MS: u64 = 1_000;

struct Fixture {
    /// Records every request that either runtime sends, and can park the
    /// namespace's manifest checks.
    recording: Arc<RecordingStore<BlockingStore<MemoryStore>>>,
    /// The reader runtime's monotonic clock.
    clock: Arc<ManualClock>,
    /// The reader runtime's metrics.
    recorder: Arc<DefaultMetricsRecorder>,
    namespace_id: NamespaceId,
    /// The namespace in the writer runtime.
    namespace: Namespace<Writable>,
    /// The namespace in a separate read-only runtime, which reads from its
    /// read cache's anchor.
    reader: Namespace<ReadOnly>,
    writer: LoonFs<Writable>,
}

/// Creates a writer runtime with a namespace that has one file, and a
/// separate read-only runtime over the same store with a manual clock, a
/// one-second manifest check interval, and the default maximum staleness.
/// The store parks the namespace's manifest checks (HEAD requests) once a
/// test calls `block_next`.
async fn fixture(name: &str) -> Fixture {
    fixture_with_staleness(name, loonfs::RuntimeConfig::default().max_staleness_ms).await
}

/// Creates the fixture that [`fixture`] creates, with a reader runtime whose
/// maximum staleness is `max_staleness_ms`.
async fn fixture_with_staleness(name: &str, max_staleness_ms: u64) -> Fixture {
    let namespace_id = namespace_id(name);
    let recording = Arc::new(RecordingStore::new(
        BlockingStore::new(
            MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
            KeyPredicate::manifest(&namespace_id),
            OperationSelector::Head,
        ),
        KeyPredicate::any(),
    ));
    let store: SharedObjectStore = recording.clone();
    let writer = writer(store.clone(), name).await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .put_file("/file.txt", b"file")
        .await
        .expect("commit file");
    writer.drain().await.expect("drain");
    let clock = Arc::new(ManualClock::new(1_000_000));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let reader = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .monotonic_timer(clock.clone())
        .config(loonfs::RuntimeConfig {
            manifest_revalidation_interval_ms: INTERVAL_MS,
            max_staleness_ms,
            ..loonfs::RuntimeConfig::default()
        })
        .metrics_recorder(recorder.clone())
        .build()
        .await
        .expect("reader")
        .namespace(&namespace_id);
    Fixture {
        recording,
        clock,
        recorder,
        namespace_id,
        namespace,
        reader,
        writer,
    }
}

/// Returns how many reads of the runtime with `recorder` took their head
/// from `source`.
fn reads_from(recorder: &DefaultMetricsRecorder, source: &str) -> u64 {
    counter(
        &recorder.snapshot(),
        "loonfs.read_head.source",
        &[("source", source)],
    )
}

impl Fixture {
    /// Returns how many reader runtime reads refreshed the cached head, and
    /// how many took it as it was.
    fn cached_head_sources(&self) -> (u64, u64) {
        (
            reads_from(&self.recorder, "refreshed"),
            reads_from(&self.recorder, "eventual"),
        )
    }

    async fn shutdown(self) {
        self.writer.shutdown().await.expect("writer shutdown");
    }
}

/// Returns `reader` at `consistency`.
fn at(reader: &Namespace<ReadOnly>, consistency: Consistency) -> Namespace<ReadOnly> {
    match consistency {
        Consistency::Eventual => reader.clone(),
        Consistency::Strong => reader.strong(),
    }
}

/// Checks that eventual reads in a separate reader runtime send no request
/// while the reader's head was confirmed less than the maximum staleness ago, and
/// that the first eventual read after the maximum staleness passes sends the WAL probe, plus
/// the manifest check because the manifest check interval has passed too.
#[tokio::test]
async fn an_eventual_read_sends_no_request_within_its_maximum_staleness() {
    let fixture = fixture("eventual-staleness").await;
    let reader = &fixture.reader;
    let strong = reader.strong();
    strong.stat("/file.txt").await.expect("strong stat");
    strong
        .list("/")
        .next()
        .await
        .expect("a page")
        .expect("strong list");
    strong.read_file("/file.txt").await.expect("strong read");
    let (refreshes, eventual_reads) = fixture.cached_head_sources();

    fixture.recording.reset();
    fixture.clock.advance_ms(INTERVAL_MS - 1);
    let entry = reader.stat("/file.txt").await.expect("eventual stat");
    reader
        .list("/")
        .next()
        .await
        .expect("a page")
        .expect("eventual list");
    let file = reader.read_file("/file.txt").await.expect("eventual read");
    assert_eq!(file.bytes, b"file");
    assert_eq!(fixture.recording.take(), []);
    assert_eq!(
        fixture.cached_head_sources(),
        (refreshes, eventual_reads + 3)
    );

    fixture.clock.advance_ms(1);
    let confirmed = reader
        .stat("/file.txt")
        .await
        .expect("eventual stat after the maximum staleness");
    assert_eq!(confirmed.head_seq, entry.head_seq);
    assert_matches!(
        fixture.recording.take().as_slice(),
        [
            RecordedOperation::Get {
                key: wal_key,
                range: None,
                result_bytes: 0,
            },
            RecordedOperation::Head { key: manifest_key },
            RecordedOperation::GetWithMetadata { key: boundary_key, .. },
        ] if manifest_key.starts_with(&metadata_manifest_prefix(&fixture.namespace_id))
            && wal_key.starts_with(&wal_prefix(&fixture.namespace_id))
            && *boundary_key == loonfs_objectstore::keys::boundary(&fixture.namespace_id)
    );
    assert_eq!(
        fixture.cached_head_sources(),
        (refreshes + 1, eventual_reads + 3)
    );
    fixture.shutdown().await;
}

/// Checks that a runtime whose maximum staleness is zero confirms the head
/// on a read that sets no consistency, such as a revision listing without
/// options.
#[tokio::test]
async fn a_zero_maximum_staleness_confirms_reads_that_set_no_consistency() {
    let fixture = fixture("zero-staleness").await;
    let store: SharedObjectStore = fixture.recording.clone();
    let reader = LoonFs::builder_with_store(store, loonfs::Context::Service)
        .read_only()
        .monotonic_timer(fixture.clock.clone())
        .config(loonfs::RuntimeConfig {
            max_staleness_ms: 0,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("reader")
        .namespace(&fixture.namespace_id);
    reader.stat("/file.txt").await.expect("warm read");
    fixture
        .namespace
        .put_file("/next.txt", b"next")
        .await
        .expect("commit");
    fixture.recording.reset();
    let revisions = reader
        .list_file_revisions("/next.txt")
        .page_limit(page_limit(10))
        .page()
        .await
        .expect("the listing confirms the head and finds the new file");
    assert_eq!(revisions.revisions.len(), 1);
    assert!(!fixture.recording.take().is_empty());
    fixture.shutdown().await;
}

/// Checks that the head that reads start from never moves backwards on a
/// runtime. An eventual read within the maximum staleness can miss another
/// writer's commit, but after a `strong` read sees the commit, an eventual
/// read within the maximum staleness reads at that commit's head or a newer
/// one, not at the head the reader confirmed before it.
#[tokio::test]
async fn an_eventual_read_after_a_strong_read_never_reads_an_older_head() {
    let fixture = fixture("eventual-monotonic").await;
    let reader = &fixture.reader;
    let long = StatOptions::default();
    let before = reader
        .stat_with_options("/file.txt", &long)
        .await
        .expect("first eventual read");
    let commit = fixture
        .namespace
        .put_file("/next.txt", b"next")
        .await
        .expect("commit");
    let stale = reader
        .stat_with_options("/file.txt", &long)
        .await
        .expect("eventual read within the maximum staleness");
    assert_eq!(stale.head_seq, before.head_seq);

    let strong = reader
        .strong()
        .stat("/next.txt")
        .await
        .expect("strong read");
    assert_eq!(strong.head_seq, commit.committed_seq);
    let after = reader
        .stat_with_options("/next.txt", &long)
        .await
        .expect("eventual read after the strong read");
    assert!(
        after.head_seq >= commit.committed_seq,
        "an eventual read at {} after a strong read at {}",
        after.head_seq,
        commit.committed_seq
    );
    fixture.shutdown().await;
}

/// Checks that a read view captures the head at the consistency of the
/// handle that captured it. Within the maximum staleness, a view from the
/// eventual handle captures the head that the reader confirmed last, and a
/// view from a `strong` copy confirms the head first, so it sees another
/// runtime's commit.
#[tokio::test]
async fn a_read_view_captures_the_head_at_its_handles_consistency() {
    let fixture = fixture("view-consistency").await;
    let reader = &fixture.reader;
    let before = reader.stat("/file.txt").await.expect("eventual read");
    let commit = fixture
        .namespace
        .put_file("/next.txt", b"next")
        .await
        .expect("commit");
    let eventual = reader.read_view().await.expect("eventual view");
    assert_eq!(eventual.head_seq(), before.head_seq);
    let strong = reader.strong().read_view().await.expect("strong view");
    assert_eq!(strong.head_seq(), commit.committed_seq);
    strong
        .stat("/next.txt")
        .await
        .expect("the strong view's commit");
    fixture.shutdown().await;
}

/// Creates a read-only runtime over `store` whose head cache has
/// `max_head_bytes`, with a manual clock, a one-second manifest check
/// interval, and `recorder` for its metrics.
async fn budgeted_reader(
    store: &SharedObjectStore,
    clock: Arc<ManualClock>,
    recorder: Arc<DefaultMetricsRecorder>,
    max_head_bytes: usize,
) -> LoonFs<ReadOnly> {
    LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .read_only()
        .monotonic_timer(clock)
        .metrics_recorder(recorder)
        .config(loonfs::RuntimeConfig {
            manifest_revalidation_interval_ms: INTERVAL_MS,
            ..loonfs::RuntimeConfig::default()
        })
        .metadata_cache(
            MetadataCache::builder()
                .max_head_bytes(max_head_bytes)
                .build(),
        )
        .build()
        .await
        .expect("reader")
}

/// Returns whether a runtime whose head cache has `max_head_bytes` keeps
/// the namespace's head after a strong read, so an eventual read takes it
/// without loading the namespace.
async fn keeps_the_head(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
    max_head_bytes: usize,
) -> bool {
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let reader = budgeted_reader(
        store,
        Arc::new(ManualClock::new(1_000_000)),
        recorder.clone(),
        max_head_bytes,
    )
    .await;
    let namespace = reader.namespace(namespace_id);
    namespace
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong read");
    let loads = reads_from(&recorder, "loaded");
    namespace
        .stat_with_options("/file.txt", &StatOptions::default())
        .await
        .expect("eventual read");
    reads_from(&recorder, "loaded") == loads
}

/// Checks that an eventual read after a strong read never reads an older
/// head when the newer head is too large for the head cache.
///
/// A commit can't change a namespace's root grants, so the test grows the
/// head another way. It writes the manifest boundary object at manifest 1,
/// as a collection would, and the reader's next head includes the boundary
/// object that its manifest check read. Then another writer takes the
/// namespace over. The reader's head budget is the smallest that keeps the
/// head from before the boundary object was written, so the newer head is
/// too large to cache. The takeover's WAL-tail projection goes to the tail
/// cache, which has a budget of its own, so it doesn't evict the older head. A cache that kept the older
/// head after refusing the newer one would return the sequence from before
/// the takeover to the eventual read at the end.
#[tokio::test]
async fn an_eventual_read_after_a_strong_read_of_a_head_too_large_to_cache_loads_it() {
    let namespace_id = namespace_id("eventual-oversized");
    let store: SharedObjectStore = Arc::new(MemoryStore::new(ChecksumAlgorithm::Crc64nvme));
    let writer = writer(store.clone(), "a").await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .put_file("/file.txt", b"file")
        .await
        .expect("commit file");
    writer.shutdown().await.expect("writer shutdown");

    let (mut lower, mut upper) = (0, 64 * 1024);
    assert!(keeps_the_head(&store, &namespace_id, upper).await);
    while upper - lower > 1 {
        let middle = lower + (upper - lower) / 2;
        if keeps_the_head(&store, &namespace_id, middle).await {
            upper = middle;
        } else {
            lower = middle;
        }
    }
    let clock = Arc::new(ManualClock::new(1_000_000));
    let recorder = Arc::new(DefaultMetricsRecorder::new());
    let reader = budgeted_reader(&store, clock.clone(), recorder.clone(), upper).await;
    let namespace = reader.namespace(&namespace_id);
    let before = namespace
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong read");

    store
        .put_if_absent(
            &loonfs_objectstore::keys::boundary(&namespace_id),
            loonfs_types::format::control::encode_control_state(
                loonfs_types::format::control::ControlObjectKind::Boundary,
                &loonfs_types::format::control::BoundaryPayload {
                    namespace_id: namespace_id.clone(),
                    boundary: loonfs_types::format::control::ManifestBoundary::Manifest {
                        manifest_no: loonfs_types::ManifestNo(1),
                    },
                },
            )
            .expect("encode the boundary")
            .into(),
        )
        .await
        .expect("write the boundary");
    let peer = loonfs::test_support::writer(store.clone(), "b").await;
    let commit = peer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .put_file("/peer.txt", &[b'p'; 8 * 1024])
        .await
        .expect("the peer takes over");
    assert!(commit.committed_seq > before.head_seq);
    clock.advance_ms(INTERVAL_MS);
    let strong = namespace
        .strong()
        .stat("/peer.txt")
        .await
        .expect("strong read");
    assert_eq!(strong.head_seq, commit.committed_seq);

    let loads = reads_from(&recorder, "loaded");
    let after = namespace
        .stat_with_options("/file.txt", &StatOptions::default())
        .await
        .expect("eventual read");
    assert_eq!(after.head_seq, commit.committed_seq);
    assert_eq!(
        reads_from(&recorder, "loaded"),
        loads + 1,
        "the eventual read loads the namespace"
    );
    peer.shutdown().await.expect("peer shutdown");
}

/// Checks that a commit that loads the session's position waits for a
/// read's load in flight, and that the reads after it never return a head
/// older than the load's.
///
/// The test drops the session's position, so the next commit and the next
/// read each load the namespace from the store. A strong read's load waits
/// at its last manifest check. A commit started then sends nothing until
/// the load returns, because every turn of the session's engine waits for
/// the namespace's head gate, which the load keeps. The load then returns a
/// head below the commit, and the reads after the commit start from the
/// commit's position, and after the session's close from the head that the
/// close installs. After a peer takes the namespace over, the first eventual
/// read past its maximum staleness refreshes that cached head and returns
/// the peer's commit.
#[tokio::test(start_paused = true)]
async fn a_commit_that_loads_the_position_waits_for_a_reads_load() {
    let fixture = writer_position_reads::fixture("reload-waits", Parked::LoadChecks).await;
    let parked = fixture.recording.inner();
    fixture.drop_position().await;
    parked.block_next();
    let strong = fixture.reader.strong();
    let (loaded, commit) = futures::join!(strong.stat("/small.txt"), async {
        parked.wait_until_blocked().await;
        fixture.recording.reset();
        let mut commit = std::pin::pin!(fixture.put("/during.txt"));
        assert!(
            writer_position_reads::stays_pending(commit.as_mut()).await,
            "the commit waits for the read's load"
        );
        assert_eq!(
            fixture.recording.take(),
            [],
            "the commit sends nothing while the load waits"
        );
        parked.release();
        commit.await.expect("the commit after the load")
    });
    let loaded = loaded.expect("the load");
    assert!(
        loaded.head_seq < commit.committed_seq,
        "the load's head {} is from before the commit at {}",
        loaded.head_seq,
        commit.committed_seq
    );
    let positioned = fixture
        .reader
        .stat("/during.txt")
        .await
        .expect("a read from the new position");
    assert_eq!(positioned.head_seq, commit.committed_seq);
    fixture
        .writer
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("a handle on the session")
        .close()
        .await;
    let closed = fixture
        .reader
        .stat("/during.txt")
        .await
        .expect("an eventual read after the close");
    assert_eq!(closed.head_seq, commit.committed_seq);

    let peer = writer_position_reads::peer(&fixture, "reload-waits-peer").await;
    let peer_commit = peer
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open namespace")
        .put_file("/peer.txt", b"peer")
        .await
        .expect("the peer takes over");
    fixture
        .clock
        .advance_ms(writer_position_reads::MAX_STALENESS_MS);
    let entry = fixture
        .reader
        .stat_with_options("/during.txt", &StatOptions::default())
        .await
        .expect("an eventual read after the takeover");
    assert_eq!(entry.head_seq, peer_commit.committed_seq);
}

/// Checks that an open in a runtime without a session sends no claim request
/// while a read's load of the namespace is in flight, and that the
/// runtime's reads after the open never return a head older than the load's,
/// even after another runtime claims the namespace and commits.
///
/// The load waits at its last manifest check, and the open's claim waits for
/// the namespace's head gate, which the load keeps. So the session's
/// position appears only after the load has cached its head, and the
/// position is at least as new as that head.
#[tokio::test(start_paused = true)]
async fn an_open_waits_for_a_reads_load() {
    let fixture = writer_position_reads::fixture("open-waits", Parked::LoadChecks).await;
    let (runtime, _) = writer_position_reads::recorded_peer(&fixture, "open-waits-other").await;
    let reader = runtime.read_only().namespace(&fixture.namespace_id);
    let parked = fixture.recording.inner();
    parked.block_next();
    let (loaded, session) = futures::join!(reader.stat("/small.txt"), async {
        parked.wait_until_blocked().await;
        fixture.recording.reset();
        let mut opening = std::pin::pin!(runtime.open_namespace(&fixture.namespace_id));
        assert!(
            writer_position_reads::stays_pending(opening.as_mut()).await,
            "the open waits for the read's load"
        );
        assert_eq!(
            fixture.recording.take(),
            [],
            "the open sends no claim request while the load waits"
        );
        parked.release();
        opening.await.expect("the open after the load")
    });
    let loaded = loaded.expect("the load");
    let third = writer_position_reads::peer(&fixture, "open-waits-third").await;
    let commit = third
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("open namespace")
        .put_file("/third.txt", b"third")
        .await
        .expect("the third runtime claims and commits");
    let within = reader
        .stat("/small.txt")
        .await
        .expect("an eventual read within the maximum staleness");
    assert!(
        within.head_seq >= loaded.head_seq,
        "the read's head {} is below the load's {}",
        within.head_seq,
        loaded.head_seq
    );
    fixture
        .clock
        .advance_ms(writer_position_reads::MAX_STALENESS_MS);
    let after = reader
        .stat("/third.txt")
        .await
        .expect("an eventual read past the maximum staleness");
    assert_eq!(after.head_seq, commit.committed_seq);
    drop(session);
}

/// Checks that an eventual read with no cached head that arrives during an
/// open waits for the open, sends nothing meanwhile, and then starts from
/// the session's new position without loading the namespace.
///
/// The open's fence put waits, and the read, which finds no position and no
/// cached head, waits for the namespace's head gate, which the open's claim
/// keeps. Once the claim has stored its position, the read looks at the
/// session again and starts from the position.
#[tokio::test(start_paused = true)]
async fn a_read_that_waited_for_an_open_starts_from_the_position() {
    let fixture = writer_position_reads::fixture("read-waits-for-open", Parked::WalPuts).await;
    let (runtime, recorder) =
        writer_position_reads::recorded_peer(&fixture, "read-waits-for-open-other").await;
    let reader = runtime.read_only().namespace(&fixture.namespace_id);
    let parked = fixture.recording.inner();
    parked.block_next();
    let (session, entry) = futures::join!(runtime.open_namespace(&fixture.namespace_id), async {
        parked.wait_until_blocked().await;
        fixture.recording.reset();
        let mut read = std::pin::pin!(reader.stat("/small.txt"));
        assert!(
            writer_position_reads::stays_pending(read.as_mut()).await,
            "the read waits for the open"
        );
        assert_eq!(
            fixture.recording.take(),
            [],
            "the read sends nothing while the open waits"
        );
        parked.release();
        read.await.expect("the read after the open")
    });
    let session = session.expect("the open");
    assert_eq!(
        writer_position_reads::head_sources(&recorder),
        (1, 0),
        "the read starts from the position and loads nothing"
    );
    assert_eq!(
        entry.head_seq,
        fixture
            .namespace
            .last_published_seq()
            .expect("the fixture's commit"),
        "the read returns the namespace's head"
    );
    drop(session);
}

/// Checks that the strong reads of one namespace in a reader runtime share
/// the runtime's refreshes of the namespace's head, and that the refresh
/// confirms the head for the eventual reads after it.
///
/// A strong read starts a refresh, whose successor probe the store parks.
/// Strong reads that arrive during that refresh wait for it, because it
/// might have sent its probes before they started, and then share the next
/// one. So the wave sends two WAL probes, one for each refresh, and the
/// successor probe of the first, because the second refresh is within the
/// manifest check interval of the first.
#[tokio::test]
async fn a_wave_of_strong_reads_shares_at_most_two_refreshes() {
    let fixture = fixture("strong-wave").await;
    fixture
        .reader
        .stat("/file.txt")
        .await
        .expect("cache a view");
    fixture.clock.advance_ms(INTERVAL_MS);
    let gate = fixture.recording.inner();
    gate.block_next();
    fixture.recording.reset();
    let strong = fixture.reader.strong();
    let (first, ()) = futures::join!(strong.stat("/file.txt"), async {
        gate.wait_until_blocked().await;
        let mut wave = std::pin::pin!(futures::future::join_all(
            (0..4).map(|_| strong.stat("/file.txt"))
        ));
        assert!(
            futures::poll!(wave.as_mut()).is_pending(),
            "the reads wait for the parked refresh"
        );
        gate.release();
        for entry in wave.await {
            entry.expect("a read during the refresh");
        }
    });
    first.expect("the read that started the first refresh");
    let operations = fixture.recording.take();
    let is_wal = |key: &str| key.starts_with(&wal_prefix(&fixture.namespace_id));
    let probes = |manifests: bool| {
        operations
            .iter()
            .filter(|operation| match operation {
                RecordedOperation::Head { key } => manifests && !is_wal(key),
                RecordedOperation::Get { key, .. } => !manifests && is_wal(key),
                _ => false,
            })
            .count()
    };
    assert_eq!(
        (probes(true), probes(false)),
        (1, 2),
        "successor probes and WAL probes: {operations:?}"
    );
    fixture
        .reader
        .stat("/file.txt")
        .await
        .expect("an eventual read");
    assert_eq!(
        fixture.recording.take(),
        [],
        "the refresh confirmed the head"
    );
    fixture.shutdown().await;
}

/// Checks that a writer session's position becomes the namespace's cached
/// head when the session closes. A read with the default consistency
/// (eventual) within its maximum staleness then sends no request, and the
/// next strong read sends only the WAL probe, without loading the namespace
/// from the store.
#[tokio::test]
async fn a_closed_sessions_position_becomes_the_cached_head() {
    let fixture = writer_position_reads::fixture("closed-session", Parked::WalPuts).await;
    let commit = fixture.put("/next.txt").await.expect("commit");
    fixture
        .writer
        .open_namespace(&fixture.namespace_id)
        .await
        .expect("a handle on the session")
        .close()
        .await;
    fixture.recording.reset();
    let entry = fixture
        .reader
        .stat("/next.txt")
        .await
        .expect("an eventual read after the close");
    assert_eq!(entry.head_seq, commit.committed_seq);
    assert_eq!(fixture.recording.take(), []);

    let entry = fixture
        .reader
        .strong()
        .stat("/next.txt")
        .await
        .expect("a strong read after the close");
    assert_eq!(entry.head_seq, commit.committed_seq);
    assert_matches!(
        fixture.recording.take().as_slice(),
        [RecordedOperation::Get {
            key,
            range: None,
            result_bytes: 0,
        }] if key.starts_with(&wal_prefix(&fixture.namespace_id))
    );
}

/// Commits `/{name}` in the fixture's writer runtime and returns the
/// commit's sequence.
async fn commit(fixture: &Fixture, name: &str) -> CommitSeq {
    fixture
        .namespace
        .put_file(&format!("/{name}"), name.as_bytes())
        .await
        .expect("commit")
        .committed_seq
}

/// Checks that an eventual change feed page or diff whose position is ahead
/// of the reader's cached head confirms the head and reads at the confirmed
/// head, that a position at the cached head sends no request, and that a
/// position still ahead of the confirmed head returns the core's error.
#[tokio::test]
async fn an_eventual_read_confirms_the_head_for_a_position_ahead_of_its_cached_head() {
    let fixture = fixture("position-ahead").await;
    let reader = &fixture.reader;
    let cached = reader
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong stat")
        .head_seq;
    let head_seq = commit(&fixture, "next.txt").await;
    fixture.recording.reset();
    let page = reader
        .list_changes(cached)
        .page()
        .await
        .expect("a page at the cached head");
    assert_eq!(page.head_seq, cached);
    assert_eq!(fixture.recording.take(), []);

    let page = reader
        .list_changes(head_seq)
        .page()
        .await
        .expect("a page at the writer's head");
    assert_eq!((page.head_seq, page.changes.len()), (head_seq, 0));

    let head_seq = commit(&fixture, "later.txt").await;
    let diff = reader
        .list_diff_with_options(
            cached,
            &ListDiffOptions {
                to_seq: Some(head_seq),
                ..ListDiffOptions::default()
            },
        )
        .await
        .expect("a diff to the writer's head");
    assert_eq!(diff.to_seq, head_seq);

    // A diff without a `to_seq` ends at the head that the page reads, so its
    // `from_seq` is the position that the page has to reach.
    let head_seq = commit(&fixture, "latest.txt").await;
    let diff = reader
        .list_diff_with_options(head_seq, &ListDiffOptions::default())
        .await
        .expect("a diff from the writer's head");
    assert_eq!(diff.to_seq, head_seq);

    let ahead = CommitSeq(head_seq.0 + 1);
    assert_matches!(
        reader.list_changes(ahead).page().await,
        Err(Error::InvalidRequest {
            param: "after_seq",
            ..
        })
    );
    assert_matches!(
        reader
            .list_diff_with_options(
                cached,
                &ListDiffOptions {
                    to_seq: Some(ahead),
                    ..ListDiffOptions::default()
                },
            )
            .await,
        Err(Error::Core(CoreError::InvalidDiffRange {
            param: "to_seq",
            ..
        }))
    );
    assert_matches!(
        reader
            .list_diff_with_options(ahead, &ListDiffOptions::default())
            .await,
        Err(Error::Core(CoreError::InvalidDiffRange {
            param: "from_seq",
            ..
        }))
    );
    fixture.shutdown().await;
}

/// Checks that an eventual page resumes a directory, revision, or trash
/// cursor that the writer minted at a head newer than the reader's cached
/// head, and that a cursor minted ahead of the confirmed head returns the
/// core's error.
#[tokio::test]
async fn an_eventual_page_resumes_a_cursor_minted_at_a_newer_head() {
    let fixture = fixture("cursor-ahead").await;
    let (namespace, reader) = (&fixture.namespace, &fixture.reader);
    for name in ["a.txt", "b.txt"] {
        commit(&fixture, name).await;
    }
    namespace
        .append_file("/file.txt", b"more")
        .await
        .expect("a second revision");
    for path in ["/a.txt", "/b.txt"] {
        namespace.delete_path(path).await.expect("delete");
    }
    reader
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong stat");
    let limit = page_limit(1);

    let head_seq = commit(&fixture, "c.txt").await;
    let page = namespace.list("/").page_limit(limit).page().await;
    let directory_cursor = page.expect("a page").next_cursor.expect("a cursor");
    let page = reader.list("/").page_limit(limit);
    let page = page.cursor(Some(directory_cursor.clone())).page().await;
    let page = page.expect("the reader resumes the listing");
    assert_eq!((page.head_seq, page.entries.len()), (head_seq, 1));

    let head_seq = commit(&fixture, "d.txt").await;
    let page = namespace.list_file_revisions("/file.txt").page_limit(limit);
    let cursor = page.page().await.expect("a page").next_cursor;
    let page = reader.list_file_revisions("/file.txt").page_limit(limit);
    let page = page
        .cursor(cursor)
        .page()
        .await
        .expect("the reader resumes");
    assert_eq!((page.head_seq, page.revisions.len()), (head_seq, 1));

    let head_seq = commit(&fixture, "e.txt").await;
    let page = namespace.list_trash().page_limit(limit).page().await;
    let cursor = page.expect("a page").next_cursor;
    let page = reader.list_trash().page_limit(limit).cursor(cursor);
    let page = page.page().await.expect("the reader resumes the trash");
    assert_eq!((page.head_seq, page.entries.len()), (head_seq, 1));

    let mut ahead: loonfs_types::DirectoryPageCursor =
        loonfs_types::decode_cursor(&directory_cursor).expect("decode the cursor");
    ahead.head_seq = CommitSeq(head_seq.0 + 1);
    let ahead = loonfs_types::encode_cursor(&ahead).expect("encode");
    let page = reader.list("/").page_limit(limit).cursor(Some(ahead));
    assert_matches!(
        page.page().await,
        Err(Error::Core(CoreError::InvalidCursor(_)))
    );
    fixture.shutdown().await;
}

/// Returns the requests that the reader of a fixture named `name` sends for
/// a change feed page, read as `consistency` asks, at the writer's head
/// after the reader confirmed the head before the writer's last commit.
async fn changes_page_at_the_writers_head_requests(
    name: &str,
    consistency: Consistency,
) -> Vec<RecordedOperation> {
    let fixture = fixture(name).await;
    fixture
        .reader
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong stat");
    let head_seq = commit(&fixture, "next.txt").await;
    fixture.recording.reset();
    let page = at(&fixture.reader, consistency).list_changes(head_seq);
    let page = page.page().await.expect("a page at the writer's head");
    assert_eq!(page.head_seq, head_seq);
    let operations = fixture.recording.take();
    fixture.shutdown().await;
    operations
}

/// Returns `operations` with the size of each read that returned bytes set
/// to 1, because a WAL object's compressed size depends on its random IDs.
fn without_sizes(mut operations: Vec<RecordedOperation>) -> Vec<RecordedOperation> {
    for operation in &mut operations {
        if let RecordedOperation::Get { result_bytes, .. }
        | RecordedOperation::GetWithMetadata { result_bytes, .. } = operation
        {
            *result_bytes = (*result_bytes).min(1);
        }
    }
    operations
}

/// Checks that an eventual change feed page whose `after_seq` is ahead of
/// the reader's cached head sends the requests of a strong page, and no
/// more.
#[tokio::test]
async fn an_eventual_page_ahead_of_its_cached_head_sends_the_requests_of_a_strong_page() {
    let name = "changes-ahead-requests";
    let eventual =
        without_sizes(changes_page_at_the_writers_head_requests(name, Consistency::Eventual).await);
    let strong =
        without_sizes(changes_page_at_the_writers_head_requests(name, Consistency::Strong).await);
    assert!(!strong.is_empty(), "a strong page confirms the head");
    assert_eq!(eventual, strong);
}

/// Checks that in a runtime whose maximum staleness is zero, an eventual
/// change feed page whose `after_seq` is ahead of the head sends the
/// requests of a strong page, and no more, because the eventual page has
/// already confirmed the head as a strong page does.
#[tokio::test]
async fn an_eventual_page_ahead_of_the_head_confirms_it_once_at_zero_staleness() {
    let fixture = fixture_with_staleness("zero-staleness-ahead", 0).await;
    let head_seq = fixture
        .reader
        .strong()
        .stat("/file.txt")
        .await
        .expect("strong stat")
        .head_seq;
    let ahead = CommitSeq(head_seq.0 + 1);
    let mut requests = Vec::new();
    for consistency in [Consistency::Eventual, Consistency::Strong] {
        fixture.recording.reset();
        assert_matches!(
            at(&fixture.reader, consistency)
                .list_changes(ahead)
                .page()
                .await,
            Err(Error::InvalidRequest {
                param: "after_seq",
                ..
            })
        );
        requests.push(without_sizes(fixture.recording.take()));
    }
    assert!(!requests[1].is_empty(), "a strong page confirms the head");
    assert_eq!(requests[0], requests[1]);
    fixture.shutdown().await;
}

/// Checks that a strong read whose WAL probe waits longer than the manifest
/// check interval sends the manifest check after the probe's response, and
/// returns a commit that a fold and a collection moved out of the WAL while
/// the probe waited.
///
/// The reader's view is at a manifest with a WAL object above its tip that
/// it hasn't read, and its manifest check isn't due when the read starts.
/// While the WAL probe is parked, the clock passes the interval, a fold
/// folds that WAL object into a newer manifest, and a collection deletes the
/// WAL object. The probe then finds nothing, so only the manifest check
/// finds the newer manifest.
#[tokio::test]
async fn a_wal_probe_longer_than_the_interval_is_followed_by_a_manifest_check() {
    let namespace_id = namespace_id("long-probe");
    let blocking = Arc::new(BlockingStore::new(
        MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::Get,
    ));
    let store: SharedObjectStore = blocking.clone();
    // Records the reader's requests only.
    let recording = Arc::new(RecordingStore::new(blocking.clone(), KeyPredicate::any()));
    let writer = writer(store.clone(), "long-probe").await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    let namespace = writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace");
    namespace
        .put_file("/file.txt", b"file")
        .await
        .expect("commit file");
    writer.drain().await.expect("drain");
    let clock = Arc::new(ManualClock::new(1_000_000));
    let reader = LoonFs::builder_with_store(recording.clone(), loonfs::Context::Service)
        .read_only()
        .monotonic_timer(clock.clone())
        .config(loonfs::RuntimeConfig {
            manifest_revalidation_interval_ms: INTERVAL_MS,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("reader")
        .namespace(&namespace_id);
    reader.stat("/file.txt").await.expect("cache a view");
    let unread = loonfs_core::test_support::namespace_store(&store, &namespace_id)
        .load_read_state()
        .await
        .expect("load head")
        .wal_no
        .successor()
        .expect("next WAL number");
    let next = namespace
        .put_file("/next.txt", b"next")
        .await
        .expect("commit above the view");
    writer.drain().await.expect("drain");

    recording.reset();
    blocking.block_next();
    let strong = reader.strong();
    let (entry, ()) = futures::join!(strong.stat("/next.txt"), async {
        blocking.wait_until_blocked().await;
        clock.advance_ms(INTERVAL_MS + 1);
        writer
            .open_namespace(&namespace_id)
            .await
            .expect("open namespace")
            .fold_wal()
            .await
            .expect("fold the WAL");
        store
            .delete(&crate::common::wal_key(&namespace_id, unread))
            .await
            .expect("collect the folded WAL object");
        blocking.release();
    });
    let entry = entry.expect("the read returns the folded commit");
    assert_eq!(entry.head_seq, next.committed_seq);
    let unread_key = crate::common::wal_key(&namespace_id, unread);
    let next_key =
        crate::common::wal_key(&namespace_id, unread.successor().expect("next WAL number"));
    let manifests = metadata_manifest_prefix(&namespace_id);
    let boundary = loonfs_objectstore::keys::boundary(&namespace_id);
    let segments = loonfs_objectstore::keys::metadata_segment_prefix(&namespace_id);
    let operations = recording.take();
    // The WAL probe finds nothing, and the manifest check after it finds the
    // fold's manifest, so the read runs discovery: a boundary read, a
    // listing, the manifest load, a conditional boundary read, the WAL probe
    // above the manifest, and the check of that manifest. The read then
    // loads the segments.
    assert_matches!(
        operations.as_slice(),
        [
            RecordedOperation::Get { key: probe, range: None, result_bytes: 0 },
            RecordedOperation::Head { key: check },
            RecordedOperation::GetWithMetadata { key: discovery_boundary, .. },
            RecordedOperation::List { prefix: listing },
            RecordedOperation::Get { key: manifest, range: None, .. },
            RecordedOperation::GetWithMetadata { key: discovered_boundary, .. },
            RecordedOperation::Get { key: discovered_probe, range: None, result_bytes: 0 },
            RecordedOperation::Head { key: discovered_check },
            RecordedOperation::GetWithMetadata { key: checked_boundary, .. },
            loads @ ..,
        ] if *probe == unread_key
            && check.starts_with(&manifests)
            && *discovery_boundary == boundary
            && *listing == manifests
            && manifest == check
            && *discovered_boundary == boundary
            && *discovered_probe == next_key
            && discovered_check.starts_with(&manifests)
            && *checked_boundary == boundary
            && !loads.is_empty()
            && loads.iter().all(|load| load.key().starts_with(&segments)),
        "{operations:?}"
    );
    writer.shutdown().await.expect("writer shutdown");
}

/// Checks that a manifest check after a slow WAL probe records the time of
/// its own HEAD request, so the next manifest check waits a whole interval
/// from that request.
///
/// The namespace doesn't change. A strong read's WAL probe is parked while
/// the clock passes the interval, so the manifest check runs after the
/// probe's response. A second strong read right after the first sends only
/// its WAL probe, because the first read's manifest check is younger than
/// the interval.
#[tokio::test]
async fn a_manifest_check_after_a_slow_wal_probe_waits_an_interval_from_its_own_request() {
    let namespace_id = namespace_id("slow-probe-check");
    let blocking = Arc::new(BlockingStore::new(
        MemoryStore::new(ChecksumAlgorithm::Crc64nvme),
        KeyPredicate::prefix(wal_prefix(&namespace_id)),
        OperationSelector::Get,
    ));
    let store: SharedObjectStore = blocking.clone();
    // Records the reader's requests only.
    let recording = Arc::new(RecordingStore::new(blocking.clone(), KeyPredicate::any()));
    let writer = writer(store, "slow-probe-check").await;
    writer
        .create_namespace(&namespace_id)
        .await
        .expect("namespace");
    writer
        .open_namespace(&namespace_id)
        .await
        .expect("open namespace")
        .put_file("/file.txt", b"file")
        .await
        .expect("commit file");
    writer.drain().await.expect("drain");
    let clock = Arc::new(ManualClock::new(1_000_000));
    let reader = LoonFs::builder_with_store(recording.clone(), loonfs::Context::Service)
        .read_only()
        .monotonic_timer(clock.clone())
        .config(loonfs::RuntimeConfig {
            manifest_revalidation_interval_ms: INTERVAL_MS,
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("reader")
        .namespace(&namespace_id);
    reader.stat("/file.txt").await.expect("cache a view");
    let strong = reader.strong();
    let wal = wal_prefix(&namespace_id);
    let manifests = metadata_manifest_prefix(&namespace_id);
    let boundary = loonfs_objectstore::keys::boundary(&namespace_id);

    recording.reset();
    blocking.block_next();
    let (first, ()) = futures::join!(strong.stat("/file.txt"), async {
        blocking.wait_until_blocked().await;
        clock.advance_ms(INTERVAL_MS + 1);
        blocking.release();
    });
    first.expect("the first strong read");
    let operations = recording.take();
    assert_matches!(
        operations.as_slice(),
        [
            RecordedOperation::Get { key: probe, range: None, result_bytes: 0 },
            RecordedOperation::Head { key: check },
            RecordedOperation::GetWithMetadata { key: checked_boundary, .. },
        ] if probe.starts_with(&wal)
            && check.starts_with(&manifests)
            && *checked_boundary == boundary,
        "{operations:?}"
    );

    strong
        .stat("/file.txt")
        .await
        .expect("the second strong read");
    let operations = recording.take();
    assert_matches!(
        operations.as_slice(),
        [RecordedOperation::Get { key: probe, range: None, result_bytes: 0 }]
            if probe.starts_with(&wal),
        "{operations:?}"
    );
    writer.shutdown().await.expect("writer shutdown");
}
