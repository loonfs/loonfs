//! An extension's entry across the core publications: every publication
//! copies it, a namespace tombstone empties its runs, and an extension's
//! install sends one HEAD for each segment that it adds and is refused, with
//! nothing published, when its starting entry was replaced or a new segment
//! fails a check.

use super::*;
use crate::compaction::InstallRefusal;
use crate::manifest::{ExtensionBasis, ExtensionBuild};
use crate::namespace::control::LoadedManifest;
use crate::test_support::{writer_at, NamespaceFixture};
use crate::DeleteNamespaceOptions;
use loonfs_objectstore::keys::{extension_segment_object_key, extension_segment_prefix};
use loonfs_test_support::clock::ManualClock;
use loonfs_test_support::stores::{MetadataMapStore, StoreCounts};
use loonfs_types::format::manifest::{ExtensionEntry, ExtensionRunRef, ExtensionSegmentRef};
use loonfs_types::format::segment_blocks::BlockHandle;
use loonfs_types::{ExtensionName, IndexSegmentId};

fn grep() -> ExtensionName {
    ExtensionName::parse("grep").expect("extension name")
}

/// Returns a descriptor of a segment that `namespace_id` owns, whose ID
/// `number` determines, so two stores that publish the same entry write the
/// same bytes. Core never reads an extension segment's rows, so the object
/// that [`write_extension_segment`] writes contains only `number`, and the
/// descriptor records that object's checksum in the local store's
/// algorithm.
pub(crate) fn extension_segment(namespace_id: &NamespaceId, number: u64) -> ExtensionSegmentRef {
    ExtensionSegmentRef {
        owner_namespace_id: namespace_id.clone(),
        segment_id: IndexSegmentId::parse(format!("idx_{number:026}")).expect("index segment id"),
        checksum: loonfs_types::Checksum::compute(
            loonfs_types::ChecksumAlgorithm::Crc64nvme,
            &segment_bytes(number),
        ),
        encoding: loonfs_types::format::manifest::EXTENSION_SEGMENT_ENCODING,
        row_count: 1,
        min_row_key: "text-a".to_owned(),
        max_row_key: "text-a".to_owned(),
        index_block: BlockHandle {
            offset: 10,
            stored_bytes: 10,
            decoded_bytes: 10,
            crc32c: 0,
        },
        filter_block: BlockHandle {
            offset: 0,
            stored_bytes: 10,
            decoded_bytes: 10,
            crc32c: 0,
        },
        filter_inline: None,
    }
}

/// Returns the bytes of the object of [`extension_segment`] `number`.
fn segment_bytes(number: u64) -> Bytes {
    Bytes::copy_from_slice(&number.to_be_bytes())
}

/// Writes the object of [`extension_segment`] `number` of `namespace_id`,
/// and returns the segment's descriptor.
pub(crate) async fn write_extension_segment(
    store: &impl ObjectStore,
    namespace_id: &NamespaceId,
    number: u64,
) -> ExtensionSegmentRef {
    let segment = extension_segment(namespace_id, number);
    store
        .put_if_absent(
            &extension_segment_object_key(&grep(), &segment),
            segment_bytes(number),
        )
        .await
        .expect("write the extension segment");
    segment
}

/// Returns run `run_no` at level 0 with `segments`.
pub(crate) fn extension_run(run_no: RunNo, segments: Vec<ExtensionSegmentRef>) -> ExtensionRunRef {
    ExtensionRunRef {
        run_no,
        level: 0,
        segments,
    }
}

/// Publishes an entry with `status` as its own member and one new run, whose
/// segment it writes, over the current manifest, and returns the entry that
/// the manifest lists.
pub(super) async fn publish_entry<S: ObjectStore + Clone>(
    fixture: &NamespaceFixture<S>,
    status: &str,
) -> ExtensionEntry {
    let basis = fixture
        .engine()
        .load_extension_basis()
        .await
        .expect("basis");
    let entry = entry_after(&basis, status);
    let number = u64::try_from(entry.runs.len() - 1).expect("a run count fits u64");
    write_extension_segment(
        &fixture.namespace().store,
        fixture.namespace().namespace_id(),
        number,
    )
    .await;
    let published = fixture
        .session()
        .await
        .install(crate::Build::Extension(ExtensionBuild::new(
            &basis,
            grep(),
            entry,
        )))
        .await
        .expect("install");
    let crate::InstallTurnOutcome::Published {
        manifest: published,
        ..
    } = published.value
    else {
        panic!("no other publication races this one");
    };
    published
        .manifest()
        .payload()
        .extensions
        .get(&grep())
        .cloned()
        .expect("the entry")
}

/// Returns the entry of `basis` with `status` as its own member and one more
/// run, whose number and segment ID are the basis entry's count of runs.
fn entry_after(basis: &ExtensionBasis, status: &str) -> ExtensionEntry {
    let mut runs = basis
        .find_entry(&grep())
        .map(|entry| entry.runs.clone())
        .unwrap_or_default();
    let number = runs.len() as u64;
    let segment = extension_segment(&basis.manifest().namespace_id, number);
    runs.push(extension_run(RunNo(number), vec![segment]));
    let state = serde_json::json!({ "status": status })
        .as_object()
        .cloned()
        .expect("an object");
    ExtensionEntry::new(1, runs, state)
}

async fn current_manifest(store: &LocalFsStore, namespace_id: &NamespaceId) -> LoadedManifest {
    crate::test_support::namespace_store(store, namespace_id)
        .load_current_manifest()
        .await
        .expect("current manifest")
}

async fn current_entry(store: &LocalFsStore, namespace_id: &NamespaceId) -> ExtensionEntry {
    current_manifest(store, namespace_id)
        .await
        .payload()
        .extensions[&grep()]
        .clone()
}

/// Checks that a fold, a compaction, a retention advance, a retention window
/// change, and another writer's claim each copy the entry, and that the
/// tombstone copies it with its runs emptied.
#[tokio::test]
async fn every_publication_copies_the_entry_and_a_tombstone_empties_its_runs() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("extension-copies").expect("namespace");
    // One writer session publishes everything before the other writer's
    // claim, on a wall clock that the test moves past the grace window
    // before the retention advance.
    let clock = Arc::new(loonfs_test_support::clock::ManualClock::new(
        test_context().now_ms,
    ));
    let fixture = NamespaceFixture::writer(
        crate::test_support::namespace_store_with_wall_clock(&store, &namespace_id, clock.clone()),
        test_context().writer_id,
    );
    fixture.create().await.expect("create");
    fixture
        .write_file_bytes("/a", b"a", None)
        .await
        .expect("write");
    let entry = publish_entry(&fixture, "active").await;
    for path in ["/b", "/c", "/d"] {
        fixture
            .write_file_bytes(path, path.as_bytes(), None)
            .await
            .expect("write");
        fixture.session().await.fold().await.expect("fold");
    }
    assert_eq!(
        current_entry(&store, &namespace_id).await,
        entry,
        "the entry after a fold"
    );
    // The compaction plans under a delta run limit of one, so a unit is due,
    // and publishes through the fixture's session.
    let compacted = crate::NamespaceWriterEngine::writer(
        crate::NamespaceStore {
            run_policy: crate::test_support::one_delta_run_policy(),
            ..fixture.namespace().clone()
        },
        fixture.writer_id().clone(),
    )
    .compact_in_session(&mut *fixture.session().await)
    .await
    .expect("compact");
    assert!(matches!(compacted, CompactionUnitOutcome::Published { .. }));
    assert_eq!(
        current_entry(&store, &namespace_id).await,
        entry,
        "the entry after a compaction"
    );
    clock.advance_ms(crate::limits::GC_GRACE_WINDOW_MS);
    fixture
        .advance_retention_floor(RetentionTarget::Head)
        .await
        .expect("advance");
    assert_eq!(
        current_entry(&store, &namespace_id).await,
        entry,
        "the entry after a retention advance"
    );
    fixture
        .session()
        .await
        .set_retention_window(
            loonfs_types::RetentionWindow::new(2 * crate::limits::GC_GRACE_WINDOW_MS).ok(),
        )
        .await
        .expect("window");
    assert_eq!(
        current_entry(&store, &namespace_id).await,
        entry,
        "the entry after a retention window change"
    );
    let other = NamespaceFixture::new(&store, &namespace_id, &writer_at("other-writer", 0));
    other
        .write_file_bytes("/e", b"e", None)
        .await
        .expect("another writer's commit");
    assert_eq!(
        current_entry(&store, &namespace_id).await,
        entry,
        "the entry after another writer's claim"
    );

    other
        .engine()
        .delete_namespace(
            &crate::test_support::administrator(&other.engine()),
            DeleteNamespaceOptions::default(),
        )
        .await
        .expect("delete");
    let tombstone = crate::test_support::namespace_store(&store, &namespace_id)
        .load_current_manifest()
        .await
        .expect("tombstone");
    assert!(tombstone.payload().status.is_deleted());
    let kept = &tombstone.payload().extensions[&grep()];
    assert!(kept.runs.is_empty(), "{kept:?}");
    assert_eq!(kept.version, entry.version);
    assert_eq!(kept.state(), entry.state());
}

/// Folds the namespace's WAL tail through the fixture's writer session.
async fn fold<S: ObjectStore + Clone>(fixture: &NamespaceFixture<S>) {
    let folded = fixture.session().await.fold().await.expect("fold");
    assert_eq!(folded.response.outcome, crate::FoldWalOutcome::Published);
}

/// Checks that an extension's install whose starting entry the session's
/// own later change replaced, such as a disable, is refused with
/// `InputsGone` and publishes nothing, and that the next one builds on the
/// winner.
#[tokio::test]
async fn an_extension_install_whose_entry_the_session_replaced_is_refused() {
    let directory = tempdir().expect("directory");
    let store = LocalFsStore::new(directory.path()).expect("store");
    let namespace_id = NamespaceId::parse("extension-replaced").expect("namespace");
    let fixture = NamespaceFixture::new(&store, &namespace_id, &test_context());
    fixture.create().await.expect("create");
    fixture
        .write_file_bytes("/a", b"a", None)
        .await
        .expect("write");
    fold(&fixture).await;
    let engine = fixture.engine();
    let stale = engine.load_extension_basis().await.expect("basis");
    let won = publish_entry(&fixture, "won").await;
    let winner = current_manifest(&store, &namespace_id).await;
    // The session's position follows its own publication of `won`.
    let lane = {
        let mut session = fixture.session().await;
        session
            .load_position_alone()
            .await
            .expect("the session's position");
        session.publication_lane()
    };

    let namespace = crate::test_support::namespace_store(&store, &namespace_id);
    let lost = namespace
        .install_in_lane(
            &lane,
            crate::Build::Extension(ExtensionBuild::new(
                &stale,
                grep(),
                entry_after(&stale, "lost"),
            )),
        )
        .await
        .expect("install");
    assert_matches!(
        lost.value,
        crate::InstallTurnOutcome::Refused(InstallRefusal::InputsGone)
    );
    assert!(matches!(
        lost.basis,
        crate::publish::UnitBasis::Session { .. }
    ));
    assert_eq!(
        current_manifest(&store, &namespace_id).await.manifest(),
        winner.manifest()
    );

    let next = publish_entry(&fixture, "next").await;
    assert_eq!(next.runs[..1], won.runs);
}

/// Returns grep's entry in `basis` with `status` as its own member and the
/// same runs.
fn same_runs(basis: &ExtensionBasis, status: &str) -> ExtensionEntry {
    let runs = basis
        .find_entry(&grep())
        .map(|entry| entry.runs.clone())
        .unwrap_or_default();
    let state = serde_json::json!({ "status": status })
        .as_object()
        .cloned()
        .expect("an object");
    ExtensionEntry::new(1, runs, state)
}

/// Checks that an install sends one HEAD for each segment that its new entry
/// lists and its starting entry doesn't, so a second run costs one HEAD and
/// not two, and that a change that adds no segment, such as a change of
/// the entry's own members, sends none.
#[tokio::test]
async fn an_install_sends_one_head_for_each_segment_that_it_adds() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("extension-heads").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(extension_segment_prefix(&namespace_id, &grep())),
    ));
    let fixture = NamespaceFixture::new(Arc::clone(&store), &namespace_id, &test_context());
    fixture.create().await.expect("create");
    fixture
        .write_file_bytes("/a", b"a", None)
        .await
        .expect("write");
    for (status, runs) in [("first", 1), ("second", 2)] {
        store.reset();
        let entry = publish_entry(&fixture, status).await;
        assert_eq!(entry.runs.len(), runs);
        assert_eq!(
            store.counts().heads,
            1,
            "the {status} install sends one HEAD, for its new run's segment"
        );
    }

    let basis = fixture
        .engine()
        .load_extension_basis()
        .await
        .expect("basis");
    store.reset();
    let published = fixture
        .session()
        .await
        .install(crate::Build::Extension(ExtensionBuild::new(
            &basis,
            grep(),
            same_runs(&basis, "third"),
        )))
        .await
        .expect("install");
    assert_matches!(published.value, crate::InstallTurnOutcome::Published { .. });
    assert_eq!(
        store.counts(),
        StoreCounts::default(),
        "no new segment, no HEAD"
    );
}

/// Checks that an install whose new entry lists a segment of its starting
/// entry with another checksum sends that segment's HEAD and is refused with
/// the checksum reason, because only a segment with an equal descriptor
/// counts as listed.
#[tokio::test]
async fn an_install_that_changes_a_listed_segments_checksum_is_refused() {
    let directory = tempdir().expect("directory");
    let namespace_id = NamespaceId::parse("extension-changed-checksum").expect("namespace");
    let store = Arc::new(RecordingStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::prefix(extension_segment_prefix(&namespace_id, &grep())),
    ));
    let fixture = NamespaceFixture::new(Arc::clone(&store), &namespace_id, &test_context());
    fixture.create().await.expect("create");
    fixture
        .write_file_bytes("/a", b"a", None)
        .await
        .expect("write");
    publish_entry(&fixture, "first").await;
    let basis = fixture
        .engine()
        .load_extension_basis()
        .await
        .expect("basis");
    let mut changed = same_runs(&basis, "second");
    let segment = &mut changed.runs[0].segments[0];
    segment.checksum = loonfs_types::Checksum::crc64nvme(b"other");
    let object_key = extension_segment_object_key(&grep(), segment);
    store.reset();
    let installed = fixture
        .session()
        .await
        .install(crate::Build::Extension(ExtensionBuild::new(
            &basis,
            grep(),
            changed,
        )))
        .await
        .expect("install");
    assert_matches!(
        installed.value,
        crate::InstallTurnOutcome::Refused(InstallRefusal::OutputChecksumMismatch { object_key: refused })
            if refused == object_key
    );
    assert_eq!(
        store.counts(),
        StoreCounts {
            heads: 1,
            ..StoreCounts::default()
        }
    );
}

/// How the new segment of an install in
/// [`an_install_whose_new_segment_fails_a_check_is_refused_and_puts_nothing`]
/// fails its check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NewSegment {
    Missing,
    OtherChecksum,
    NoTimestamp,
    TooOld,
    OtherOwner,
}

/// Checks that an install whose new segment is missing, has another stored
/// checksum than its descriptor records, has no modification time, is one
/// millisecond past the age bound by the writer's clock, or is another
/// namespace's is refused with the reason, and sends no put. The owner's
/// check sends no request, and the others send the segment's one HEAD.
#[tokio::test]
async fn an_install_whose_new_segment_fails_a_check_is_refused_and_puts_nothing() {
    use crate::limits::{GC_GRACE_WINDOW_MS, MAX_BUILD_OUTPUT_AGE_MS};
    const NOW_MS: u64 = 100 * GC_GRACE_WINDOW_MS;
    const WRITTEN_AT_MS: u64 = NOW_MS - MAX_BUILD_OUTPUT_AGE_MS - 1;
    for case in [
        NewSegment::Missing,
        NewSegment::OtherChecksum,
        NewSegment::NoTimestamp,
        NewSegment::TooOld,
        NewSegment::OtherOwner,
    ] {
        let directory = tempdir().expect("directory");
        let local = LocalFsStore::new(directory.path()).expect("store");
        let namespace_id = NamespaceId::parse("extension-refusals").expect("namespace");
        let seed = NamespaceFixture::new(&local, &namespace_id, &test_context());
        seed.create().await.expect("create");
        seed.write_file_bytes("/a", b"a", None)
            .await
            .expect("write");
        let owner = match case {
            NewSegment::OtherOwner => NamespaceId::parse("extension-other").expect("namespace"),
            _ => namespace_id.clone(),
        };
        let segment = match case {
            NewSegment::Missing => extension_segment(&owner, 0),
            _ => write_extension_segment(&local, &owner, 0).await,
        };
        drop(seed);
        let fixture =
            dated_extension_segments(local, &namespace_id, NOW_MS, move |mut metadata| {
                match case {
                    NewSegment::OtherChecksum => {
                        metadata.checksum = Some(loonfs_types::Checksum::crc64nvme(b"other"));
                    }
                    NewSegment::NoTimestamp => metadata.last_modified_at_ms = None,
                    NewSegment::TooOld => metadata.last_modified_at_ms = Some(WRITTEN_AT_MS),
                    NewSegment::Missing | NewSegment::OtherOwner => {}
                }
                metadata
            });
        let store = Arc::clone(&fixture.namespace().store);
        fixture
            .session()
            .await
            .load_position_alone()
            .await
            .expect("claim the namespace");
        let basis = fixture
            .engine()
            .load_extension_basis()
            .await
            .expect("basis");
        let entry = ExtensionEntry::new(
            1,
            vec![extension_run(RunNo(0), vec![segment.clone()])],
            serde_json::Map::new(),
        );
        store.reset();
        let installed = fixture
            .session()
            .await
            .install(crate::Build::Extension(ExtensionBuild::new(
                &basis,
                grep(),
                entry,
            )))
            .await
            .expect("install");

        let object_key = extension_segment_object_key(&grep(), &segment);
        let expected = match case {
            NewSegment::Missing => InstallRefusal::OutputMissing { object_key },
            NewSegment::OtherChecksum => InstallRefusal::OutputChecksumMismatch { object_key },
            NewSegment::NoTimestamp => InstallRefusal::OutputWithoutTimestamp { object_key },
            NewSegment::TooOld => InstallRefusal::OutputTooOld {
                oldest_written_at_ms: WRITTEN_AT_MS,
                now_ms: NOW_MS,
            },
            NewSegment::OtherOwner => InstallRefusal::OutputOfAnotherNamespace { object_key },
        };
        assert_matches!(
            installed.value,
            crate::InstallTurnOutcome::Refused(refusal) if refusal == expected,
            "{case:?}"
        );
        let heads = usize::from(case != NewSegment::OtherOwner);
        assert_eq!(
            store.counts(),
            StoreCounts {
                heads,
                ..StoreCounts::default()
            },
            "{case:?}: a refused install puts nothing"
        );
    }
}

/// A store over `local` that reports every extension segment of
/// `namespace_id` with the metadata that `dated` returns for its HEAD's
/// metadata, and a fixture of `namespace_id` over it whose wall clock and
/// monotonic timer read `now_ms` and never move, so a test sets a new
/// segment's age by the writer's clock exactly.
fn dated_extension_segments<F>(
    local: LocalFsStore,
    namespace_id: &NamespaceId,
    now_ms: u64,
    dated: F,
) -> NamespaceFixture<Arc<RecordingStore<MetadataMapStore<LocalFsStore>>>>
where
    F: Fn(loonfs_objectstore::ObjectMetadata) -> loonfs_objectstore::ObjectMetadata
        + Send
        + Sync
        + 'static,
{
    let store = Arc::new(RecordingStore::new(
        MetadataMapStore::new(
            local,
            KeyPredicate::prefix(extension_segment_prefix(namespace_id, &grep())),
            dated,
        ),
        KeyPredicate::any(),
    ));
    let clock = Arc::new(ManualClock::new(now_ms));
    NamespaceFixture::writer(
        crate::NamespaceStore {
            timer: clock.clone(),
            ..crate::test_support::namespace_store_with_wall_clock(store, namespace_id, clock)
        },
        writer_at("test-writer", now_ms).writer_id,
    )
}
