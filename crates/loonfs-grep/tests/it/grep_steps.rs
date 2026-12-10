//! A run of steps that a host drives with `GrepSteps::step`: the
//! reorganizations that it runs while builds are due, and the index reads
//! of its build steps while a writer keeps committing.

use crate::common::{control, share_writer, writable_namespace, GrepHost};
use loonfs::publish::{CommitIntent, FilesystemOperation};
use loonfs::{
    CommitId, DestinationBehavior, InlineContentPolicy, LoonFs, Namespace, PutFileOptions,
    SharedObjectStore, Writable,
};
use loonfs_grep::entry::{grep_extension_name, GrepIndexStatus};
use loonfs_grep::{
    GramIndexBuildPolicy, GrepBuildOutcome, GrepEnableOutcome, GrepProgress, GrepReorganizeOutcome,
    GrepSteps,
};
use loonfs_objectstore::keys::extension_segment_prefix;
use loonfs_objectstore::local_fs_store::LocalFsStore;
use loonfs_test_support::ids::{namespace_id, nonzero_usize};
use loonfs_test_support::stores::{KeyPredicate, RecordingStore};
use loonfs_types::{AbsolutePath, NamespaceId};
use std::assert_matches;
use std::collections::BTreeSet;
use std::sync::Arc;
use tempfile::TempDir;

/// Creates `namespace_id` through a writer that uploads every file to a
/// content object, which becomes the shared writer of `store`, and returns
/// the namespace.
async fn uploading_namespace(
    store: &SharedObjectStore,
    namespace_id: &NamespaceId,
) -> Namespace<Writable> {
    let writer = LoonFs::builder_with_store(store.clone(), loonfs::Context::Service)
        .writer_id(loonfs_test_support::ids::writer_id("grep-uploading-writer"))
        .config(loonfs::RuntimeConfig {
            min_publish_interval_ms: 0,
            inline_content: InlineContentPolicy {
                inline_content_threshold_bytes: 0,
                ..InlineContentPolicy::default()
            },
            ..loonfs::RuntimeConfig::default()
        })
        .build()
        .await
        .expect("build the uploading writer")
        .with_actor(loonfs_test_support::test_actor());
    share_writer(store, &writer);
    writer
        .create_namespace(namespace_id)
        .await
        .expect("create namespace");
    writer
        .open_namespace(namespace_id)
        .await
        .expect("open namespace")
}

/// The level of a base run in grep's entry.
const BASE_LEVEL: u32 = 1;

/// A namespace with a grep host whose store records the reads of the
/// namespace's grep segments.
struct StepsFixture {
    _directory: TempDir,
    segment_reads: Arc<RecordingStore<LocalFsStore>>,
    store: SharedObjectStore,
    host: GrepHost,
    namespace_id: NamespaceId,
    namespace: Namespace<Writable>,
}

impl StepsFixture {
    async fn new(name: &str) -> Self {
        Self::build(name, false).await
    }

    /// Returns a fixture whose writer uploads every file to a content object,
    /// so that a copy of a file keeps the file's content value.
    async fn uploading(name: &str) -> Self {
        Self::build(name, true).await
    }

    async fn build(name: &str, uploads: bool) -> Self {
        let directory = tempfile::tempdir().expect("tempdir");
        let namespace_id = namespace_id(name);
        let segment_reads = Arc::new(RecordingStore::new(
            LocalFsStore::new(directory.path()).expect("store"),
            KeyPredicate::prefix(extension_segment_prefix(
                &namespace_id,
                &grep_extension_name(),
            )),
        ));
        let store: SharedObjectStore = segment_reads.clone();
        let namespace = if uploads {
            uploading_namespace(&store, &namespace_id).await
        } else {
            writable_namespace(&store, &namespace_id).await.1
        };
        let host = GrepHost::new(&store).await;
        Self {
            _directory: directory,
            segment_reads,
            store,
            host,
            namespace_id,
            namespace,
        }
    }

    /// Writes `count` files under `/{directory}/` in one commit, each with
    /// about 300 bytes of words of its own, so that each build step's run
    /// has a filter block that isn't inline in its descriptor.
    async fn commit_files(&self, directory: usize, count: usize) {
        let mut operations = Vec::with_capacity(count);
        let mut prepared = Vec::with_capacity(count);
        for index in 0..count {
            let path = format!("/dir-{directory:03}/file-{index:03}.txt");
            let content = self
                .namespace
                .prepare_content(words(directory * count + index).as_bytes())
                .await
                .expect("prepare the content");
            operations.push(FilesystemOperation::PutFile {
                path: AbsolutePath::parse(path).expect("path"),
                content: loonfs_types::FileContent::Ref(content.content_ref().clone()),
                behavior: DestinationBehavior::NoReplace,
                expected_inode_id: None,
                expected_revision_no: None,
            });
            prepared.push(content);
        }
        self.namespace
            .commit_prepared(
                CommitIntent {
                    commit_id: CommitId::generate(),
                    actor_id: loonfs_test_support::test_actor(),
                    subject: None,
                    message: None,
                    operations,
                    preconditions: Vec::new(),
                },
                prepared,
            )
            .await
            .expect("commit the files");
    }

    /// Copies the `count` files under `/dir-000/` to `/copy-{copy}/` in one
    /// commit. A copy keeps its source's content value when the source is in
    /// a content object, as in an [`Self::uploading`] fixture.
    async fn copy_files(&self, copy: usize, count: usize) {
        let mut operations = vec![FilesystemOperation::CreateDirectory {
            path: AbsolutePath::parse(format!("/copy-{copy}")).expect("path"),
            parents: false,
        }];
        operations.extend((0..count).map(|index| FilesystemOperation::CopyPath {
            source_path:
                AbsolutePath::parse(format!("/dir-000/file-{index:03}.txt")).expect("path"),
            destination_path:
                AbsolutePath::parse(format!("/copy-{copy}/file-{index:03}.txt")).expect("path"),
            precondition: Default::default(),
        }));
        self.namespace
            .commit(CommitIntent {
                commit_id: CommitId::generate(),
                actor_id: loonfs_test_support::test_actor(),
                subject: None,
                message: None,
                operations,
                preconditions: Vec::new(),
            })
            .await
            .expect("commit the copies");
    }

    /// Returns the published entry's status and its number of runs, without
    /// the output run of a reorganization in progress.
    async fn published(&self) -> (GrepIndexStatus, usize) {
        let entry = control::grep_entry(&self.store, &self.namespace_id)
            .await
            .expect("grep's entry");
        let output = entry
            .reorganization()
            .map(|reorganize| reorganize.output_run_no);
        let runs = entry
            .runs()
            .iter()
            .filter(|run| Some(run.run_no) != output)
            .count();
        (entry.status().clone(), runs)
    }
}

/// Returns about 300 bytes of lowercase words that depend on `seed`.
fn words(seed: usize) -> String {
    // Setting the low bit keeps the state nonzero, because xorshift never
    // leaves a zero state.
    let mut state = u64::try_from(seed)
        .expect("a seed fits u64")
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        | 1;
    let mut text = String::new();
    while text.len() < 300 {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        for letter in 0..3 + state % 6 {
            text.push(char::from(
                b'a' + u8::try_from((state >> (letter * 5)) % 26).expect("a letter"),
            ));
        }
        text.push(' ');
    }
    text
}

/// Checks that a run of steps runs a reorganize step as soon as the entry is
/// at its run limit, while the backfill still has files to index, so the
/// entry never lists more runs than the policy's limit.
#[tokio::test]
async fn a_run_of_steps_reorganizes_at_the_run_limit_while_builds_are_due() {
    let fixture = StepsFixture::new("run-limit").await;
    fixture.commit_files(0, 8).await;
    assert_matches!(
        fixture.host.enable_of(&fixture.namespace_id).await,
        Ok(GrepEnableOutcome::Enabled { .. })
    );
    let policy = GramIndexBuildPolicy {
        max_files_per_step: nonzero_usize(1),
        max_runs: nonzero_usize(2),
        ..GramIndexBuildPolicy::default()
    };
    let mut steps = fixture.host.steps_of(&fixture.namespace_id, 0).await;
    let mut reorganized_while_backfilling = 0;
    for _ in 0..64 {
        let (before, _) = fixture.published().await;
        match steps.step(policy).await.expect("step") {
            GrepProgress::Built(GrepBuildOutcome::Indexed { .. }) => {}
            GrepProgress::Built(GrepBuildOutcome::UpToDate { .. }) => break,
            GrepProgress::Reorganized(GrepReorganizeOutcome::UnitWritten { .. }) => {
                if matches!(before, GrepIndexStatus::Backfilling { .. }) {
                    reorganized_while_backfilling += 1;
                }
            }
            other => panic!("unexpected step outcome {other:?}"),
        }
        let (_, runs) = fixture.published().await;
        assert!(runs <= 2, "{runs} runs");
    }
    assert!(
        reorganized_while_backfilling >= 3,
        "{reorganized_while_backfilling} reorganizations of eight runs at a limit of two"
    );
    assert_matches!(
        fixture.published().await,
        (GrepIndexStatus::Active { .. }, 1)
    );
}

/// Checks that a build step's reads of the index's segments stay bounded
/// while a writer keeps committing. The run of steps reorganizes the entry's
/// runs when a window is due, and a build step reads each of the entry's
/// segments about once, so the reads don't grow with the runs that the
/// build steps wrote.
#[tokio::test]
async fn build_step_index_reads_stay_bounded_while_a_writer_keeps_committing() {
    const ROUNDS: usize = 32;
    const FILES: usize = 32;
    let fixture = StepsFixture::new("bounded-step-reads").await;
    fixture
        .host
        .enable_grep_index(&fixture.namespace_id)
        .await
        .expect("enable grep");
    let policy = GramIndexBuildPolicy {
        max_files_per_step: nonzero_usize(FILES),
        max_runs: nonzero_usize(4),
        ..GramIndexBuildPolicy::default()
    };
    let mut steps = fixture.host.steps_of(&fixture.namespace_id, 0).await;
    let mut builds = 0;
    let mut most_reads = 0;
    for round in 0..ROUNDS {
        fixture.commit_files(round, FILES).await;
        for _ in 0..16 {
            fixture.segment_reads.reset();
            match steps.step(policy).await.expect("step") {
                GrepProgress::Built(GrepBuildOutcome::Indexed { .. }) => {
                    builds += 1;
                    most_reads = most_reads.max(fixture.segment_reads.take_gets().len());
                }
                GrepProgress::Built(GrepBuildOutcome::UpToDate { .. }) => break,
                GrepProgress::Reorganized(GrepReorganizeOutcome::UnitWritten { .. }) => {}
                other => panic!("unexpected step outcome {other:?}"),
            }
        }
    }
    assert_eq!(builds, ROUNDS, "one build step for each commit");
    // A build step here reads at most 10 segment objects. A loop of build
    // steps without reorganize steps would read one more each round, and 31
    // in the last round.
    assert!(
        most_reads <= 16,
        "a build step read {most_reads} segment objects"
    );
}

/// Checks that a worker's build steps read index segments through one cache
/// of the worker's. Two build steps that look up the same content values in
/// the same runs read each `texts` block of those runs from the store once.
#[tokio::test]
async fn two_build_steps_over_the_same_runs_read_each_texts_block_once() {
    let fixture = StepsFixture::uploading("worker-block-cache").await;
    fixture.commit_files(0, 64).await;
    fixture
        .host
        .enable_grep_index(&fixture.namespace_id)
        .await
        .expect("enable grep");
    let backfilled: BTreeSet<String> = control::grep_entry(&fixture.store, &fixture.namespace_id)
        .await
        .expect("grep's entry")
        .segments()
        .map(|segment| {
            loonfs_objectstore::keys::extension_segment(
                &fixture.namespace_id,
                &grep_extension_name(),
                &segment.segment_id,
            )
        })
        .collect();
    let mut steps = fixture.host.steps_of(&fixture.namespace_id, 0).await;
    let mut backfill_gets = Vec::new();
    // Each commit copies the backfilled files, so each build step looks up
    // every backfilled value in the backfill's runs.
    for copy in 1..=2 {
        fixture.copy_files(copy, 64).await;
        fixture.segment_reads.reset();
        assert_matches!(
            steps.build_step(GramIndexBuildPolicy::default()).await,
            Ok(GrepBuildOutcome::Indexed {
                indexed_revisions: 0,
                skipped_revisions: 64,
                ..
            })
        );
        let gets = fixture.segment_reads.take_gets();
        backfill_gets.push(
            gets.into_iter()
                .filter(|(key, _)| backfilled.contains(key))
                .collect::<Vec<_>>(),
        );
    }
    assert!(
        !backfill_gets[0].is_empty(),
        "the first build step reads the backfill's `texts` blocks"
    );
    assert_eq!(
        backfill_gets[1],
        Vec::new(),
        "the second build step reads the same blocks from the worker's cache"
    );
}

/// Checks that small build steps beside a large run leave the large run
/// alone. A run of steps under the default policy reorganizes the small runs
/// among themselves, so the large run's segments stay the same after 72
/// builds, and the entry never lists more than `max_runs` runs.
#[tokio::test]
async fn small_builds_beside_a_large_run_leave_the_large_run_alone() {
    let fixture = StepsFixture::new("large-run").await;
    // The backfill indexes the 256 files in one step, which writes one run.
    fixture.commit_files(0, 256).await;
    fixture
        .host
        .enable_grep_index(&fixture.namespace_id)
        .await
        .expect("enable grep");
    let mut steps = fixture.host.steps_of(&fixture.namespace_id, 0).await;
    steps_until_up_to_date(&fixture, &mut steps, GramIndexBuildPolicy::default()).await;
    let large = control::grep_entry(&fixture.store, &fixture.namespace_id)
        .await
        .expect("grep's entry")
        .runs()
        .to_vec();
    assert_matches!(&large[..], [_]);

    for round in 0..72 {
        fixture
            .namespace
            .put_file(
                &format!("/small-{round:03}.txt"),
                format!("small {round}\n").as_bytes(),
            )
            .await
            .expect("write a small file");
        steps_until_up_to_date(&fixture, &mut steps, GramIndexBuildPolicy::default()).await;
    }
    let entry = control::grep_entry(&fixture.store, &fixture.namespace_id)
        .await
        .expect("grep's entry");
    assert!(
        entry.runs().contains(&large[0]),
        "the large run is the same run"
    );
}

/// Checks that a reorganization still prunes while a writer keeps rewriting
/// a namespace's files. The rewrites add runs, and the runs grow until a
/// window includes the largest run, which writes a new base-level run.
#[tokio::test]
async fn rewrites_of_the_same_files_lead_to_a_pruning_reorganization() {
    const FILES: usize = 16;
    let fixture = StepsFixture::new("rewrites").await;
    fixture.commit_files(0, FILES).await;
    fixture
        .host
        .enable_grep_index(&fixture.namespace_id)
        .await
        .expect("enable grep");
    let mut steps = fixture.host.steps_of(&fixture.namespace_id, 0).await;
    let policy = GramIndexBuildPolicy::default();
    steps_until_up_to_date(&fixture, &mut steps, policy).await;
    let first_runs = control::grep_entry(&fixture.store, &fixture.namespace_id)
        .await
        .expect("grep's entry")
        .runs()
        .iter()
        .map(|run| run.run_no)
        .collect::<BTreeSet<_>>();
    // Each round rewrites a quarter of the files.
    for round in 1..=16 {
        for index in (round % 4..FILES).step_by(4) {
            fixture
                .namespace
                .put_file_with_options(
                    &format!("/dir-000/file-{index:03}.txt"),
                    words(round * FILES + index).as_bytes(),
                    &PutFileOptions {
                        behavior: DestinationBehavior::Replace,
                        ..Default::default()
                    },
                )
                .await
                .expect("rewrite a file");
        }
        steps_until_up_to_date(&fixture, &mut steps, policy).await;
    }
    let entry = control::grep_entry(&fixture.store, &fixture.namespace_id)
        .await
        .expect("grep's entry");
    assert!(
        entry
            .runs()
            .iter()
            .any(|run| run.level == BASE_LEVEL && !first_runs.contains(&run.run_no)),
        "a reorganization that includes the largest run wrote a base-level run: {:?}",
        entry
            .runs()
            .iter()
            .map(|run| (run.run_no, run.level))
            .collect::<Vec<_>>()
    );
}

/// Runs steps under `policy` until a build step finds the index up to date,
/// and checks after each step that the entry lists at most `max_runs` runs.
async fn steps_until_up_to_date(
    fixture: &StepsFixture,
    steps: &mut GrepSteps<'_, SharedObjectStore>,
    policy: GramIndexBuildPolicy,
) {
    for _ in 0..64 {
        let progress = steps.step(policy).await.expect("step");
        let (_, runs) = fixture.published().await;
        assert!(runs <= policy.max_runs.get(), "{runs} runs");
        if matches!(
            progress,
            GrepProgress::Built(GrepBuildOutcome::UpToDate { .. })
        ) {
            return;
        }
    }
    panic!("the steps should bring the index up to date");
}
