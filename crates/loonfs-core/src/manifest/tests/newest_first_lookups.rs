//! Point lookups that walk a manifest's runs newest first, checked against
//! the combination of every run, and the segment reads those lookups cost.

use super::*;
use crate::metadata::{
    AccessRevisionRecord, AttributesRevisionRecord, MetadataView, RevisionRecord,
};
use crate::segment::block_memo::SessionBlockMemo;
use crate::segment::index_block_load::load_segment_filter;
use loonfs_test_support::stores::ConcurrencyWatchStore;
use loonfs_types::format::segment_blocks::key_range_may_intersect;
use loonfs_types::format::wal::WalDelta;
use loonfs_types::{
    AccessGrants, AccessRevisionNo, AccessRight, AttributeKey, AttributeValue, Attributes,
    AttributesRevisionNo, PrincipalId,
};
use tempfile::TempDir;

/// Files that only the base run binds, so that a newer run's filter can
/// admit one of them by a false positive.
const FILLERS: usize = 512;

/// A namespace whose manifest has a base run and two delta runs, built by
/// ordinary commits, folds, and compactions.
///
/// - `base-only.txt` has its newest revision, attributes, and access row in
///   the base, `middle.txt` in the middle delta, and `newest.txt` in the
///   newest delta.
/// - `removed.txt` is bound in the base and unbound in the middle delta,
///   which also records its tombstone.
/// - `reused.txt` is bound in the base, unbound in the middle delta, and
///   bound to a new inode in the newest delta.
/// - `/trash/inner.txt` has its only revision in the base, and the newest
///   delta records a tombstone for `/trash`.
struct ManyRunFixture {
    _directory: TempDir,
    /// Counts the segment GETs that the lookups send.
    store: ConcurrencyWatchStore<LocalFsStore>,
    namespace_id: NamespaceId,
    /// The head of the base run and of each delta run, oldest first.
    run_heads: Vec<CommitSeq>,
    docs: InodeId,
    /// Every name ever bound under `/docs`, and one that never was.
    names: Vec<NameKey>,
    /// Every inode the fixture created.
    inodes: Vec<InodeId>,
    /// The filler files, which only the base run lists.
    fillers: Vec<(NameKey, InodeId)>,
}

impl ManyRunFixture {
    fn head(&self) -> CommitSeq {
        *self.run_heads.last().expect("the fixture folds three runs")
    }

    /// The current manifest's segments, and the combination of every row they
    /// list.
    async fn load<'a>(
        &'a self,
        cache: Option<&'a MetadataSegmentCache>,
    ) -> (
        scan::VerifiedMetadataSegments<'a, ConcurrencyWatchStore<LocalFsStore>>,
        MetadataState,
    ) {
        let manifest_no = current_manifest_number(&self.store, &self.namespace_id).await;
        let verified = load_manifest_segments_for_inspection(
            &self.store,
            cache,
            &self.namespace_id,
            &manifest_no,
        )
        .await
        .expect("load the manifest's segments");
        let combined =
            load_manifest_state_for_inspection(&self.store, &self.namespace_id, manifest_no)
                .await
                .expect("combine every run")
                .metadata_state;
        (verified, combined)
    }
}

async fn head_seq<S: ObjectStore + ?Sized>(store: &S, namespace_id: &NamespaceId) -> CommitSeq {
    crate::test_support::namespace_store(store, namespace_id)
        .load_read_state()
        .await
        .expect("read the head")
        .seq
}

/// The inode at each of `paths` at the head.
async fn inodes_at<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    paths: &[String],
) -> Vec<InodeId> {
    let (head, state) = load_manifest_projection_metadata_state(store, namespace_id)
        .await
        .expect("project the head");
    paths
        .iter()
        .map(|path| {
            state
                .resolve_visible_path(&AbsolutePath::parse(path).expect("path"), head.seq)
                .expect("a visible path")
                .inode_id
        })
        .collect()
}

/// Commits attribute and access revision `revision` for each of `inodes`.
async fn append_whole_state_revisions<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
    inodes: &[InodeId],
    revision: u64,
) {
    let owner = Attributes::new(BTreeMap::from([(
        AttributeKey::parse("owner").expect("attribute key"),
        AttributeValue::parse(format!("revision-{revision}")).expect("attribute value"),
    )]))
    .expect("attribute map");
    let grants = AccessGrants::new(BTreeMap::from([(
        PrincipalId::parse(format!("prn_{revision}")).expect("principal id"),
        AccessRight::Read.into(),
    )]))
    .expect("access grants");
    let mut deltas = Vec::new();
    for inode_id in inodes {
        deltas.push(WalDelta::AppendAttributesRevision {
            inode_id: *inode_id,
            attributes_revision_no: AttributesRevisionNo(revision),
            attributes: owner.clone(),
        });
        deltas.push(WalDelta::AppendAccessRevision {
            inode_id: *inode_id,
            access_revision_no: AccessRevisionNo(revision),
            boundary: false,
            grants: grants.clone(),
        });
    }
    crate::test_support::namespace_store(store, namespace_id)
        .append_wal_commit(deltas, Vec::new())
        .await
        .expect("commit attribute and access revisions");
}

fn docs_paths(names: &[&str]) -> Vec<String> {
    names
        .iter()
        .map(|name| format!("/docs/{name}.txt"))
        .collect()
}

fn docs_names(paths: &[String]) -> impl Iterator<Item = NameKey> + '_ {
    paths.iter().filter_map(|path| {
        let name = path.strip_prefix("/docs/")?;
        Some(NameKey::parse(name).expect("name key"))
    })
}

async fn many_run_fixture() -> ManyRunFixture {
    let directory = tempdir().expect("tempdir");
    let store = ConcurrencyWatchStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
    );
    let namespace_id = NamespaceId::parse("newest-first").expect("namespace id");
    let context = test_context();
    bootstrap_namespace(&store, &namespace_id, &context)
        .await
        .expect("bootstrap");

    let mut base_paths = docs_paths(&["base-only", "middle", "newest", "removed", "reused"]);
    base_paths.extend((0..FILLERS).map(|index| format!("/docs/fill-{index:04}.txt")));
    base_paths.extend([
        "/trash/inner.txt".to_owned(),
        "/docs".to_owned(),
        "/trash".to_owned(),
    ]);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .write_files_bytes(&base_paths[..base_paths.len() - 2], b"base\n")
        .await
        .expect("write the base files");
    let mut inodes = inodes_at(&store, &namespace_id, &base_paths).await;
    append_whole_state_revisions(&store, &namespace_id, &inodes[..3], 1).await;
    snapshot_then_compact(
        &store,
        &namespace_id,
        &context,
        MetadataRunPolicy::default(),
    )
    .await;
    let mut run_heads = vec![head_seq(&store, &namespace_id).await];

    let middle_paths = docs_paths(&["middle", "newest", "aaa-middle", "zzz-middle"]);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .write_files_bytes(&middle_paths, b"middle\n")
        .await
        .expect("write the middle files");
    for path in docs_paths(&["removed", "reused"]) {
        crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
            .delete_path(&path, None)
            .await
            .expect("delete a base file");
    }
    append_whole_state_revisions(&store, &namespace_id, &inodes[1..3], 2).await;
    create_snapshot(&crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &context,
    ))
    .await
    .expect("fold the middle delta run");
    run_heads.push(head_seq(&store, &namespace_id).await);

    let newest_paths = docs_paths(&["newest", "reused", "aaa-newest", "zzz-newest"]);
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .write_files_bytes(&newest_paths, b"newest\n")
        .await
        .expect("write the newest files");
    crate::test_support::NamespaceFixture::new(&store, &namespace_id, &context)
        .delete_path("/trash", None)
        .await
        .expect("delete the trash directory");
    append_whole_state_revisions(&store, &namespace_id, &inodes[2..3], 3).await;
    create_snapshot(&crate::test_support::NamespaceFixture::new(
        &store,
        &namespace_id,
        &context,
    ))
    .await
    .expect("fold the newest delta run");
    run_heads.push(head_seq(&store, &namespace_id).await);

    let docs = inodes[base_paths.len() - 2];
    let fillers = docs_names(&base_paths[5..5 + FILLERS])
        .zip(inodes[5..5 + FILLERS].iter().copied())
        .collect();
    let later_paths = docs_paths(&[
        "reused",
        "aaa-middle",
        "zzz-middle",
        "aaa-newest",
        "zzz-newest",
    ]);
    inodes.extend(inodes_at(&store, &namespace_id, &later_paths).await);
    let mut names: Vec<NameKey> = docs_names(&base_paths)
        .chain(docs_names(&later_paths))
        .chain([NameKey::parse("never.txt").expect("name key")])
        .collect();
    names.sort();
    names.dedup();
    ManyRunFixture {
        _directory: directory,
        store,
        namespace_id,
        run_heads,
        docs,
        names,
        inodes,
        fillers,
    }
}

fn newest_revision(
    combined: &MetadataState,
    inode_id: InodeId,
    visible_seq: CommitSeq,
) -> Option<RevisionRecord> {
    combined
        .revisions()
        .iter()
        .filter(|record| record.inode_id == inode_id && record.committed_seq <= visible_seq)
        .max_by_key(|record| (record.revision_no, record.committed_seq, record.delta_index))
        .cloned()
}

fn newest_attributes(
    combined: &MetadataState,
    inode_id: InodeId,
    visible_seq: CommitSeq,
) -> Option<AttributesRevisionRecord> {
    combined
        .attributes_revisions()
        .iter()
        .filter(|record| record.inode_id == inode_id && record.committed_seq <= visible_seq)
        .max_by_key(|record| {
            (
                record.attributes_revision_no,
                record.committed_seq,
                record.delta_index,
            )
        })
        .cloned()
}

fn newest_access(
    combined: &MetadataState,
    inode_id: InodeId,
    visible_seq: CommitSeq,
) -> Option<AccessRevisionRecord> {
    combined
        .access_revisions()
        .iter()
        .filter(|record| record.inode_id == inode_id && record.committed_seq <= visible_seq)
        .max_by_key(|record| {
            (
                record.access_revision_no,
                record.committed_seq,
                record.delta_index,
            )
        })
        .cloned()
}

/// Checks the lookups at the head, which see every manifest row, and at
/// the heads of the older runs, which read below the manifest's head.
#[tokio::test]
async fn newest_first_lookups_return_what_the_combination_of_every_run_returns() {
    let fixture = many_run_fixture().await;
    let (verified, combined) = fixture.load(None).await;
    let tiers: Vec<RunTier> = verified
        .scan_runs
        .iter()
        .filter(|run| {
            run.segments.iter().any(|family_segments| {
                family_segments.family == ApiMetadataRowFamily::FileRevisions
                    && !family_segments.segments.is_empty()
            })
        })
        .map(|run| run.tier)
        .collect();
    assert_eq!(tiers, [RunTier::Delta, RunTier::Delta, RunTier::Base]);

    for visible_seq in fixture.run_heads.iter().copied() {
        let view = MetadataView::over_manifest_segments(&verified, visible_seq);
        for name in &fixture.names {
            assert_eq!(
                view.bound_child(fixture.docs, name)
                    .await
                    .expect("slot lookup"),
                combined.bound_child_at_seq(fixture.docs, name, visible_seq),
                "the slot {name:?} at {visible_seq:?}"
            );
        }
        for inode_id in fixture.inodes.iter().copied() {
            let context = format!("inode {inode_id:?} at {visible_seq:?}");
            assert_eq!(
                view.latest_attributes_revision(inode_id)
                    .await
                    .expect("attributes"),
                newest_attributes(&combined, inode_id, visible_seq),
                "{context}"
            );
            assert_eq!(
                view.latest_access_revision(inode_id).await.expect("access"),
                newest_access(&combined, inode_id, visible_seq),
                "{context}"
            );
            assert_eq!(
                view.latest_revision_record(inode_id)
                    .await
                    .expect("revision"),
                newest_revision(&combined, inode_id, visible_seq),
                "{context}"
            );
        }
    }
}

/// Checks the rules that combine lookups: an unbound name, a rebound name,
/// a deleted file's own tombstone, and a tombstone on a file's ancestor,
/// each in a newer run than the rows it hides.
#[tokio::test]
async fn visibility_over_newest_first_lookups_matches_the_combination() {
    let fixture = many_run_fixture().await;
    let (verified, combined) = fixture.load(None).await;
    let head = fixture.head();
    let view = MetadataView::over_manifest_segments(&verified, head);
    for name in &fixture.names {
        assert_eq!(
            view.visible_child(fixture.docs, name)
                .await
                .expect("visible child"),
            combined.visible_child(fixture.docs, name, head),
            "the slot {name:?}"
        );
    }
    for inode_id in fixture.inodes.iter().copied() {
        assert_eq!(
            view.current_parent_binding_for_child(inode_id)
                .await
                .expect("parent binding"),
            combined.current_parent_binding_for_child(inode_id, head),
            "inode {inode_id:?}"
        );
        assert_eq!(
            view.latest_revision_head(inode_id)
                .await
                .expect("revision head"),
            combined
                .visible_inode(inode_id, head)
                .and_then(|_| newest_revision(&combined, inode_id, head)),
            "inode {inode_id:?}"
        );
    }

    // The fixture lists its base files first, in the order it wrote them.
    let (removed, reused, inner) = (
        fixture.inodes[3],
        fixture.inodes[4],
        fixture.inodes[5 + FILLERS],
    );
    let slot = |name: &str| NameKey::parse(name).expect("name key");
    let unbound = view
        .bound_child(fixture.docs, &slot("removed.txt"))
        .await
        .expect("slot")
        .expect("the middle delta unbinds the name");
    assert!(!unbound.is_bound());
    let rebound = view
        .bound_child(fixture.docs, &slot("reused.txt"))
        .await
        .expect("slot")
        .expect("the newest delta binds the name again");
    assert_ne!(rebound.child_inode_id, reused);
    for hidden in [removed, inner] {
        assert!(view
            .latest_revision_record(hidden)
            .await
            .expect("revision")
            .is_some());
        assert_eq!(
            view.latest_revision_head(hidden)
                .await
                .expect("revision head"),
            None
        );
    }
}

/// How many delta segments whose key range meets `prefix` have a filter
/// that admits `probe`.
async fn delta_segments_admitting(
    store: &ConcurrencyWatchStore<LocalFsStore>,
    verified: &scan::VerifiedMetadataSegments<'_, ConcurrencyWatchStore<LocalFsStore>>,
    family: ApiMetadataRowFamily,
    prefix: &str,
    probe: &str,
) -> usize {
    let upper_bound = string_prefix_upper_bound(prefix);
    let descriptors = verified
        .scan_runs
        .iter()
        .filter(|run| run.tier == RunTier::Delta)
        .flat_map(|run| &run.segments)
        .filter(|family_segments| family_segments.family == family)
        .flat_map(|family_segments| &family_segments.segments)
        .filter(|descriptor| {
            key_range_may_intersect(
                &descriptor.min_row_key,
                &descriptor.max_row_key,
                descriptor.row_count,
                prefix,
                upper_bound.as_deref(),
            )
        });
    let mut admitting = 0;
    for descriptor in descriptors {
        let filter = load_segment_filter(store, None, &SessionBlockMemo::default(), descriptor)
            .await
            .expect("load a filter");
        if filter.may_contain(probe) {
            admitting += 1;
        }
    }
    admitting
}

/// A filler key that exactly one delta segment's filter admits by a false
/// positive, and one that no delta segment's filter admits, for each of two
/// families. The keys contain inode IDs, whose low bits are random, so a key
/// can also meet more than one false positive, and the test skips such a key.
struct FalsePositiveKeys {
    binding: NameKey,
    plain_binding: NameKey,
    revision: InodeId,
    plain_revision: InodeId,
}

/// The fixtures that the search for false positive keys builds before it
/// gives up.
///
/// The 512 fillers of one fixture have a binding and a revision that exactly
/// one delta filter admits in about 46% of fixtures (115 of 250 measured),
/// because the delta segments have a few keys each. So 48 fixtures have none
/// in about one run in 10^13, and in fewer than one run in 10^10 at the
/// rate's 95% upper bound.
const FALSE_POSITIVE_FIXTURES: usize = 48;

/// Builds fixtures until the fillers of one have false positive keys, and
/// returns that fixture with its keys.
async fn fixture_with_false_positive_keys() -> (ManyRunFixture, FalsePositiveKeys) {
    for _ in 0..FALSE_POSITIVE_FIXTURES {
        let fixture = many_run_fixture().await;
        let (verified, _) = fixture.load(None).await;
        let keys = false_positive_keys(&fixture, &verified).await;
        drop(verified);
        if let Some(keys) = keys {
            return (fixture, keys);
        }
    }
    panic!("no fixture has a filler that exactly one delta filter admits");
}

/// The false positive keys among `fixture`'s fillers, or `None` when a family
/// has no filler that exactly one delta filter admits.
async fn false_positive_keys(
    fixture: &ManyRunFixture,
    verified: &scan::VerifiedMetadataSegments<'_, ConcurrencyWatchStore<LocalFsStore>>,
) -> Option<FalsePositiveKeys> {
    let (mut bindings, mut revisions) = ([None, None], [None, None]);
    for (name, inode_id) in &fixture.fillers {
        let admitting = delta_segments_admitting(
            &fixture.store,
            verified,
            ApiMetadataRowFamily::DirentryBindings,
            &lookup_keys::direntry_bind_prefix(fixture.docs, name),
            &lookup_keys::direntry_bind_probe(fixture.docs, name),
        )
        .await;
        if admitting <= 1 {
            bindings[1 - admitting].get_or_insert_with(|| name.clone());
        }
        let admitting = delta_segments_admitting(
            &fixture.store,
            verified,
            ApiMetadataRowFamily::FileRevisions,
            &lookup_keys::revision_prefix(*inode_id),
            &lookup_keys::revision_probe(*inode_id),
        )
        .await;
        if admitting <= 1 {
            revisions[1 - admitting].get_or_insert(*inode_id);
        }
    }
    let [Some(binding), Some(plain_binding)] = bindings else {
        return None;
    };
    let [Some(revision), Some(plain_revision)] = revisions else {
        return None;
    };
    Some(FalsePositiveKeys {
        binding,
        plain_binding,
        revision,
        plain_revision,
    })
}

/// The segment GETs that a cold lookup of `name`'s slot and of `inode_id`'s
/// latest revision send, each on a view with no block cache.
async fn cold_lookup_gets(
    fixture: &ManyRunFixture,
    name: &NameKey,
    inode_id: InodeId,
) -> [usize; 2] {
    let mut gets = [0; 2];
    for (lookup, gets) in gets.iter_mut().enumerate() {
        let cache = crate::test_support::segment_cache();
        let (verified, _) = fixture.load(Some(&cache)).await;
        let view = MetadataView::over_manifest_segments(&verified, fixture.head());
        let sent = fixture.store.reads().total;
        if lookup == 0 {
            view.bound_child(fixture.docs, name)
                .await
                .expect("slot lookup");
        } else {
            view.latest_revision_record(inode_id)
                .await
                .expect("revision");
        }
        *gets = fixture.store.reads().total - sent;
    }
    gets
}

/// Checks that a lookup whose newest admitted run is a filter false
/// positive returns the older run's row, at the cost of two more GETs (and
/// round trips) than a lookup that no newer filter admits: the index of the
/// segment that the filter admits, and the data block that the index points
/// to.
#[tokio::test]
async fn a_false_positive_in_a_newer_run_falls_through_to_the_run_with_the_row() {
    let (fixture, keys) = fixture_with_false_positive_keys().await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let (verified, combined) = fixture.load(Some(&cache)).await;
    let (docs, head) = (fixture.docs, fixture.head());

    let view = MetadataView::over_manifest_segments(&verified, head);
    let false_positives = cache.filter_stats().false_positives;
    let binding = view
        .bound_child(docs, &keys.binding)
        .await
        .expect("slot lookup");
    assert!(binding.as_ref().is_some_and(|binding| binding.is_bound()));
    assert_eq!(
        binding,
        combined.bound_child_at_seq(docs, &keys.binding, head)
    );
    let revision = view
        .latest_revision_record(keys.revision)
        .await
        .expect("revision");
    assert!(revision.is_some());
    assert_eq!(revision, newest_revision(&combined, keys.revision, head));
    assert!(
        cache.filter_stats().false_positives >= false_positives + 2,
        "both lookups open a delta segment that has no row for the key: {:?}",
        cache.filter_stats()
    );

    let plain = cold_lookup_gets(&fixture, &keys.plain_binding, keys.plain_revision).await;
    let false_positive = cold_lookup_gets(&fixture, &keys.binding, keys.revision).await;
    assert_eq!(
        false_positive,
        plain.map(|gets| gets + 2),
        "a false positive costs the GETs of the index and a data block of the \
         small delta segment it admits"
    );
}

/// Runs that list `/docs/hot.txt`'s revisions and attributes and versions
/// of the `/docs/flip.txt` slot: the base and six delta runs.
const HOT_KEY_RUNS: u64 = 7;

/// Builds a namespace where `/docs/hot.txt` has a revision and an attribute
/// revision in each of [`HOT_KEY_RUNS`] runs, and `/docs/flip.txt` is bound
/// to a new inode in each of them. Returns the inodes of `/docs` and of
/// `/docs/hot.txt`.
async fn hot_key_fixture<S: ObjectStore + ?Sized>(
    store: &S,
    namespace_id: &NamespaceId,
) -> (InodeId, InodeId) {
    let context = test_context();
    bootstrap_namespace(store, namespace_id, &context)
        .await
        .expect("bootstrap");
    let paths = docs_paths(&["hot", "flip", "aaa", "zzz"]);
    crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
        .write_files_bytes(&paths, b"base\n")
        .await
        .expect("write the base files");
    let inodes = inodes_at(store, namespace_id, &["/docs".to_owned(), paths[0].clone()]).await;
    let (docs, hot) = (inodes[0], inodes[1]);
    append_whole_state_revisions(store, namespace_id, &[hot], 1).await;
    snapshot_then_compact(store, namespace_id, &context, MetadataRunPolicy::default()).await;
    for run in 2..=HOT_KEY_RUNS {
        // Names at both ends of the directory keep each run's binding range
        // across the slot, so only the filters can rule a run out.
        let paths = docs_paths(&["hot", &format!("aaa-{run}"), &format!("zzz-{run}")]);
        crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
            .write_files_bytes(&paths, b"delta\n")
            .await
            .expect("write the delta files");
        crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
            .delete_path("/docs/flip.txt", None)
            .await
            .expect("unbind the slot");
        crate::test_support::NamespaceFixture::new(store, namespace_id, &context)
            .write_file_bytes("/docs/flip.txt", b"flip\n", None)
            .await
            .expect("bind the slot to a new inode");
        append_whole_state_revisions(store, namespace_id, &[hot], run).await;
        create_snapshot(&crate::test_support::NamespaceFixture::new(
            store,
            namespace_id,
            &context,
        ))
        .await
        .expect("fold a delta run");
    }
    (docs, hot)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HotLookup {
    Revision,
    Binding,
    Attributes,
}

async fn look_up_hot_key<S: ObjectStore + ?Sized>(
    view: &MetadataView<'_, '_, S>,
    lookup: HotLookup,
    docs: InodeId,
    hot: InodeId,
) {
    match lookup {
        HotLookup::Revision => {
            let revision = view.latest_revision_record(hot).await.expect("revision");
            assert_eq!(
                revision.map(|revision| revision.revision_no),
                Some(RevisionNo(HOT_KEY_RUNS))
            );
        }
        HotLookup::Binding => {
            let slot = NameKey::parse("flip.txt").expect("name key");
            let binding = view.bound_child(docs, &slot).await.expect("slot lookup");
            assert!(binding.is_some_and(|binding| binding.is_bound()));
        }
        HotLookup::Attributes => {
            let attributes = view
                .latest_attributes_revision(hot)
                .await
                .expect("attributes");
            assert_eq!(
                attributes.map(|record| record.attributes_revision_no),
                Some(AttributesRevisionNo(HOT_KEY_RUNS))
            );
        }
    }
}

/// Measures, for a key that [`HOT_KEY_RUNS`] runs list, the segment GETs
/// that a cold lookup sends, and the decoded blocks that a warm lookup reads
/// from the block cache.
#[tokio::test]
async fn a_lookup_of_a_key_in_many_runs_reads_only_the_newest_run() {
    let directory = tempdir().expect("tempdir");
    let store = ConcurrencyWatchStore::new(
        LocalFsStore::new(directory.path()).expect("store"),
        KeyPredicate::metadata_segment(),
    );
    let namespace_id = NamespaceId::parse("hot-key").expect("namespace id");
    let (docs, hot) = hot_key_fixture(&store, &namespace_id).await;
    let manifest_no = current_manifest_number(&store, &namespace_id).await;
    let head = head_seq(&store, &namespace_id).await;
    let cache = MetadataSegmentCache::unshared(usize::MAX);
    let mut measured = Vec::new();
    for lookup in [
        HotLookup::Revision,
        HotLookup::Binding,
        HotLookup::Attributes,
    ] {
        let cold_cache = crate::test_support::segment_cache();
        let verified = load_manifest_segments_for_inspection(
            &store,
            Some(&cold_cache),
            &namespace_id,
            &manifest_no,
        )
        .await
        .expect("load segments");
        let sent = store.reads().total;
        look_up_hot_key(
            &MetadataView::over_manifest_segments(&verified, head),
            lookup,
            docs,
            hot,
        )
        .await;
        let cold_gets = store.reads().total - sent;
        // The first warm pass fills the block cache, and the second one,
        // on a view with an empty block memo, reads every block from it.
        let mut warm = (0, 0);
        for _ in 0..2 {
            let verified = load_manifest_segments_for_inspection(
                &store,
                Some(&cache),
                &namespace_id,
                &manifest_no,
            )
            .await
            .expect("load segments");
            let (sent, hits) = (store.reads().total, cache.stats().hits);
            look_up_hot_key(
                &MetadataView::over_manifest_segments(&verified, head),
                lookup,
                docs,
                hot,
            )
            .await;
            warm = (store.reads().total - sent, cache.stats().hits - hits);
        }
        let (warm_gets, warm_blocks) = warm;
        assert_eq!(warm_gets, 0, "a warm {lookup:?} lookup reads no segment");
        measured.push((lookup, cold_gets, warm_blocks));
    }
    assert_eq!(
        measured,
        [
            (HotLookup::Revision, 2, 2),
            (HotLookup::Binding, 2, 2),
            (HotLookup::Attributes, 2, 2),
        ],
        "(lookup, cold segment GETs, warm decoded blocks) for a key in {HOT_KEY_RUNS} runs: \
         a lookup reads only the newest run, with one GET of its segment's index and one of a \
         data block"
    );
}
