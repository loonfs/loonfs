# Forks from a snapshot of the head

This note describes how a [fork](../specs/glossary.md#fork) of a namespace's head starts from a snapshot of that head. A fork of the source's head takes a temporary snapshot of the head the same way a user snapshot of the head is taken, so a source whose [WAL tail](../specs/glossary.md#wal-tail) has a commit [folds](../specs/glossary.md#fold) first, and the fork starts from the manifest that the snapshot keeps. Every fork keeps a "fork point snapshot" on its own manifest 1, or on a manifest 2 that folded the source's tail ([The specs](#the-specs)). A [merge](../specs/glossary.md#merge) takes its snapshot of the namespace whose commits it applies the same way ([How a merge reads the fork](merge.md#how-a-merge-reads-the-fork)).

In this note, "the [source](../specs/glossary.md#source)" is the namespace that a fork is made from, and "the fork" is the namespace that a fork creates. The examples use a namespace called `main`, whose current manifest 46 has [folded head](../specs/glossary.md#folded-head) 400 and `folded_wal_no` 80, and whose WAL objects 81 to 83 contain commits 401 to 418. The examples also use `sandbox`, a fork of `main`'s head made at sequence 418.

## The problem

The fork's starting state has to be a manifest, because the fork's manifest 1 copies the source's runs and folded head, and the fork [snapshot](../specs/glossary.md#snapshot) keeps the source manifest that the fork reads through. So a fork of a source whose tail has a commit makes the source fold.

## The design

This section describes the fork and what stays the same.

### A fork starts from a snapshot of the head

A fork of the source's head takes a temporary snapshot of the head, an unnamed user snapshot that expires `OPERATION_SNAPSHOT_TTL_MS` (5 minutes) after the fork's call starts, before any fold, by the steps that a user snapshot of the head takes ([Creating and verifying a snapshot](../specs/format.md#82-creating-and-verifying-a-snapshot)). When the source's tail has a commit, the source's writer session folds the tail in its publication lane and writes and verifies the snapshot on the fold's manifest, so a forking process that isn't the source's writer claims the source. When the tail has no commit, the snapshot is of the source's current manifest, without a fold or a claim. A fork of a user snapshot uses that snapshot instead. Either way, the [fork point](../specs/glossary.md#fork-point) is the snapshot's folded head, and the rest of the fork is the same:

1. Finds the target.
2. Takes the temporary snapshot, or loads the user snapshot.
3. Publishes manifest 1 with the status `initializing`, built from the snapshot's manifest, at the fork point. Its retention floor is the source manifest's floor. Its [fork basis](../specs/glossary.md#fork-basis) records the fork point (`fork_point_seq`), the snapshot's ID, the fork snapshot's ID, and the fork point snapshot's ID.
4. Checks `METADATA_PUBLICATION_BUDGET_MS` (15 minutes) and writes the fork point snapshot on manifest 1 with put-if-absent.
5. Writes the member entry and then the fork snapshot on the source manifest, and checks the source and the snapshot of step 2.
6. Publishes manifest 2 with the status `active`. It's manifest 1 with its retention floor raised to the fork point.

In the example, the fork makes `main`'s writer fold WAL objects 81 to 83 and publish manifest 47 at folded head 418, and takes its temporary snapshot on manifest 47. `sandbox` publishes its manifest 1 from manifest 47, writes its fork point snapshot on its manifest 1, its member entry, and its fork snapshot on `main`'s manifest 47, and publishes its manifest 2, active, with floor 418. `sandbox`'s first commit is 419.

A "fork point snapshot" is a fork [snapshot](../specs/glossary.md#snapshot) that a fork keeps on its own manifest at the fork point, which is manifest 1 for every fork that this design makes. That manifest lists the source's runs at the fork point with the source manifest's floor, so it describes the source's state at the fork point under the fork's namespace ID. The fork point snapshot keeps that manifest, its segments, and the content its layouts list until the fork is retired. Every fork has one, so a client reads every fork's starting state the same way.

A fork uses only a temporary snapshot whose verification its own call completed, or that the call which published manifest 1 completed before that put. A call that finds the target initializing finishes the fork from the snapshot that manifest 1 records, and takes no snapshot of its own, claims nothing, and folds nothing. It returns `namespace_deleted` if the source is deleted and `snapshot_not_found` once that snapshot has ended, so a half-made fork can be finished while the snapshot that manifest 1 records lives. It returns `namespace_exists` for a half-made fork whose manifest 2 folded the source's tail (its fork point is above the head of the source manifest that its fork basis records), so such a fork is deleted and forked again.

Why a snapshot on the fork itself, when the fork snapshot on the source keeps a source manifest with the same runs? Three readers read the source's state at the fork point: a client that reads a file as it was at the fork point, a rebase's conflict classification and its resolver, and grep's first step in a fork. The fork point snapshot gives them a view of the fork's own namespace, so none of them reads the source. The fork snapshot on the source stays, because the fork's manifests list the source's segments.

Why is the fork made active by a separate manifest, and why is the floor raised last? Manifest 1 is the put-if-absent claim that decides which call creates the fork. The fork point snapshot has to exist before the fork is active. Otherwise a call that stopped right after activation would leave an active fork with no fork point snapshot, and no call would finish it. So the fork point snapshot is written on the initializing manifest 1, and the active manifest follows it. Manifest 1 keeps the source manifest's floor, so a read through the fork point snapshot finds the source's history at the fork point (its change feed, for example, and its revisions above that floor). The active manifest raises the floor to the fork point, because a fork's floor is its fork point ([Advancing the retention floor](../specs/format.md#101-advancing-the-retention-floor)).

What keeps the content that the fork starts with? Every reference that the fork starts with is in the manifest that its snapshot keeps, so the snapshot keeps it until the fork snapshot is verified, and the fork snapshot and the fork point snapshot keep it from then on. Each call writes the fork snapshot within the publication completion bound (25 minutes) of its start, after it found the snapshot live, and a collection keeps a snapshot's record for the grace window after the snapshot ends ([Publication and collection timing](../specs/format.md#c1-publication-and-collection-timing)).

What does this give up? A fork of a head whose tail has a commit makes the source's writer fold, and a forking process that isn't the source's writer claims the source, which fences the source's writer session in another process. The gain is one way to take the head for a user snapshot, a merge, and a fork, and a finishing call that takes no snapshot and folds nothing. Forks of one source share the source's fold, and the tail is folded once, by the source.

### What stays the same

A content ID never changes. A content reference identifies the same chain of bytes in every member of a pool, though the members' layouts can store those bytes in different objects. A merge compares a fork's rows with its source's rows by reference, so if a fork assigned content new IDs, inherited revisions would look like changes. Nothing in this design gives content a new reference. The only bytes it writes are a chain's bytes, which the source's fold writes to new objects under the chain's key.

A fork has no root of its own kind and no copy of a WAL object. Its fork point snapshot is a fork snapshot, and the manifest that it keeps is a layout view under the rule for the manifests that a member's snapshots keep.

Two properties hold everywhere. The pieces in a namespace's WAL belong to chains that the namespace created, so replay's inference of a tail chain's creator stays exact. Every reference that a namespace admits from another member has a layout.

## Reading the fork point

A client reads a fork as it was at the fork point with `snapshot_id` set to the fork's fork point snapshot, which the namespace object's `fork_basis.fork_point_snapshot_id` identifies. The read is a read of the fork's own namespace, and it returns the source's state at the fork point, because the snapshot's manifest lists the source's runs at the fork point, with the source manifest's floor. None of the readers below needs the fork snapshot on the source, and the namespace object doesn't identify it.

A rebase reads the new fork's source at the new fork's fork point through the new fork's fork point snapshot, both for its conflict classification (the source's commit rows, the base version, and the subtree diff up to that point) and for the resolver's read of each conflict's base. The snapshot's manifest has the floor of the source's manifest. That floor is at or below the floor of the source's head, and the rebase checks the replayed fork's fork point against the head's floor before it creates the new fork. So the base revision and the source's history between the two fork points are in the snapshot's manifest.

Grep's first step in a fork reads the gap between the inherited index's watermark and the fork point through the fork point snapshot. The snapshot's manifest lists the source's runs at the fork point, so one view has every commit from the source manifest's floor through the fork point, and the step reads nothing from the source.

## Costs

This section lists what the design costs.

- A fork of a head whose tail has a commit waits for the source's fold, and takes the source's writer session from another process. Runtime tests expect 25 requests for such a fork in a runtime whose writer session on the source has a fresh position (with the fold's 7 metadata segments), and 23 for a fork of a folded source in a runtime with nothing cached.
- Every fork keeps two fork snapshot records until its retirement, one on its source and one on itself, and its retirement deletes both.

## The specs

[Forking a namespace](../specs/format.md#92-forking-a-namespace), [Creating and verifying a snapshot](../specs/format.md#82-creating-and-verifying-a-snapshot), [Cross-namespace copies and moves](../specs/format.md#97-cross-namespace-copies-and-moves), [Content roots](../specs/format.md#119-content-roots), and [Publication and collection timing](../specs/format.md#c1-publication-and-collection-timing) in the storage format, and [`POST /forks`](../specs/api.md#613-post-forks), [`POST /merges`](../specs/api.md#614-post-merges), and [`POST /rebases`](../specs/api.md#616-post-rebases) in the API, describe the protocol. A store can also contain a fork whose fork point snapshot is on a manifest 2 that folded the source's tail. Readers and merges accept it once it's active, and a call that finds one still initializing refuses to finish it ([Forking a namespace](../specs/format.md#92-forking-a-namespace)).

## Alternatives considered

- **Folding the source's tail into the fork.** A fork of a head whose tail has a commit folds the tail into its own initializing manifest 2, so the source publishes nothing. It needs a second fold path that reads the source's WAL objects, a finishing call that folds the tail again, and a second fold of every forked tail by the source. A fork from a snapshot of the head uses the snapshot path that user snapshots and merges use.
- **Copying the source's WAL records into the fork's WAL.** The fork writes the source's tail records as its own first WAL objects, and reads them like any tail. Replay then has to accept WAL objects that record another namespace's ID and a writer epoch of 0. The fork's manifests never describe the fork point, so keeping the fork point readable needs a retention exception in the fork or a new root for the copied objects. A namespace's WAL would also include pieces of chains that another member created.
- **Reading the source's WAL objects in place.** The fork snapshot keeps a range of the source's WAL objects as well as its manifest, and the fork replays them from the source's prefix. The fork's view then has a tail from another namespace, the snapshot record lists WAL objects, and the source's collection has to keep WAL objects that its own manifest has folded.
- **Copying the tail's content under new IDs.** The fork writes the tail's pieces under content IDs that it creates. Every inherited revision then has a reference that differs from main's, so the next merge applies inherited revisions as changes or reports them as conflicts.
- **Asking the source's writer to fold at the fork point.** The source still folds, the fork depends on the source's writer being reachable, and a fold covers the tail that it finds, so it publishes a manifest at the fork point only if no commit is added in between.
- **A new snapshot owner for the fork point snapshot.** The snapshot keeps a manifest until the fork's retirement, like a fork snapshot, and readers and collections already handle fork snapshots, so a new owner would add a third set of rules for the same lifetime.
