# Content search index

[Grep across a pool](grep-across-a-pool.md) describes the index's postings, its row families, pruning, and the order of a query's results. The index records content values instead of file revisions, a posting refers to a value by its position in the value table of the posting's run, and matches are ordered by content value. This note describes the approach, the index's lifecycle, and collection.

LoonFS supports grep-style regular-expression queries through a derived content index. The index narrows down the files that a query needs to read, and then the query checks those files against the original pattern. LoonFS maintains the index separately from metadata, so a file's metadata commit doesn't wait until its content has been indexed.

The index is stored under the namespace's grep extension prefix. It can be rebuilt from filesystem state, and core readers don't need to decode it to read the namespace. This note explains what the index contains, how it's built, how queries use it, and how its objects are collected. [Grep extension format](../specs/format.md#appendix-d-grep-extension-format) defines the durable encodings.

## The approach

This section describes how a trigram index narrows a regular-expression search.

Many regular expressions require particular literal bytes in every match. A "trigram index" records every three-byte substring (a "gram") of eligible content. To run a query, LoonFS extracts the grams that the pattern requires, uses posting lists to find candidate files, and runs the original regular expression over their contents.

```text
pattern -> required grams -> candidate files
        -> visibility and scope checks -> content verification -> matches
```

For example, the literal `invoice` requires the grams `inv`, `nvo`, `voi`, `oic`, and `ice`. A file that's missing any of those grams can't contain the literal. A file that contains all five might still not match, because the grams could occur in separate places. The final content check removes those false positives.

The index has two separate correctness requirements:

- Every reported match must pass the actual pattern and the visibility checks.
- Every eligible revision covered by the index's completed watermark must have the required postings.

Verification can remove an extra candidate, but it can't recover a matching file that never became a candidate. So LoonFS scans newer, unindexed revisions exhaustively, within the query's tail budget. It returns an index-only result only when the caller explicitly allows stale results.

## What gets indexed

This section describes which revisions the index includes.

LoonFS checks whether content is eligible when it indexes the content, not when the content is uploaded. Content is eligible when it meets both of these conditions:

| Condition | Rule |
| --- | --- |
| Content size | At most 8 MiB. |
| Text sample | The first 8 KiB contains no NUL byte and passes the UTF-8 sample check. |

The sample check accepts an incomplete final UTF-8 character when it follows a nonempty valid prefix. The sample is a heuristic for detecting text, not a guarantee about every byte in the file. Files that fail the rule are left out of both indexed search and the scan of the unindexed tail. LoonFS doesn't use a list of filename extensions, so files without an extension, such as `README` and `Makefile`, are checked the same way as files in formats with a known text extension.

Index builders and queries must apply the same eligibility rule. So the size cap and the sampling rule are part of the versioned search semantics, not deployment settings that can be tuned on their own. Attributes don't override eligibility.

Why must builders and queries use the same rule? Otherwise, a builder could advance its watermark past a file that a query considers searchable, even though the file has no postings.

Why can't an attribute mark a file as text or binary? An override like that would need the builder, queries, and rebuilds to change together.

## Postings

This section describes the posting rows that the index stores.

The tokenizer folds ASCII letters to lowercase, and then extracts every overlapping three-byte window. Grams are byte sequences, not Unicode characters. This folding supports common case-insensitive ASCII searches without storing separate postings for each case, but it doesn't implement general Unicode case folding.

A posting identifies a content value and doesn't contain a path, so a rename changes the paths in results without rewriting any postings. [Indexing content, not revisions](grep-across-a-pool.md#indexing-content-not-revisions) describes the posting rows and the value table of each run.

A fork inherits its source's index. The fork's first manifest copies grep's entry, and the fork snapshot protects the inherited segments, which stay in the source's prefix. Grep reads the source's commits that the inherited index doesn't cover through the fork snapshot, and after that it indexes only the fork's own commits. [Grep across a pool](grep-across-a-pool.md) describes the rules.

## Segments and grep's entry

This section describes how the index's objects are stored, and how a query finds the current set of segments.

Grep segments use the layout described in [Metadata block storage](metadata-block-storage.md), which has prefix-compressed row keys, independently compressed data blocks, a Bloom filter, an index, and per-section checksums. Only the row payload is specific to grep. The filter key is the `gram-{hex}` part of the row key, so a negative filter result shows that a segment has no rows for that gram.

```text
namespaces/{owner_namespace_id}/extensions/grep/
└── segments/{segment_id}.sst
```

The index's state is grep's entry in the namespace manifest (see [Extensions](../specs/format.md#124-extensions)). The entry contains the lifecycle state, the index's runs with their segment descriptors, and any in-progress reorganization. Grep assigns the index's run numbers itself, one above the largest number in its entry. Every core publication copies the entry forward, so the index needs no manifests, manifest boundary, or discovery of its own. [Grep across a pool](grep-across-a-pool.md) explains why.

A run of index steps changes a copy of the entry in memory (the "pending entry") and publishes the change in a manifest of its own, as the namespace's writer, so a process that isn't the writer claims the namespace first (see [One writer per namespace](one-writer-per-namespace.md)):

1. The run loads the current manifest.
2. Each step writes its segments and records its change in the pending entry.
3. Once the change is one maintenance interval old, or when the run ends, the run installs the change as an extension's build result, which records the change number of the entry that the run started from, keeps each run that the steps left unchanged by its number, and lists the runs that the steps added or changed, with each segment that they kept by its ID and each segment that they added in full (see [Building outside the writer](one-writer-per-namespace.md#building-outside-the-writer)). The install sends one HEAD for each added segment, and then publishes the change as a publication of the writer session's [publication lane](../specs/glossary.md#publication-lane), with the next change number. The change builds on the session's newest published manifest. A fold, a compaction or a window change copies grep's entry unchanged, so LoonFS creates the next manifest over it with put-if-absent.
4. If that manifest's entry doesn't have the change number that the run started from, such as when the index was disabled through the same writer session, the install is refused and publishes nothing, and the run's next step loads the current manifest and plans again. An install whose new segment is missing, has another checksum, or is too old is refused the same way.
5. If a step finds a segment missing from the store, the step's error depends on the entry of the manifest that the run started from. If that entry lists the segment and a newer manifest replaced that manifest (such as a disable's manifest, after which a collection can delete the segment), the step returns `manifest_replaced`. If that entry lists the segment and that manifest is still current, the step returns `index_corrupt`. If that entry doesn't list the segment, the segment is one that an earlier step wrote and the run didn't publish. No manifest lists such a segment, so a collection deletes it once it's older than the [grace window](../specs/glossary.md#grace-window). The step returns `server_error` with a message that says the run's unpublished segment is missing. After a `manifest_replaced` or a missing unpublished segment, the run drops its pending entry, and its next step loads the current manifest and plans again. Any other error keeps the pending entry.

A query reads grep's entry from the manifest of its read view, so the index is as current as the view, and the query sends no request to find the index. [Grep extension format](../specs/format.md#appendix-d-grep-extension-format) defines the entry and its publication.

## Index lifecycle

An index is in one of three lifecycle states, and grep's entry records the state along with its position:

| State | Position and behavior |
| --- | --- |
| `disabled` | No segment set that queries can see, and no pending reorganization. |
| `backfilling` | The sequence whose files the backfill reads (`captured_seq`), and optionally the last inode consumed (`cursor_inode_id`). Queries are unavailable. |
| `active` | An incremental cursor made of `built_through_seq` and `next_event_index`. Queries can use the completed index plus the unindexed tail. |

```text
                             +--- rebuild from a new backfill ---+
                             v                                   |
+----------+  enable  +-------------+  final backfill step  +--------+
| disabled | -------> | backfilling | --------------------> | active |
+----------+          +-------------+                       +--------+
     ^                       |                                   |
     |                       |              disable              |
     +-----------------------+-----------------------------------+
```

A `next_event_index` of zero means the cursor is at a completed commit boundary. A nonzero value identifies the next event to process within `built_through_seq`, so that commit is only partly indexed. A consumer must not treat the sequence alone as complete coverage of that commit. The HTTP status response and the durable record both include the event index, even when it's zero.

One request operation can produce several change events, so the event index is an offset within the commit's ordered events, not a count of request operations.

Disabling the index publishes a `disabled` entry that lists no segments. The operation doesn't delete the previous objects synchronously. A worker whose run is in progress finds the disabled entry when its publication takes its turn in the lane, so it doesn't publish its earlier state again.

## Building the index

A worker builds the index in two phases, first with a backfill of the files at one sequence, and then incrementally from the change feed.

### Initial backfill

Enabling the index reads the namespace's head sequence, and then publishes a `backfilling` entry with that sequence as the target and no inode cursor.

Each bounded build step:

1. Lists the files as they were at the target sequence, in ascending inode order.
2. Reads each retained file's revision at that sequence, including deleted files.
3. Applies the eligibility rule and extracts grams.
4. Writes new delta segments.
5. Records the segment set and the last inode it consumed together in the pending entry, which is published in the next manifest.

The final backfill step changes the lifecycle state to `active` at the captured sequence. Writes committed after that sequence are then processed through the change feed. They don't change the target of the backfill that's already in progress, which was set when the backfill started.

If the retention floor passes the target sequence, or the change history that the worker needs becomes unavailable, the worker abandons the incomplete build and starts another backfill at the namespace's head. It doesn't report the partial index as complete.

### Incremental builds

An active worker resumes the change feed from its cursor (a sequence and an event index). It indexes the eligible revisions that those events publish, and it advances the cursor in the same publication that lists their segments.

Moves, deletes, and restores don't publish new content revisions in those events, so they don't need new postings. Queries check their effect on visibility and paths against metadata. Operations that append a new revision are processed as revision events, even when the underlying bytes were already stored.

By default, the build budget is 256 files or 64 MiB per step. Each batch is bounded, but the total cost of backfilling a namespace still depends on how much eligible content it has. Failed attempts, or a restarted backfill, can read content again.

The index doesn't stop the namespace's retention floor from advancing. If the change history that the worker needs has been removed, the worker rebuilds the index from a new backfill.

## Maintenance scheduling

This section describes when the reference server and the CLI run index work.

The reference server runs `GrepWorker` from its maintenance scheduler, alongside core metadata maintenance. Each time the scheduler runs a namespace's index work, it runs up to 16 steps, for as long as each step does some work. A step is a reorganization step when a reorganization is due (see [Reorganization](#reorganization)), and a build step otherwise. Core garbage collection in the scheduler also collects the index's unreferenced segments (see [Grep garbage collection](#grep-garbage-collection)). A failure for one namespace is logged, and it doesn't delay unrelated namespaces. For a namespace with a writer session open on the server, the scheduler retries a failed index call after the call's failure backoff.

The index step is one of the steps that the scheduler runs for each open writer session every maintenance interval, as [Maintenance hosting](maintenance-hosting.md) describes. The scheduler runs the step when the session's entry has a mark that the scheduler hasn't built at or the index is behind the session's last published sequence, so a commit through that server is indexed within seconds. Enabling the index marks the entry, so the scheduler starts the backfill within one maintenance interval. Queries don't schedule any work.

A query-only server doesn't build indexes, and it rejects index mutations. No grep operation lists namespaces. The scheduler's round lists them from the store, and on a server that builds the index and sends jobs, it opens the session of each namespace whose due report shows index work, so the session's index step builds it.

Embedded CLI profiles don't run any index work after a write. `loonfs maintenance index enable` captures a target sequence and runs bounded steps, chosen the same way as the scheduler's, until the index reaches it. Later writes to the namespace don't extend that target. The command has these options:

- `--no-wait` returns after the index is enabled.
- `--max-steps` and `--deadline-ms` limit the wait. When either one runs out, the command prints its progress and exits with a nonzero status.

The writer can refuse to install a step's change, as it refuses any build result. When another publication changed the index's entry first, the next step plans from that entry. Any other refusal (an output segment that the store returns without a checksum, for example) would refuse every later step the same way, so the command fails with the refusal, as the scheduler's index step does.

Running the command again brings an index that has fallen behind up to the namespace head.

Building and reorganizing the index don't collect garbage. Grep garbage collection is a separate call (see [Grep garbage collection](#grep-garbage-collection)).

## Reorganization

Reorganization rewrites a window of the index's runs into one run. Reorganization picks the window by the sizes of the runs, with the rule that metadata compaction uses (see [Compaction windows](../specs/format.md#102-compaction-windows)). A run's size is the stored bytes of its segments. A reorganization unions its inputs, so the runs have no order of their own, and grep orders them by size alone, from the largest to the smallest. A window that includes the largest run prunes values that the namespace no longer retains, and writes a base-level run. Any other window doesn't prune and writes a delta-level run, as build steps do.

A reorganization starts when a window is due. By default, that's four runs of similar size (each at most four times the smallest of them), or eight runs of any level when no four runs are similar. In the second case, the window starts with the two smallest runs and adds each next larger run while that run is at most four times the size of the runs already in the window, so the number of runs drops by at least one. The scheduler and the CLI run a reorganization step instead of a build step whenever a reorganization is in progress or a window is due, so the index has at most eight runs while it's behind a writer. Every build step looks up its content values' `texts` rows in the index's segments, so a build step's cost grows with the number of runs. A reorganization that waited for a build step to find the index up to date might never run while a writer keeps committing, and the build steps would keep getting slower.

The run counts are of logical runs, not physical segments. Every build step that writes rows adds one run for its batch, whose `run_no` is one above the largest run number in the pending entry. A run can contain several segments, and it still counts as one run toward reorganization. Separate backfill batches stay separate runs, even though they share the same captured target sequence.

Picking windows by size means that a run is rewritten about once for each fourfold growth of the index, so the cost of a reorganization follows the size of the runs that it merges. The largest run is rewritten when the other runs have grown to about a quarter of its size (for example, a 1 GiB run joins a tier once three other runs are each at least 256 MiB, and it joins the window at the run limit once the smaller runs in that window total at least 256 MiB). A namespace with a large index and steady small writes merges its small runs among themselves, and doesn't rewrite the largest run for each batch of them. The rule has two costs. A query and a build step read up to eight runs (plus the output of a reorganization in progress), and values that the namespace no longer retains stay in the index until a reorganization includes the largest run, because only that reorganization drops them (see [Old postings](#old-postings)).

### Processing a reorganization in steps

A reorganization first records the exact set of input segments that it will rewrite. It then scans the gram key space in steps that each process a bounded number of rows. Each step writes output segments at the reorganization's output level and records its progress in the pending entry.

Until the scan completes, both the inputs and the completed outputs stay referenced and visible to queries. Segments published after the reorganization selected its inputs aren't part of that reorganization, and they stay referenced when it completes. The final step removes the selected inputs, and keeps the completed outputs and the unrelated segments.

The row budget can be exceeded for rows with equal keys. All the rows with the same key are processed together before the cursor moves past that key.

Grep's entry records each run's `level` (`0` for a delta run, `1` for a base run that a pruning reorganization wrote) and `run_no`. An in-progress reorganization records its `output_level`, its `output_run_no` (which grep assigns when the reorganization starts, and which doesn't change after that), its selected inputs, its outputs, and its cursor. A replacement worker resumes from the last entry that was published successfully.

Why can queries see both the inputs and the outputs? A reorganization's output has no posting that its inputs lack, and readers take the union of the batches, so a posting that appears twice doesn't cause a missed candidate. This isn't a general rule for replacing metadata rows that have different retention semantics.

Why aren't rows with equal keys split across steps? If a step split that group and recorded an exclusive last-key cursor, a resumed reorganization could skip the group's remaining rows.

### Old postings

A base-level reorganization drops the postings of a content value that no retained revision references, as [Pruning the index](grep-across-a-pool.md#pruning-the-index) describes.

## Queries

This section describes how a grep query runs.

To run a query, the serving deployment must advertise the query capability, and the namespace must have a usable grep index. Advertising the capability doesn't show that backfill is complete for every namespace.

The endpoint is `GET /v0/namespaces/{ns}/grep`. A request includes the pattern, case sensitivity, an optional path scope, and an optional cursor. It can also set two flags:

- `allow_scan` allows a bounded scan for a pattern that grams can't narrow.
- `allow_stale` allows indexed-only results when the unindexed tail can't be scanned within the applicable budget.

Patterns use the Rust `regex` dialect, without backreferences or lookaround. The planner must interpret the pattern syntax the same way as the final verifier.

### Planning

The planner derives constraints that every match must satisfy. It represents the plan as an AND of sets of alternative grams, so a candidate must contain at least one gram from every set.

For concatenated literal text, the planner can intersect the required trigrams directly. For alternatives, the constraints must keep every branch that could match. When the planner can't establish a constraint safely, it leaves the constraint out. Fewer constraints produce more candidates, but they don't cause valid matches to be missed.

Grams folded to ASCII lowercase work well for common case-insensitive patterns. A non-ASCII case alternative might not map to the same indexed bytes, so the planner must weaken that constraint instead of assuming that the index implements Unicode case folding.

By default, LoonFS rejects a valid pattern that has no useful required grams (such as `.*` or a single character) as unindexable. With `allow_scan`, it runs an explicitly bounded scan instead. A syntax error and a valid pattern that can't be indexed are different outcomes.

### Candidate selection and verification

Each page of results uses one read view, and [Querying](grep-across-a-pool.md#querying) describes how the query turns posting batches into candidate files, checks each file against that read view, and verifies the content.

Path-prefix filtering applies to the resolved path, not to a path cached when the posting was created. The response contains line-oriented matches, not a streaming file response.

Each match identifies the inode, the revision, the derived absolute path, the line number (starting at 1), the byte offset, and the matching line. A line longer than 512 bytes is truncated, and `line_truncated` shows that it was. Matches are ordered by content value, then inode, then byte offset.

### Pagination

A page is limited by its match limit and by two candidate budgets, one for the files it examines and one for the values it verifies ([Querying](grep-across-a-pool.md#querying)).

The continuation cursor records the scan's progress, including candidates that produced no matches, not just the last match that was returned. It's bound to the request fields that select results (the pattern, the case flag, the path scope, `allow_scan`, and `allow_stale`), and a request that reuses it with different values for those fields is rejected.

Each page reports the namespace `head_seq` that it used. Every later page reads the namespace at the first page's `head_seq`, which the cursor records, so a search across several pages reads one consistent view ([`GET /grep`](../specs/api.md#618-get-grep)).

Why does a page need candidate budgets as well as a match limit? A pattern with many false-positive candidates produces few matches, and it must not trigger an unlimited content scan just because of that.

## Freshness and the unindexed tail

This section describes how a query covers revisions that the index doesn't include yet.

At a completed watermark, the index contains the postings needed for eligible revisions through that boundary. The query lists the revisions after the watermark, up to the head of its read view, from the change feed, and checks them exhaustively with the same eligibility rule and verifier. A partly indexed commit must be handled according to its event cursor, not assumed to be complete because of its sequence.

For example, an index completed through sequence 100 can still return a current result at head 103, because the query also checks the new revisions from commits 101 to 103. A metadata-only rename in that range changes a result's path through the read view, without needing a new content posting.

If the tail is larger than the query's budget:

- By default, the query fails with an `index_lagging` error.
- With `allow_stale`, the server can return indexed-only results and report `tail_scanned: false`, along with the index and head positions. Stale results still go through visibility checks and content verification, but they might leave out eligible revisions that aren't indexed yet.

If the tail's change history is below the retention floor, the query returns `below_retention_floor`, with or without `allow_stale`. The worker's next step rebuilds the index from a new backfill, and the rebuild keeps the index's segments, so it reads only the values that they don't record.

Index maintenance reduces this gap when it runs. Core backpressure on the WAL tail doesn't limit grep lag by itself, because metadata can be folded while grep maintenance is still behind. When the gap is too large, the query's tail budget and the explicit stale-result option determine what happens.

## Grep garbage collection

Core garbage collection collects grep segments under the segment rule that it applies to metadata segments. A segment stays while the current manifest or a manifest that a snapshot keeps lists it in grep's entry, including the inputs and outputs of an in-progress reorganization, and an unlisted segment is deleted once it's more than 24 hours old. The `gc` result counts the deleted segments in `deleted.extension_segments`. A run that lost its publication, or that stopped before it published, leaves its segments unlisted, and a later collection deletes them. Disabling the index and deleting the namespace empty the entry's runs, so the index's segments become unlisted too.

## Costs and defaults

The index has three main costs:

- reading content to build the index,
- reading and rewriting posting segments during reorganization, and
- reading candidate content during queries.

A pattern's selectivity determines how much of the last cost can be avoided.

Each eligible revision is read and tokenized during its build attempt, and retries and restarted backfills can repeat that work. The build budgets limit one invocation, not the total work needed to index an arbitrarily large namespace.

These distinctions matter for compatibility and tuning:

| Category | Rules or settings |
| --- | --- |
| Versioned search semantics | ASCII-folded byte trigrams, the eligibility cap and sample rule, posting keys, and the packed posting encoding. |
| Build defaults | 256 files or 64 MiB per step. |
| Reorganization defaults | Four runs of similar size, or eight runs of any level, per trigger, at most eight input runs, and a bounded row target for each step. |
| Posting writer target | About 256 postings per row. |
| Serving limits | Match count, candidate verification, matching-line length, content-read concurrency, and unindexed-tail budgets. |

Writer targets and serving budgets don't change how stored postings are interpreted. A change to tokenization or eligibility needs a new version and a rebuild strategy. Because the index can be rebuilt, its derived state can be replaced, but that doesn't make a large rebuild inexpensive.
