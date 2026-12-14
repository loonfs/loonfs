# Inline small content

A commit can include the bytes of a small file in its WAL object. The bytes become durable and visible in one conditional write, and the next fold writes them to the [inline extent](../specs/glossary.md#inline-extent) of the file's layout row, or to an ordinary content object once that inline extent would pass the threshold. Inline writes are enabled by default for files up to 64 KiB.

The storage format defines the durable rules:

- [File contents and ownership](../specs/format.md#15-file-contents-and-ownership) covers durability.
- [Content verification](../specs/format.md#45-content-verification) covers reads.
- [Publishing a manifest](../specs/format.md#72-publishing-a-manifest) covers the fold.
- [WAL records](../specs/format.md#a5-wal-records) defines the record and its limits.
- [Content in a fingerprint](../specs/format.md#b2-content-in-a-fingerprint) defines the fingerprint form.

In the API specification, [Commit responses and safe retry](../specs/api.md#52-commit-responses-and-safe-retry) covers inline commits and retries. This note explains why the design takes this shape.

## Why commits carry small files

The uploaded path writes a file's bytes to a content object before the commit that references them. That order suits a large file, because the transfer can be direct, resumable, and independent of the commit. For a small file, though, those writes before the commit are most of the cost. A 1 KiB write through the uploaded path makes three object-store writes to make the bytes durable and owned, and then a fourth to commit.

These measurements replay each request sequence for a 1 KiB write on S3 `us-east-2`, with 24 interleaved rounds per sequence:

| Request sequence for a 1 KiB write | PUTs | p50 ms | p90 ms |
| --- | ---: | ---: | ---: |
| Uploaded path: session, content, completion, WAL | 4 | 289.1 | 428.8 |
| Inline path: WAL only | 1 | 58.8 | 69.9 |

The inline sequence was faster in all 24 rounds. These timings include store requests only, not writer authority, freshness checks, WAL encoding, or folding. The run is `20260917T025704Z-bench-s3-small-content-sequences` in the lab repository.

## A reference names content, not a location

An inline commit records the same `append_file_revision` delta as an uploaded commit, with an ordinary `blob_v1` reference. The reference identifies a prefix of a [chain](../specs/glossary.md#chain). A fresh chain's revision delta includes the layout of its base bytes. A same-chain append uses the chain's earlier revisions and includes no layout.

The WAL entry is a [piece](../specs/glossary.md#piece), which contains either the whole value at offset 0 or, for an append, the bytes after a prefix that's already durable. The WAL stores those bytes until a fold covers the record. A copy or a restore of a small file that has no object extent puts the file's bytes in its own commit as a new piece. A copy or a restore of a larger file, a fresh chain, or a direct download can materialize the pieces before the fold, but a same-chain append leaves them in the WAL.

Using the same reference keeps one identity for the content of one commit over its whole life. Revision rows, the change feed, and retained receipts see one reference for the bytes that one commit wrote. They can see two references for identical bytes, because each commit of inline bytes, and each copy or restore of a small file that has no object extent, starts a new chain. Readers resolve a reference through the read view and never build a content key directly, so no reader depends on the content object existing as soon as the commit is visible.

The writer draws the content ID at random when it plans the commit, as it does for staged content. A plan that's discarded and planned again draws another ID, so only the published WAL record sets the chain's ID. Every fold reads the ID from the log. A fold that writes a chain to an object draws a new span ID for each attempt, so two racing folds, or a fold that runs again after its manifest publication failed, write two span objects with the same bytes under different keys. The published manifest lists one of them, and garbage collection deletes the other under the age rules. The one content key that a retry writes again is the empty whole object of a zero-byte chain, which validation, a merge, or a direct download writes under the chain's content ID with the same (empty) bytes every time. A fold writes no whole object, because a zero-byte chain's layout row lists an empty whole extent, and no reader fetches an empty object.

Two rules follow from this:

- **One content ID has one lifecycle.** A content ID belongs to exactly one staged upload or one committed inline value, and a later attempt never reuses the ID of an earlier one, even for the same bytes. A key that's built from the content ID alone (an upload's whole object, or the empty object of a zero-byte chain) can be written by more than one writer, and the store's verified immutable write to that key is safe to retry only because every such writer supplies the same bytes. Cleaning up an expired open upload session also deletes its content without checking whether it was published, so if a staged attempt and an inline attempt shared an ID, the content could be deleted after it was committed.
- **An inline value's content ID isn't its retry identity.** The server draws a new content ID for each attempt of a hosted write, so the fingerprint identifies inline content by its bytes.

## Retry identity

This section describes how LoonFS recognizes a retried write that includes inline content.

An uploaded put is identified by the content object that it references. A caller retries it by preparing the content once, and publishing the same prepared value on every attempt.

Inline content has no object to refer to. For a hosted write, the server draws the content ID, so a client that loses the response has nothing stable to resend except the bytes. An embedded caller that prepares the same bytes again also draws a new ID, so a fingerprint built on the ID would turn a valid retry into a conflict. For both reasons, the fingerprint hashes the inline request bytes with SHA-256 and records their size, separately from the content checksum.

The identity is set when the content is prepared. Preparing content at or under the writer's threshold creates an inline prepared value, and that value keeps the inline form. If the same bytes are sent once inline and once as an uploaded object under one commit ID, they're different requests, and they conflict. A writer whose threshold changed between two attempts can run into this case.

`put_file` prepares the content and then publishes it. So if `put_file` runs again under the same commit ID, it replays the original result for content that's small enough to be inline, and it conflicts for larger content. The failure is safe in both directions, because it's a conflict, never a replay of the wrong bytes. At every size, a caller should retry with the prepared content.

## Where the writer chooses the path

The writer chooses the path once, when the content is prepared: content at or under the threshold is inline, and larger content is uploaded. Every inline value then travels in its commit's WAL object. Validation can still write pending pieces, or the bytes of an inline extent, to an object for a fresh chain, or for a copy or a restore of a file that has an object extent or is over the threshold. A copy or a restore of a smaller file includes the file's bytes in its commit ([Copies and restores](../specs/format.md#copies-and-restores)). Two limits shape publication, and [Recovery material and maintenance policy](../specs/format.md#73-recovery-material-and-maintenance-policy) in the format spec states the current rules:

- **The per-object budget.** The publisher stops adding commits to a WAL object once their inline bytes reach the budget, and the next commit starts the next object. A commit over the budget publishes in a WAL object of its own, and one commit is never split. A commit whose inline and appended bytes total more than the format's limit for one WAL object (4 MiB) is refused with `invalid_request`, as an append is.
- **The inline tail limit.** Once the unfolded tail reaches it, new commits wait for a fold at the [write stop](write-stop-wait.md).

## Reading

This section describes where readers find inline bytes before a fold.

A view replays the unfolded WAL tail into a projection of its rows, and that projection also includes the tail's inline content. So the bytes are in memory wherever the projected tail is (in the reader's tail cache, in the writer's own projection, and in the input that a fold reads). A reader that has a projected tail already downloaded those bytes while it replayed the tail, so keeping them costs memory but no requests. The existing projection budgets count them. There's no second cache, and no on-demand read of a WAL object.

A long-lived view can outlast its tail. A later fold can publish, and garbage collection can then delete the WAL objects. Rebuilding that view then fails, as it does for any stale view. There's no fallback to the folded bytes, and none is needed, because a view that still has its projection still has the bytes.

## Direct downloads

A direct download returns a presigned URL for the content object. Inline content is small, so the proxied read serves it in one request instead of two. A client can still ask for a direct download of a small file whose bytes are pieces in the WAL tail, or that a fold wrote to an inline extent.

In either case, a handle with write authority writes the bytes of the inline extent and then the chain's pending pieces into a new span object before it signs the URL, unless an object that the chain's layout lists already stores those bytes. When the file's revision needs none of the pieces, the object stores only the inline extent's bytes up to the revision's end. When it needs some of them, the object stores every pending piece of the chain, including pieces after the revision's end, and the URL's range takes only the revision's bytes ([Content verification](../specs/format.md#45-content-verification)). The object stores no other bytes, and the URL's other ranges are the objects that the layout lists. No layout lists the download's object, so if a download also copied the layout's earlier extents into its object, every later download would copy them again. A later fold writes the pieces again to an inline extent or its own span object, and another download writes its own span object. Garbage collection deletes the download's object under the age rules once no pieces in the WAL tail refer to the chain, because those pieces root every object of the chain (see [Content roots](../specs/format.md#119-content-roots)). A layout with no extents roots no object. A deployment that can't write content objects returns `content_not_materialized` for such a file, and for a file in an inline extent it does so after the fold too.

## Folding

This section describes how a fold writes inline bytes to inline extents and content objects.

Before it publishes the manifest, a fold writes every piece in its range to an inline extent or to an immutable content object, unless a layout from a commit in its tail already covers the chain's pieces, as [Inline extents and objects](../specs/format.md#inline-extents-and-objects) describes. A chain's new bytes join the inline extent of the chain's new layout row while that inline extent stays within the folding runtime's threshold, and otherwise the fold writes the inline extent's bytes and the new bytes to a content object. Each such fold rewrites the chain's whole inline extent in the new layout row, and an older layout row keeps its own copy of its inline extent until a compaction drops the older row. The chain's own layout lists the objects that store its earlier bytes. A fresh chain's revision delta includes the base's extents, cut to the base size. Validation first writes any pending base pieces through the fold's materialization. The fresh chain shares the returned extents, and includes only its appended bytes as pieces. Copies and restores that keep their source's reference also include complete layouts, so they can still be read after the source chain's layout row is removed. A commit's layout has no inline extent, so when the source's bytes include pending pieces or an inline extent, validation first writes those bytes to a span object that the copy's layout lists, and a fold that then covers the source's pieces writes nothing for the chain. A copy or a restore of a small file that has no object extent includes its bytes as a piece of a new chain instead.

When the fold writes a chain to an object, it writes a span object according to the rules in [Publishing a manifest](../specs/format.md#72-publishing-a-manifest). It combines the chain's own last extents by the doubling rule, and it writes every extent with one assembly call. It also combines the shared base extents that take the whole of their objects when the fold runs in the chain's creator. If more than 32 combinable extents would remain, it keeps the longest prefix in which each extent is at least as long as everything after it, and assembles the extents after that prefix. For an append, the fold combines the base reference's checksum with the checksum of the appended bytes. Every reference uses the store's checksum algorithm (see [Required operations](../specs/format.md#31-required-operations)).

The storage adapter chooses how to produce the object. Below its single-request threshold, it reads the sources and the tail in bounded chunks, and creates the object with one request. Above that threshold, the provider copies what it can, and the adapter reads the rest. An adapter buffers at most one part window or one read chunk.

Each content object that a fold, validation, a merge, or a direct download writes takes one content-write permit from `ExecutionBudget` (32 permits by default), and each upload that stages a caller's bytes takes one upload-write permit (also 32 by default). The two limits bound how many content writes of each kind run at once. Uploads have permits of their own because a streamed upload keeps its permit while it waits for the caller's body. With one shared pool, uploads waiting for slow callers could take every permit and leave a fold or a commit waiting for them. Content writes run with bounded concurrency after the fold's publication budget starts, and the fold checks the budget when they return.

A fold's objects stay [rooted](../specs/glossary.md#content-root) while a fold can still need them. The unfolded tail refers to its pieces, and to the extents in its layout rows. After folding, a rooted manifest's revisions refer to the layouts whose extents keep those objects (see [Content roots](../specs/format.md#119-content-roots)). A fold that crashes, exceeds its budget, or loses the manifest race leaves span objects that no layout lists, and garbage collection deletes them under the age rules. The next fold writes the pieces again, to inline extents or new span objects. A span object's key is new for each write, so a key that's already occupied by different bytes is corruption, and the fold stops without publishing.

A fold can pause between reading a tail and writing its content, and the namespace can be deleted and swept in the meantime. A fold call reads a fresh manifest, but a writer's own fold starts from its retained view, and neither one checks its publication budget until its content writes return. So a content object can be written after a collection lists the content prefix. It's found the same way as a late upload, because every later collection of the namespace's [pool](../specs/glossary.md#pool) lists the pool's content prefix again, including after the namespace is retired (see [Content roots](../specs/format.md#119-content-roots)).

A fold becomes due when the unfolded tail reaches 256 WAL objects, when its WAL bytes reach 8 MiB, when its inline content bytes reach a quarter of the inline tail limit (8 MiB at the default limit of 32 MiB), or when the tail's oldest commit reaches the [fold age](../specs/glossary.md#fold-age) (`fold_age_ms`, 15 minutes by default), as [Folding and compacting a namespace](maintenance-hosting.md#folding-and-compacting-a-namespace) describes.

Why is there a byte trigger? It limits how much a cold reader has to download to replay a tail. The trigger counts WAL bytes, and the pieces are part of those bytes, so a tail of inline content folds at the same size as any other tail. The WAL bytes are compressed, though, and a writer keeps the decoded pieces in memory, so a tail whose pieces compress well also folds once its decoded inline bytes reach that trigger.

## Collection

Garbage collection has no separate object family for inline content. It deletes the data WAL objects at or below `folded_wal_no`, and the fold writes inline bytes to inline extents or content objects before it publishes that boundary.

A content object that a fold or an early direct download wrote is collected like any other content object. The unfolded WAL tail refers to it until a manifest covers it, and a rooted manifest's revisions refer to it after that. Upload sessions aren't involved in an inline write. A rejected or interrupted publication can leave a materialized extent behind, and garbage collection removes it after the grace window once no root refers to it.

## Costs

Inline content has these costs:

- A cold reader replays a tail that can contain MiB of data instead of tens of KiB. Metadata-only operations pay this cost too, because a cold stat or listing replays the same tail. The byte trigger limits it.
- Commits share WAL objects. Inline bytes make an object larger and its PUT slower, and every commit in the batch waits, including commits with no content. This is why the per-object budget is small.
- A fold does more work. It writes the tail's small files to the inline extents of their layout rows, and writes a content object for each chain whose inline extent would pass the threshold. A fresh chain, or a copy or restore of a file with an object extent or over the threshold, that needs pending bytes, or the bytes of an inline extent, moves their content write into validation.
- A WAL object stores a second copy of small content until it's folded and collected.
- A direct download, a fresh chain, or a copy or restore of a file with an object extent or over the threshold can write pending bytes before the fold. Same-chain appends write only the WAL.
- A copy or a restore of a small file that has no object extent stores the file's bytes again, in its commit's WAL object and then in the inline extent of its own chain's layout row. The commit queue charges each copy and restore the threshold, so a WAL object holds fewer copies than it could.
- The fingerprint contract has a second content form, with its own pinned test vectors.
- Inlining is a writer policy. With a threshold of 0, LoonFS uploads every nonempty file, and appended bytes stay in the WAL until a fold.

## Threshold measurements

The defaults come from a lab experiment that compared thresholds of 1, 4, 16, and 64 KiB with the uploaded path. At p50, every size was at least three times faster than the uploaded path. The experiment stops at 64 KiB because small-object PUT latency is flat up to about that size. At 64 KiB, warm writes were three times faster at p50 and twice as fast at p90, and the read after a write made no content request.

Cold-stat time and fold time grew with the tail. The tails in this table were made of 4 KiB files, and the cold-stat times are compared with a folded namespace:

| Unfolded tail | Added to a cold stat | Time to fold |
| --- | ---: | ---: |
| 2 MiB | about 0.45 s | about 3 s |
| 8 MiB | about 1.0 s | about 7 s |
| 32 MiB | about 2.6 s | about 19 s |

The fold's byte trigger is 8 MiB of WAL bytes, and in this table an 8 MiB tail adds about 1.0 s to a cold stat. The experiment's write-up is `analysis/inline-content-sweep-20260918.md` in the lab repository.

## Alternatives considered

- **Keep values in segments.** Small reads wouldn't need a content object at all. But every compaction of the revisions family rewrites the revisions it keeps, so it would rewrite file bytes too. Metadata blocks would fill with payloads, which would slow down path resolution and listing, and direct downloads would still need an object. A fold keeps a chain's recent bytes in the inline extent of its layout row, up to the threshold (see [Inline extents and objects](../specs/format.md#inline-extents-and-objects)). Layout rows are in a family of their own, so revision compactions and path resolution don't read those bytes.
- **A new content reference kind.** One revision would have two references over time, an inline kind in the log and `blob_v1` in segments. Fingerprints, retries, the change feed, and content equality checks would all need to treat the two as equal. A reference that identifies logical content, with its location resolved separately, avoids this.
- **Deriving the content ID from the commit ID and operation index.** A retry would then build the same reference, but the scheme is unsound. The fingerprint leaves out the checksum because a fresh ID already ties the reference to one set of bytes. With a derived ID, a second request under the same commit ID, with different bytes of the same length, would have an equal fingerprint and replay the first receipt. A commit ID can also be reused after its receipt is reclaimed while the revision it wrote is kept, so one immutable key could be asked to store two different contents.

  Adding the payload digest to the derivation solves both problems, but it still lets a staged attempt and an inline attempt share one object, and that object would then have two cleanup lifecycles.
- **Payload identity for every put that supplies bytes.** A rerun of `put_file` would then replay at any size. But this reverses the rule that a put is identified by its content object, and the benefit is small. A rerun of a large write would upload everything again before it found its receipt, and prepared content already avoids that. It would also split the two Rust interfaces, because the server never sees the bytes of a direct upload, so it couldn't fingerprint a hosted large write the same way.
- **Content IDs drawn by the client for hosted inline writes.** A resent request would include the same ID, so the reference form could stay the only form. But the server couldn't check that no open upload session uses the ID, so the one-lifecycle rule would depend on every client being correct. A wrong ID could stop a fold, or let an expired session's cleanup delete committed content.
- **A separate payload section in the WAL object.** Metadata readers could skip inline bytes by reading a range, which would remove the cold-replay and change-feed costs. But it needs a second framing layer, with its own integrity check.
- **Packing a fold's values into one object.** A fold would make one write instead of one per value. But a base compaction can remove revisions at or below the retention floor, so a pack could become partly dead, and reclaiming its space would need a rewrite. Packing would also change reference resolution and direct downloads.
