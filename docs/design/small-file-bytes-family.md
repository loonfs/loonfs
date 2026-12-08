# Small-file bytes family

This note proposes a change to where LoonFS stores the bytes of small files once a [fold](../specs/glossary.md#fold) has covered them. Today a fold writes every small file that a commit included inline to a content object of its own. With this change, a fold stores the complete bytes of a small whole file as a row in a new metadata row family, so a fold writes a few metadata segments where it wrote thousands of content objects, and LoonFS serves a read of a small file from a segment block without a content request. Files that are appended to stay on today's path. The design adds no setting. A fold stores a whole file as a row when the file is no larger than the writer's inline threshold.

[Inline small content](inline-small-content.md) describes the inline path that this design extends. The design would change these parts of the storage format:

- [File contents and ownership](../specs/format.md#15-file-contents-and-ownership) and [Content verification](../specs/format.md#45-content-verification): where a reader finds a chain's bytes and its creator.
- [Row families](../specs/format.md#19-row-families), [Metadata rows and row keys](../specs/format.md#a6-metadata-rows-and-row-keys), and [Row retention during a base compaction](../specs/format.md#103-row-retention-during-a-base-compaction): the new family, its group, and its retention.
- [Operations and WAL deltas](../specs/format.md#66-operations-and-wal-deltas): how an append finds the chain's creator, and what validation writes for a new chain whose base is a row.
- [Publishing a manifest](../specs/format.md#72-publishing-a-manifest): which chains a fold stores as rows, and how a fold extends a chain stored as a row.
- [WAL records](../specs/format.md#a5-wal-records) and [Content roots](../specs/format.md#119-content-roots): a copy or a restore of a chain stored as a row includes no layout.
- [Cross-namespace copies and moves](../specs/format.md#97-cross-namespace-copies-and-moves): what a merge writes for a chain stored as a row.

In the API specification, [Download transport](../specs/api.md#610-download-transport) would change for small files stored as rows.

## What small files cost a fold today

This section describes the requests a fold makes for small files, and what they cost in the lab.

A WAL object can't be deleted until a fold has written its pieces somewhere else, so every small file that a commit includes inline is written a second time at its fold. The fold writes each chain in its tail to a content object of its own, 32 chains at a time (`STORE_WRITES_IN_FLIGHT`, within the process's budget of 32 content writes), and then it writes the metadata segments and publishes the manifest. A content write that combines no earlier extents (which includes every new small file) is one conditional PUT below 8 MiB. So a fold of 4,000 small files makes about 4,000 PUTs, followed by a few more for its segments and its manifest. Each of those content objects also costs a layout row, an entry in the listing that every collection makes, and a GET on a cold read of the file.

The lab's use-case workloads at their 100k tier (three workloads, each on a namespace of 100,000 files and directories) show how much of a write-heavy phase those writes are. These figures are from run `20261020T014302Z` in the lab repository, at LoonFS commit `8e4c5c3a7`, on a host in the bucket's region:

| Phase | PUTs | WAL objects | Segments | Manifests | Content objects and upload records |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sandbox install: 50,000 files, 99% of them at most 64 KiB | 64,862 | 441 | 356 | 95 | 63,970 (99%) |
| Agent turns: 2,000 sessions, 236,250 calls | 146,251 | 7,825 | 2,153 | 603 | 135,670 (93%) |

The install's 12 writer folds (the folds that the writer session starts when its tail reaches a fold trigger) wrote about 5,000 content objects each, and the phase ended with a 9.5 s wait for its last fold. In the agent turns phase, 110,000 of the calls replace a whole small file (a 1 KiB state file on every turn, and a 6 KiB memory file on every tenth turn). Each replacement starts a new chain, so each one became a content object at its fold. The rest of the phase's content writes are for transcripts and subagent logs that are appended to. This design leaves those on today's path, along with the phase's 20,939 HEAD requests (about 118 per fold), which a fold sends for the earlier extents that it combines into an appended chain's new extent.

Storing small values in the data blocks of sorted segments, instead of in objects of their own, lets a fold or a compaction write a few large objects, however many values they contain. This design applies that idea to small whole files.

Why not raise the fold's write concurrency instead? More writes in flight make a fold finish sooner, but each file still costs a request, an object that garbage collection lists, and a GET on a cold read.

## Bytes rows

This section defines the new row family and the chains that a fold stores in it.

A "bytes row" stores the complete bytes of one [chain](../specs/glossary.md#chain), from offset 0. Bytes rows make up a new metadata row family, the "small-file bytes family" (`small_file_bytes`):

| Field | Meaning |
| --- | --- |
| `content_id` | The chain's content ID. |
| `committed_seq` | The sequence number of the commit that included the bytes. |
| `creator_namespace_id` | The chain's [creator](../specs/glossary.md#chain-creator), which is the namespace whose WAL object started the chain. |
| `bytes` | The chain's bytes. |

The row key is `small-file-bytes-{content_id_body}`, and the filter key is the complete row key. A namespace has at most one bytes row for each content ID, because a whole value at offset 0 is in the WAL once, in the commit that started the chain. So, as for any family, a compaction that finds the same key in two of its input runs reports corruption. A row stores no size or checksum, because a reader checks the bytes against the reference it's reading, as it does for a content object.

The row records the creator for the same reason a layout does. Only a chain's creator extends the chain in place, and LoonFS reads the creator from the chain's record to check whether an append can extend the chain (see [Operations and WAL deltas](../specs/format.md#66-operations-and-wal-deltas)). Today a chain without a layout row exists only in the namespace's own unfolded tail, so LoonFS treats such a chain as the namespace's own when it validates an append. A fork inherits its source's bytes rows, so if a row didn't record the creator, the fork would extend its source's chain in place.

A fold stores a chain as a bytes row when all of these are true:

- The tail's pieces for the chain start at offset 0, so the tail includes the chain's whole value.
- Every reference to the chain in the tail has the same size, so nothing in the tail appends to the chain.
- That size is at most the folding runtime's inline threshold (`inline_content_threshold_bytes`, 64 KiB by default).

The fold writes every other chain to content objects, as it does today. A zero-byte value qualifies too, so a fold writes an empty bytes row instead of an empty object. A writer whose inline threshold is 0 includes no file bytes in its commits, so its folds store no file bytes in rows (an empty file still becomes an empty row).

For example, suppose one fold covers four commits: a put of `a.js` (900 bytes), a put of `b.js` (40 KiB), an upload of `c.png` (200 KiB), and an append of 10 bytes to `a.js`. The fold stores `b.js` as a bytes row. It writes `a.js` to a content object, because the tail appends to its chain, and `c.png` already has a content object from its upload.

The family joins the `content_layouts` [family group](../specs/glossary.md#family-group). The group's retention rule becomes:

| Family | Rows kept or removed |
| --- | --- |
| `content_layouts`, `small_file_bytes` | Keep the first layout row for each content ID, ordered by longest layout and then newest commit. Keep every bytes row. In a base compaction, drop both families' rows for chains that aren't in the basis's revision filter. |

Why key a bytes row by content ID, and not by the revision that wrote it? A reference identifies content, and several revisions can refer to one chain. A copy reuses its source's reference on another inode, and a restore reuses an older revision's reference. If a bytes row were keyed by one revision, a read of any other revision that refers to the chain couldn't find the row, and a base compaction of that revision's file would remove the row while the copy still refers to the chain. Some reads also start from a reference with no revision at all, such as the administrator's bare content reference read and the check of whether a namespace has published a reference. Today these find a chain through its layout row, which is keyed by content ID, so a bytes row keyed the same way is found the same way.

Why is the family in the layouts group? A bytes row does the job of a chain's layout row (it records where the chain's bytes are and who created the chain), it's keyed by the same content ID, and it needs the same retention rule, which already exists. A base compaction of the group scans the basis's revisions once and drops the chains that none of those revisions refer to, so one scan serves both families. Garbage collection's content scan reads only `content_layouts` segments, so bytes rows add nothing to a collection.

## Folding

This section describes how a fold writes bytes rows, and what a later fold does when a chain stored as a bytes row is appended to.

A fold works as [Publishing a manifest](../specs/format.md#72-publishing-a-manifest) describes, except that it writes no content object for a chain that it stores as a bytes row. It checks each whole value's checksum against its reference before it writes the row, as it does before it writes an object today, and it adds the bytes rows to its delta run along with its other rows. The fold starts a new segment at the usual targets (8 MiB or 65,536 rows), so a fold of 4,000 files of 4 KiB writes two or three segments of the small-file bytes family where it wrote 4,000 content objects. A fork's first fold, which folds its source's tail, follows the same rule, and its bytes rows record the source as the creator.

A same-chain append to a chain stored as a bytes row works as it does today. The commit includes the appended bytes as a piece, and validation writes nothing. At the next fold, the chain has a bytes row in the basis and pieces in the tail. The fold writes the row's bytes followed by the pieces as the chain's first content object (a span from offset 0 to the newest reference's size), and it writes a layout row that lists that object. This fold sends one PUT for the chain and no HEAD, because the earlier bytes come from the row, not from an object. From then on, the doubling rule applies as it does to any appended chain. The bytes row stays as long as a revision refers to the chain.

Why does an append move the chain to content objects, instead of writing a longer bytes row? An append can add up to 256 KiB, and a chain can grow without limit, so a growing chain kept in rows would write its whole value again at every fold.

Why does a fold read its own runtime's inline threshold, and not a namespace property? Like the inline threshold's effect on commits, the form that a fold picks for a chain changes how much the fold writes and how a read is served, not what a read returns. Each process that folds a namespace can have a different threshold, and the threshold can change between two folds, so one namespace can have small files in both forms (bytes rows and content objects), and a snapshot or a fork can keep both forms readable long after the threshold changed. Changing the threshold moves no file's bytes. Rows that earlier folds wrote stay while revisions refer to their chains, and content objects stay as they are, because no fold or compaction rewrites a chain that's already in objects. A namespace property would have to be changed with a publication and checked by every fold, and it still couldn't move the files that earlier folds wrote. That's why each folded chain has its own record (a layout row or a bytes row) of where its bytes are, and a read follows that record, not the threshold.

## Reading

This section describes where a reader finds a small file's bytes.

Every folded chain has its own record in the layouts group, and a read follows that record, not the inline threshold or the file's size. A reader resolves a chain by probing the filters of both families for its content ID and reading the record that it finds. If it finds neither while the reference has a nonzero folded prefix, it reports corruption. A layout row lists the chain's content objects, and a bytes row contains the chain's bytes. In either case, the tail's pieces come after the folded bytes, as they do today. The table in [Content verification](../specs/format.md#45-content-verification) becomes:

| Condition | Where the reader reads the bytes |
| --- | --- |
| The tail has pieces at or below the reference's size | The chain's layout, or else its bytes row, up to the lowest tail offset, and then the pieces, up to the reference's size. |
| No pieces cover the reference | The chain's layout, or else its bytes row, up to the reference's size. |
| Zero bytes, and no pieces | Nowhere. The reader verifies the empty value without a request. |
| A nonzero folded prefix with neither a layout nor a bytes row | Nowhere. The reader reports corruption, identifying the content ID. |

A chain has both records once it's appended in place, and the reader then uses the layout. Both records store the same bytes for the row's length, so either is correct, and preferring the layout means that every reader makes the same choice.

A cold read of a folded small file reads one data block of the small-file bytes family, as [What a read fetches](block-cache.md#what-a-read-fetches) describes. Today it reads a data block of the layouts family and then the content object. When the segments' filter and index blocks are already cached, that's one GET where today there are up to two. A warm read sends none in either design. The [block cache](block-cache.md) keeps the family's blocks under the segment budget, like every other segment block.

Why doesn't the reader choose by the file's size or by the threshold? A small file can be in a content object for several reasons. An upload is never stored as a bytes row, a writer with a lower threshold writes small files to objects, an appended chain has a layout, and a fork inherits whatever its source stored. The threshold can also differ between processes and change over time. The chain's own record is the reliable signal, and finding it costs a filter probe in each of the two families, which usually needs no request.

## Copies, restores, and new chains

This section describes how a copy, a restore, or an append that starts a new chain gets the bytes of a chain that's stored as a bytes row.

Today a copy, a restore, or a new chain includes a layout for the bytes it needs, and validation first writes any pending pieces to content objects. A bytes row has no object for a layout to list, so two cases change:

- **Copies and restores.** A copy or a restore of a chain stored as a bytes row reuses the reference, and its delta includes neither a layout nor pieces. The chain's bytes row stays in place, because retention keeps it while a revision refers to the chain, and the source revision stays in the namespace's metadata until the copy or restore is folded. A copy's source is the file's current revision, and a restore's source is above the writer's retention floor or is the file's newest revision at or below it, so retention keeps both. A floor advance folds every commit validated against the old floor before it publishes the new floor (see [The expired-deletion invariant](../specs/format.md#the-expired-deletion-invariant) and [Row retention during a base compaction](../specs/format.md#103-row-retention-during-a-base-compaction)), so the copy's or restore's own revision is in the basis of any compaction that could drop the source's revision. A fork that restores a file it inherited finds the bytes row in the runs it inherited, and its own retention keeps the row the same way. The WAL decoder doesn't read the small-file bytes family, so for these deltas, the rule that a delta without pieces needs a layout moves from the decoder into validation, which checks that the chain has a layout row or a bytes row.
- **New chains.** An append that starts a new chain from a base stored as a bytes row works as one from a base with pending pieces. Validation writes the base's bytes from the row to one new span object of the base's chain, and the delta includes that layout, with this namespace as the new chain's creator. A namespace that didn't create the base's chain writes the span object without combining it with anything, as it does for pieces today. The append itself is a piece at the base's size, so no WAL rule changes. This costs one PUT on the commit path for an append to an earlier revision of a small file, or to a small file that a fork inherited. An append by the chain's creator to the chain's newest revision extends the chain in place, as [Folding](#folding) describes, and writes nothing in validation.

Why doesn't a copy include the bytes as a piece? A copy of a directory tree is one request, so including every file's bytes would fill the commit's inline budget (1 MiB by default) after a few hundred files, and the rest would fall back to one content write per file in validation, where today a copy of folded files writes none. A restore follows the same rule as a copy, because retention protects its source in the same way.

## Merges

This section describes how a [merge](../specs/glossary.md#merge) brings a reference whose bytes are in a bytes row.

A merge commits into a namespace that has none of the fork's rows, so it includes a layout for every reference that it brings from the fork (see [Cross-namespace copies and moves](../specs/format.md#97-cross-namespace-copies-and-moves)). For a chain whose bytes are still pieces in the fork's tail, the merge writes them to one new span object today. A chain stored as a bytes row in the fork's view works the same way. The merge writes the row's bytes, followed by any pieces in the fork's tail, to one new span object of the chain, without combining it with the chain's other extents, and its layout records the chain's creator from the row. A rebase's replay commit is a merge, so it does the same.

This costs one PUT for each chain stored as a bytes row that a merge brings, where a merge of folded files writes no content today. The merge's writes run `STORE_WRITES_IN_FLIGHT` at a time, as they do for pieces. A merge of 4,000 small files that the fork folded into bytes rows writes 4,000 span objects, which is the cost that the fork's folds saved.

## Direct downloads

This section describes how LoonFS returns a presigned download URL for a small file stored as a bytes row.

A presigned download URL is signed for an object, and a bytes row isn't an object. For a reference whose chain is stored as a bytes row, a download request writes the row's bytes (and any pieces in the tail) to a new span object of the chain, using one content-write permit, and then signs that object. This is what a download request does today for a value whose bytes are pieces in the tail (see [Inline small content](inline-small-content.md#direct-downloads)). Each request writes its own object and never reuses one, so no layout lists the object, and garbage collection deletes it once it's older than the [grace window](../specs/glossary.md#grace-window) (24 hours). A URL expires after 15 minutes, so no URL outlives its object. A namespace that didn't create the chain writes the object the same way, as it does for pieces. If the deployment can't write objects, the download request returns `content_not_materialized`, and the client reads the file through the proxied route, which serves any small file in one request.

## Collection and retirement

This section describes how garbage collection and retirement remove bytes rows.

A bytes row is metadata, so garbage collection has no object to delete for it. The layouts group's retention keeps the row while a revision refers to its chain, and garbage collection deletes the row's segments under the segment rules in [Candidate and age rules](../specs/format.md#113-candidate-and-age-rules). User snapshots and fork snapshots keep bytes rows the same way they keep every other row of the manifests they protect. A small file stored as a bytes row has no layout row and no content object, so each collection lists fewer objects and scans fewer layout rows.

Retirement needs no new step. A retired namespace has no roots, so later collections of the namespace delete every segment under its prefix, the small-file bytes family's segments included, under the ordinary age rules (see [Retiring an eligible tombstone](../specs/format.md#118-retiring-an-eligible-tombstone)). No retirement deletes content, so a retired namespace's large files stay under its pool's prefix, and the pool's collections delete them once no member refers to them. A fork snapshot keeps its source from retiring, so no fork that's still active reads a deleted segment.

## Reasons against keeping values in segments

[Inline small content](inline-small-content.md#alternatives-considered) lists four reasons for writing small values out at the fold instead of keeping them in segments. This design addresses each one:

- **Compaction rewrites the bytes.** Compaction does rewrite bytes rows, but in the layouts group, not the revisions group, so a compaction of the revisions that stats and listings read doesn't touch the bytes. The layouts group rewrites each byte about once each time the run that contains it grows four times, and [Costs](#costs) estimates what that adds up to.
- **Metadata blocks fill with payloads.** Bytes rows have their own family, so their segments, blocks, and filters are separate. Path resolution, stats, and listings read other families, so none of them reads a bytes row. Blocks of bytes rows and other metadata blocks meet only in the block cache, where they share the segment budget, as [Costs](#costs) describes.
- **Direct downloads still need an object.** They still do, so a download request writes a span object, as it does today for a small file that hasn't been folded. Proxied reads (the usual path for small files) need no object.
- **File bytes stay out of the metadata tree.** This design doesn't keep that property for small whole files. A namespace's metadata stored bytes grow by the size of those files, and a fork copies inherited small files when it compacts its own layouts group. A writer whose inline threshold is 0 keeps file bytes out of its metadata, and it uploads every nonempty file.

That note also rejects packing a fold's values into one object, because retention can leave a pack partly dead, and reclaiming its space needs a rewrite. A segment is that kind of pack, and compaction is a rewrite that LoonFS already runs.

## Costs

This design has these costs:

- **Compaction writes more bytes.** A base compaction of the layouts group rewrites every bytes row it keeps, and size-tiered compaction rewrites each byte about once each time the run that contains it grows four times (see [Compaction windows](../specs/format.md#102-compaction-windows)). The table below assumes files of 1 KiB that don't compress (like the lab's generated files) and fold runs of 2 MiB. The figures for today's layouts group use the 43 stored bytes per layout row measured in the lab's local sandbox smoke run (`20261014T042848Z`).

  | Files of 1 KiB | Layouts group today | Layouts group with bytes rows | Largest compaction (the base) | Compaction writes as the namespace grows |
  | ---: | ---: | ---: | ---: | ---: |
  | 100,000 | about 4 MB | about 105 MiB | about 105 MiB | up to about 3 rewrites, about 300 MiB |
  | 1,000,000 | about 43 MB | about 1 GiB | about 1 GiB | up to about 5 rewrites, about 5 GiB |

  A fold that covers a larger tail writes a larger run, which leaves fewer rewrites (the install's folds wrote about 17 MiB of small files each). In requests, rewriting 1 GiB takes about 130 segment PUTs, where today's folds of the same files made a million content PUTs. In bytes written to the store, a small file costs about four to six times its size over the namespace's growth, where today it costs its size once.
- **Metadata stored bytes grow.** A namespace's `metadata_stored_bytes` includes its bytes rows, for every retained revision of a small file. 100,000 files of 1 KiB add about 105 MiB. A bytes row for a file of 1 KiB stores about 1,080 bytes, which is about five times the 227 bytes for each file that the inode, binding, revision, and layout families store in the lab's local sandbox smoke run (`20261014T042848Z`). The sandbox's 50,000-file install adds about 200 MiB, because its small files average 4.1 KiB. Content storage falls by about the same amount, but a statistics observation (see [Statistics](../specs/format.md#74-statistics)) doesn't include content, so an application that meters `metadata_stored_bytes` sees the growth and not the saving. `segments_by_family` lists the new family.
- **Small files' bytes compete with path resolution for the segment budget.** The block cache keeps blocks of bytes rows under the segment budget (256 MiB by default), beside the blocks that path resolution and listings read, so a burst of small-file reads can evict those blocks. For example, 100,000 files of 1 KiB make about 105 MiB of bytes rows, which is 41% of the budget. A read of one small file loads a whole data block (64 KiB by default), and content IDs are random, so files written together don't share blocks. When reads have no locality, the budget keeps about 4,000 blocks, where the content-object cache (96 MiB) keeps about 24,000 files of 4 KiB. Smaller blocks for the family would keep more files in the same budget, at the cost of a larger index block in each segment.
- **An appended small chain stores its first bytes twice.** When the creator appends to a chain stored as a bytes row, the next fold writes the row's bytes into the chain's first content object, and retention keeps the row as long as a revision refers to the chain. So such a chain keeps up to the inline threshold's bytes (64 KiB by default) in both its row and its object.
- **Forks copy small files when they compact.** A fork shares its source's segments of the small-file bytes family until a base compaction of its own layouts group writes the inherited bytes rows into the fork's segments, as a base compaction does with every inherited row. Today a fork doesn't copy any content object. A fork that writes little rarely compacts its inherited base, because its small runs don't make a size tier with the base.
- **Some requests write an object where today they write none.** An append that starts a new chain from a base stored as a bytes row writes one span object in validation. A merge writes one span object for each chain stored as a bytes row that it brings. A direct download request writes one span object for a small file stored as a bytes row, where a folded file costs none today.
- **The WAL decoder accepts a delta without a layout or pieces.** A copy or a restore of a chain stored as a bytes row includes neither, so validation, not the decoder, checks that the chain has a record.

These stay the same:

- **Cold replay of the WAL tail.** The tail includes the same pieces until a fold covers it, and the fold triggers don't change. A faster fold leaves a shorter tail.
- **What a commit includes.** No commit includes bytes that it doesn't include today, so the inline budgets and the `content_bytes` counter don't change.
- **One reference kind.** Every revision keeps an ordinary `blob_v1` reference, and the reference doesn't record where the bytes are.

## Measurements

This section describes what the lab measures before LoonFS ships this design, and the results that would stop it.

Before any code is written, the lab tests the design's premise on the main branch. The premise is that removing a fold's content writes could make the fold twice as fast. The lab traces each writer fold in the sandbox install and agent turns phases at the 100k tier, and records the fold's wall time, its requests by kind, and the share of its wall time that its content writes take. If content writes take less than half of the median fold's wall time in both phases, removing them can't make folds twice as fast, and the design stops there.

If the premise is true, the lab runs the 100k-tier workloads on its host in the bucket's region with a prototype build, and compares the results with run `20261020T014302Z`:

| Area | What the lab records | Expected with bytes rows |
| --- | --- | --- |
| Folds | Each writer fold's wall time and requests by kind, in the install and agent turns phases | Install PUTs fall from 64,862 to a few thousand, mostly WAL objects and the uploads of large files. Agent-turn PUTs fall by about 110,000, and HEADs stay near 21,000. |
| Throughput | Install files per second, commit p99, and the final fold wait, and agent turns at a higher offered rate (at today's rate, folds don't limit the phase) | The install runs faster than 725 files per second, and its final fold wait falls well below 9.5 s. |
| Compaction | Each layouts-group compaction's wall time, bytes read and written, and peak RSS, the compactions after the install, and the sandbox install at the 1m tier (200,000 files, about 800 MiB of small files) for a large base | Compactions take much less time in total than the folds save. |
| Reads | The `stat`, `read_small`, `read_revision`, `list_first_page`, and `list_revisions` rows of the lab's feature matrix, the edit loop's `read`, and the restore's cold reads from forks, at p50 and p95, with requests per call, for blocks of 64 KiB and 16 KiB in the small-file bytes family | No row gets slower, and a cold small read sends at most one request. |
| Collection | Collection time and requests after the sandbox reinstall and the session expiry, and stored bytes by family | Collections get faster and list fewer objects. |
| Copies and restores | A copy of the sandbox's 2,000-file repository, and a batch of restores | The copy writes no content objects. |

LoonFS doesn't ship bytes rows if any of these is true:

- The median writer fold in the install isn't at least twice as fast, or the install's files per second rises by less than half (from 483 to under 725).
- The layouts group's compactions during and after the install take longer, in total, than the install's folds save.
- A read in the Reads row above gets more than 10% slower at p50 or p95, or sends more requests per call.
- Peak RSS rises by more than 64 MiB in any phase, or a collection gets slower.

## Alternatives considered

- **Bytes rows in the revisions group, keyed by revision.** A key of `(inode, revision number, committed sequence)` sorts a file's bytes next to the bytes of the files created with it, so a cold read of a directory of small files reads one block for many files, and a compaction of the revisions group keeps or drops each bytes row together with its revision row, as the commits group does for commits and receipts. But a copy reuses its source's reference on another inode, so the copy's revision has no row under its own key, and once the source file's revisions are removed, the copy can't be read. A bare content reference read and the check of whether a namespace has published a reference start from a content ID, and they couldn't find the row at all.
- **Bytes inside the `file_revision` row.** A stat and a read would share one lookup. But listings and revision histories read revision rows for sizes and references, so a listing of 1,000 small files would read up to 64 MiB of rows instead of about 60 KB, and the cache's revision blocks would be mostly file bytes. This alternative also has the copy problem above.
- **Bytes inside the layout row, as a new kind of extent.** No new family would be needed. But each collection scans every layout row of every retained view, so it would read every small file's bytes on every collection.
- **A layout row with an extent that points to a bytes row.** The layout would stay the one record that a reader looks up. But every cold read would need two lookups, and every small file would need two rows.
- **Choosing the form by the file's size.** Reads would need no record for small files. But uploads, writers with a lower threshold, appended chains, and forks all put small files in objects, and the threshold changes over time, so a file's size doesn't show where its bytes are.
- **A namespace property for which files become bytes rows.** Every process would fold the namespace the same way. But changing the property would need a publication that every fold checks, and it still couldn't move the files that earlier folds wrote, so readers would need the per-chain record anyway.
- **A row threshold separate from the inline threshold.** A deployment could keep inline writes and still write every small file to an object at its fold. But that's a second setting that every fold reads, and no product reason calls for inline writes without bytes rows.
- **A family group of its own.** A compaction of the layouts group wouldn't rewrite bytes. But both groups receive a run from every fold and reach their size tiers at the same folds, so the bytes would be rewritten just as often, and the group would need its own scan of the basis's revisions.
- **A memory budget of its own for bytes rows.** A burst of small-file reads couldn't evict the blocks that path resolution reads. But the block cache would need a second budget for segment blocks, chosen by family, and a split of memory that each deployment has to size.
- **Copies and restores that write an object in validation.** Validation would write the chain's bytes to a content object, as it does today for pending pieces, and no WAL rule would change. But a copy of a tree of folded small files would make one content write per file on the commit path, where today it makes none.
- **Merges that include the bytes in the merge commit.** A merge would write no object. But a merge is published alone in its WAL object, whose inline bytes can't exceed 4 MiB, so a merge of more than 4 MiB of small files couldn't include them all.
- **Time-ordered content IDs for small values.** Files written together would sort together, so they'd share blocks. But LoonFS draws content IDs at random.
