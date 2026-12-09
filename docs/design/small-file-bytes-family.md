# Small-file bytes family

This note proposes a change to where LoonFS stores the bytes of small files once a [fold](../specs/glossary.md#fold) has covered them. Today a fold writes every small file that a commit included inline to a content object of its own. With this change, a fold stores the bytes of a small file whose whole value is in the fold's tail as a row in a new metadata row family, so a fold writes a few metadata segments where it wrote thousands of content objects, and LoonFS serves a read of a small file from segment blocks without a content request. The file's [layout](../specs/glossary.md#layout) row stays the record of where its bytes are, as it is for every file, and the layout refers to the new row instead of a content object. The design adds no setting. A fold stores a file as a row when the file is no larger than the writer's inline threshold.

[Inline small content](inline-small-content.md) describes the inline path that this design extends. The design would change these parts of the storage format:

- [File contents and ownership](../specs/format.md#15-file-contents-and-ownership): the two kinds of layout extent.
- [Content verification](../specs/format.md#45-content-verification): how a reader reads an extent that refers to a row.
- [Row families](../specs/format.md#19-row-families), [Metadata rows and row keys](../specs/format.md#a6-metadata-rows-and-row-keys), and [Row retention during a base compaction](../specs/format.md#103-row-retention-during-a-base-compaction): the new family, its group, and its retention.
- [Content layouts](../specs/format.md#content-layouts): the layout rules for an extent that refers to a row.
- [Operations and WAL deltas](../specs/format.md#66-operations-and-wal-deltas): what validation writes for a new chain whose base layout refers to a row.
- [Publishing a manifest](../specs/format.md#72-publishing-a-manifest): which chains a fold stores as rows, and how a fold extends a chain whose layout refers to a row.
- [WAL records](../specs/format.md#a5-wal-records): a delta's layout can refer to a row, and a merge commit's layouts can't.
- [Content roots](../specs/format.md#119-content-roots): an extent that refers to a row roots no object.
- [Cross-namespace copies and moves](../specs/format.md#97-cross-namespace-copies-and-moves): what a merge writes for a chain whose layout refers to a row.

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

This section defines the new row family, the kind of layout extent that refers to it, and the chains that a fold stores in it.

A "bytes row" stores the bytes of one [chain](../specs/glossary.md#chain), from offset 0. Bytes rows make up a new metadata row family, the "small-file bytes family" (`small_file_bytes`):

| Field | Meaning |
| --- | --- |
| `content_id` | The chain's content ID. |
| `committed_seq` | The sequence number of the commit that included the chain's newest reference in the fold's tail, as in the layout row that the fold writes for the chain. |
| `bytes` | The chain's bytes. |

The row key is `small-file-bytes-{content_id_body}`, and the filter key is the complete row key. A namespace has at most one bytes row for each content ID, because a chain's piece at offset 0 is in the WAL once, in the commit that started the chain, and a fold writes a bytes row only for a chain whose tail pieces start at offset 0. So, as for any family, a compaction that finds the same key in two of its input runs reports corruption. A row stores no size, checksum, or creator. A reader checks the bytes against the reference it's reading, as it does for a content object, and the chain's layout row records the creator, as it does for every chain.

A chain's layout row lists the chain's bytes in order as extents (see [File contents and ownership](../specs/format.md#15-file-contents-and-ownership)). With this design, an extent has one of two kinds:

- An "object extent" takes bytes from a content object, as every extent does today. It records the object's content ID, whether the object is the chain's whole object or a span object, the object's length, the offset and length of the bytes that the extent takes from the object, and the object checksum.
- A "row extent" records a length and nothing else. It takes the first `length` bytes of the bytes row of the layout's own chain. A row extent is always the first extent of its layout, because a bytes row stores a chain from offset 0. It can be shorter than the row, when a layout is cut to an earlier reference.

A row extent can't refer to another chain's bytes row. Retention keeps a bytes row while a revision refers to the row's own chain, and that rule couldn't protect a row that only another chain's layout refers to. Objects are different, because collection roots an object from every layout extent that lists it.

Why keep a layout row for a chain stored as a bytes row? Every operation that finds a chain's bytes already goes through the chain's layout: a read, an append's check of the chain's creator, a copy, a restore, a merge, a direct download, and the administrator's bare content reference read. If the bytes row were a second record beside the layout, each of these operations would need a rule for both records. With a row extent, each of them finds the layout as it does today, and the layout refers to the row. Every folded chain keeps a layout row, so an append can still treat a chain without a layout row as one that started in the namespace's own unfolded tail. Compared with a bytes row alone, the cost is a layout row for each small file (today's layout rows store about 43 bytes each in the lab's local sandbox smoke run `20261014T042848Z`), and a second lookup on a cold read (see [Reading](#reading)).

A fold stores a chain as a bytes row when both of these are true:

- The tail's pieces for the chain start at offset 0, so the tail includes the whole chain.
- The chain's newest reference in the tail is at most the folding runtime's inline threshold (`inline_content_threshold_bytes`, 64 KiB by default).

One bytes row serves references to several prefixes of a chain. A reference addresses the first `size_bytes` bytes of its chain, and a reader cuts the layout's extents to that size and checks exactly those bytes against the reference's checksum (see `ContentLocation::resolve` in `crates/loonfs-core/src/storage/content_location.rs`).

The fold writes every other chain to content objects, as it does today. A zero-byte value qualifies too, so a fold writes an empty bytes row and a layout with one row extent of length 0, and no empty object. Today the rules in [Content layouts](../specs/format.md#content-layouts) require a zero-byte layout to be one whole extent of length 0. With this design, they also allow one row extent of length 0. A row extent has no object, object length, or object checksum, so the rules for those fields apply to object extents. A writer whose inline threshold is 0 includes no file bytes in its commits, so its folds store no file bytes in rows (an empty file still becomes an empty row).

For example, suppose one fold covers four commits: a put of `a.js` (900 bytes), a put of `b.js` (40 KiB), an upload of `c.png` (200 KiB), and an append of 10 bytes to `a.js`. The fold stores `a.js` as one bytes row of 910 bytes, which both revisions of `a.js` read, and it stores `b.js` as a bytes row. `c.png` already has a content object from its upload.

The family joins the `content_layouts` [family group](../specs/glossary.md#family-group). The group's retention rule becomes:

| Family | Rows kept or removed |
| --- | --- |
| `content_layouts`, `small_file_bytes` | Keep the first layout row for each content ID, ordered by longest layout and then newest commit. Keep every bytes row. In a base compaction, drop both families' rows for chains that aren't in the basis's revision filter. |

A bytes row stays while a revision refers to its chain, even after the chain's newest layout no longer lists a row extent (see [Folding](#folding)).

Why key a bytes row by content ID, and not by the revision that wrote it? A reference identifies content, and several revisions can refer to one chain. A copy reuses its source's reference on another inode, and a restore reuses an older revision's reference. If a bytes row were keyed by one revision, a read of any other revision that refers to the chain couldn't find the row, and a base compaction of that revision's file would remove the row while the copy still refers to the chain. Some reads also start from a reference with no revision at all, such as the administrator's bare content reference read and the check of whether a namespace has published a reference. These find a chain through its layout row, which is keyed by content ID, and a row extent refers to the bytes row of its layout's own chain, so a reader finds the bytes row under the same content ID.

Why is the family in the layouts group? A bytes row stores the bytes that a chain's layout row refers to, it's keyed by the same content ID, and it needs the same retention rule, which already exists. A base compaction of the group scans the basis's revisions once and builds one revision filter for the group (see `crates/loonfs-core/src/compaction/group_compaction.rs`), and it drops the chains that none of those revisions refer to, so one scan serves both families. Garbage collection's content scan reads the extent filters of `content_layouts` segments, so bytes rows add nothing to a collection.

## Folding

This section describes how a fold writes bytes rows, and what a later fold does when a chain whose layout starts with a row extent is appended to.

A fold works as [Publishing a manifest](../specs/format.md#72-publishing-a-manifest) describes, except that it writes no content object for a chain that it stores as a bytes row. For such a chain, it writes the bytes row and a layout row whose one extent is a row extent of the chain's length. The layout records the chain's creator as every layout does, which for a new chain is the namespace of the WAL object that started it. The fold checks each whole value's checksum against its reference before it writes the row, as it does before it writes an object today, and it adds the bytes rows to its delta run along with its other rows. The fold starts a new segment at the usual targets (8 MiB or 65,536 rows), so a fold of 4,000 files of 4 KiB writes two or three segments of the small-file bytes family where it wrote 4,000 content objects. A fork's first fold, which folds its source's tail, follows the same rule, and its layout rows record the source as the creator.

A same-chain append to a chain stored as a bytes row works as it does today. The commit includes the appended bytes as a piece, and validation writes nothing. At the next fold, the chain has a layout that starts with a row extent, and pieces in the tail. The fold follows the rules in [Extent assembly and the doubling rule](../specs/format.md#extent-assembly-and-the-doubling-rule), and it counts the row extent as one of the chain's own extents. If the doubling rule combines the row extent, the fold reads the row's bytes from its basis and writes them, followed by the pieces, into the new span object. The fold sends no HEAD and no copy request for those bytes, because they come from the metadata tree, not from an object. A row extent has no object checksum for a HEAD to compare. The fold reads the row's data block as any reader does, and checks the block against the CRC32C in its block handle. Otherwise, the layout keeps the row extent and gains a span extent after it, so a layout can be a row extent followed by object extents. For example, if `a.js` is stored as a 910-byte bytes row and the next fold's tail appends 10 bytes to it, the fold keeps the row extent and writes a 10-byte span extent after it. When a later fold's candidate extent, after it combines the span extents that follow the row extent, is at least 455 bytes long, the doubling rule combines the row extent too.

A fold in a namespace that didn't create the chain (a fork's fold of its source's tail) writes only the tail pieces as one extent, as step 2 of [Extent assembly and the doubling rule](../specs/format.md#extent-assembly-and-the-doubling-rule) says, and the layout keeps the row extent. The fork finds the row in the runs it inherited.

A fold needs these rules whatever validation saw. Commits are validated while a fold runs, and a commit can be written after the fold publishes. So a fold can find a chain with a bytes row in its basis and pieces in its tail even when validation saw the chain with no layout row yet.

A fold never writes a second bytes row for a chain.

Why does an append move the chain's later bytes to content objects, instead of writing a longer bytes row? An append can add up to 256 KiB, and a chain can grow without limit, so a growing chain kept in rows would write its whole value again at every fold. A second bytes row for the chain would also repeat the family's key, which is the chain's content ID.

Why does a fold read its own runtime's inline threshold, and not a namespace property? Like the inline threshold's effect on commits, the form that a fold picks for a chain changes how much the fold writes and how a read is served, not what a read returns. Each process that folds a namespace can have a different threshold, and the threshold can change between two folds, so one namespace can have small files in both forms (row extents and object extents), and a snapshot or a fork can keep both forms readable long after the threshold changed. Changing the threshold moves no file's bytes. Rows that earlier folds wrote stay while revisions refer to their chains, and content objects stay as they are, because no fold or compaction writes a bytes row for a chain that's already in objects. A namespace property would have to be changed with a publication and checked by every fold, and it still couldn't move the files that earlier folds wrote. That's why each folded chain's layout records where its bytes are, and a read follows the layout, not the threshold.

## Reading

This section describes where a reader finds a small file's bytes.

A read resolves the chain's layout as it does today, and reads each extent from its source: an object extent from its content object, and a row extent from the chain's bytes row. The tail's pieces come after the folded bytes, as they do today. So the table in [Content verification](../specs/format.md#45-content-verification) keeps its shape, and the chain's layout in that table can start with a row extent. A row extent whose bytes row is missing, or shorter than the extent, is corruption, and the reader reports it with the chain's content ID.

A cold read of a folded small file reads a data block of the layouts family and then a data block of the small-file bytes family, as [What a read fetches](block-cache.md#what-a-read-fetches) describes for segment blocks. Today it reads the layouts block and then the content object. So a cold read makes two lookups in both designs, and it sends no content request in this one. A warm read sends no request in either design. The [block cache](block-cache.md) keeps the family's blocks under the segment budget, like every other segment block.

Why doesn't the reader choose by the file's size or by the threshold? A small file can be in a content object for several reasons. An upload is never stored as a bytes row, a writer with a lower threshold writes small files to objects, an appended chain can gain object extents, and a fork inherits whatever its source stored. The threshold can also differ between processes and change over time. The chain's layout is the record of where its bytes are, so the reader follows the layout.

## Copies, restores, and new chains

This section describes how a copy, a restore, or an append that starts a new chain gets the bytes of a chain whose layout starts with a row extent.

A copy or a restore includes the chain's layout in its delta, as it does today (see [WAL records](../specs/format.md#a5-wal-records)), and that layout can start with a row extent. It writes no object and includes no pieces. For example, a copy of the first revision of `a.js` includes a layout whose row extent is 900 bytes long, which takes the first 900 bytes of the chain's 910-byte bytes row. The chain's bytes row stays in place, because retention keeps it while a revision refers to the chain, and the source revision stays in the namespace's metadata until the copy or restore is folded. A copy's source is the file's current revision, and a restore's source is above the writer's retention floor or is the file's newest revision at or below it, so retention keeps both. A floor advance folds every commit validated against the old floor before it publishes the new floor (see [The expired-deletion invariant](../specs/format.md#the-expired-deletion-invariant) and [Row retention during a base compaction](../specs/format.md#103-row-retention-during-a-base-compaction)), so the copy's or restore's own revision is in the basis of any compaction that could drop the source's revision. A fork that restores a file it inherited finds the bytes row in the runs it inherited, and its own retention keeps the row the same way.

The WAL decoder's rule that a delta without pieces needs a layout doesn't change. The decoder gains two checks: a row extent is the first extent of its layout, and a merge commit's layouts contain no row extent (see [Merges](#merges)).

Other operations need an object for a row extent's bytes, and they follow one rule. A bytes row stores bytes that a fold moved out of the WAL, so where an operation needs an object for those bytes, it writes one from the row the same way that it writes one from pending pieces today (`materialize_content_layout` and `write_tail_content` in `crates/loonfs-core/src/storage/tail_content.rs`). The operation writes the row extent's bytes to one new span object of the chain, and uses that object's extent in place of the row extent. It handles the layout's other extents and any pending pieces as it does today. New chains, [merges](#merges), and [direct downloads](#direct-downloads) follow this rule. For a zero-byte chain, the object that any of them writes is the chain's empty whole object, as a download writes today.

An append that starts a new chain (a fork's append to a chain it inherited, or an append to an earlier revision) embeds the base's layout in its delta, and a layout can't list another chain's bytes row. So validation writes the row extent's bytes, up to the append offset, to one new span object of the base's chain, and the delta's layout lists that object in place of the row extent, with this namespace as the new chain's creator. A namespace that didn't create the base's chain writes the span object without combining it with anything, as it does for pieces today. The appended bytes are a piece at the base's size, so no WAL rule changes. This costs one PUT on the commit path for an append to an earlier revision of a small file, or to a small file that a fork inherited. An append by the chain's creator to the chain's newest revision extends the chain in place, as [Folding](#folding) describes, and writes nothing in validation.

Why doesn't a copy include the bytes as a piece? A copy of a directory tree is one request, so including every file's bytes would fill the commit's inline budget (1 MiB by default) after a few hundred files, and the rest would fall back to one content write per file in validation, where today a copy of folded files writes none. A restore follows the same rule as a copy, because retention protects its source in the same way.

## Merges

This section describes how a [merge](../specs/glossary.md#merge) brings a reference whose layout starts with a row extent.

A merge commits into a namespace that has none of the fork's rows, so a merge's layouts contain no row extent. A merge includes a layout for every reference that it brings from the fork (see [Cross-namespace copies and moves](../specs/format.md#97-cross-namespace-copies-and-moves)). For a chain whose bytes are still pieces in the fork's tail, the merge writes them to one new span object today. A chain whose layout has a row extent in the fork's view works the same way. The merge writes the row extent's bytes to one new span object of the chain, without combining it with the chain's other extents, and its layout lists that object in place of the row extent. It writes any pieces in the fork's tail as it does today, and its layout records the chain's creator from the chain's layout. A rebase's replay commit is a merge, so it does the same.

This costs one PUT for each chain with a row extent that a merge brings, where a merge of folded files writes no content today. The merge's writes run `STORE_WRITES_IN_FLIGHT` at a time, as they do for pieces. A merge of 4,000 small files that the fork folded into bytes rows writes 4,000 span objects, which is the cost that the fork's folds saved.

## Direct downloads

This section describes how LoonFS returns a presigned download URL for a small file stored as a bytes row.

A presigned download URL is signed for an object, and a bytes row isn't an object. A download returns one presigned range for each extent. For a reference whose layout starts with a row extent, a download request writes the row extent's bytes to a new span object of the chain, using one content-write permit, and signs a range of that object in place of the row extent. This is what a download request does today for bytes that are pieces in the tail (see [Inline small content](inline-small-content.md#direct-downloads)). Each request writes its own object and never reuses one, so no layout lists the object, and garbage collection deletes it once it's older than the [grace window](../specs/glossary.md#grace-window) (24 hours). A URL expires after 15 minutes, so no URL outlives its object. A namespace that didn't create the chain writes the object the same way, as it does for pieces. If the deployment can't write objects, the download request returns `content_not_materialized`, and the client reads the file through the proxied route, which serves any small file in one request.

## Collection and retirement

This section describes how garbage collection and retirement remove bytes rows.

A bytes row is metadata, so garbage collection has no object to delete for it. The layouts group's retention keeps the row while a revision refers to its chain, and garbage collection deletes the row's segments under the segment rules in [Candidate and age rules](../specs/format.md#113-candidate-and-age-rules). User snapshots and fork snapshots keep bytes rows the same way they keep every other row of the manifests they protect.

Collection's content scan reads the extent filters of `content_layouts` segments, as it does today, and it reads no bytes row. A row extent lists no object, so it roots nothing, and a segment's extent filter has no entry for it. A small file stored as a bytes row has no content object, so each collection lists fewer objects.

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

- **Compaction writes more bytes.** A base compaction of the layouts group rewrites every bytes row it keeps, and size-tiered compaction rewrites each byte about once each time the run that contains it grows four times (see [Compaction windows](../specs/format.md#102-compaction-windows)). The table below assumes files of 1 KiB that don't compress (like the lab's generated files) and fold runs of 2 MiB. Each file has a layout row of 43 stored bytes, as measured in the lab's local sandbox smoke run (`20261014T042848Z`), and with this design also a bytes row of about 1,080 stored bytes.

  | Files of 1 KiB | Layouts group today | Layouts group with bytes rows | Largest compaction (the base) | Compaction writes as the namespace grows |
  | ---: | ---: | ---: | ---: | ---: |
  | 100,000 | about 4 MB | about 107 MiB | about 107 MiB | up to about 3 rewrites, about 320 MiB |
  | 1,000,000 | about 43 MB | about 1.05 GiB | about 1.05 GiB | up to about 5 rewrites, about 5 GiB |

  A fold that covers a larger tail writes a larger run, which leaves fewer rewrites (the install's folds wrote about 17 MiB of small files each). In requests, rewriting 1 GiB takes about 130 segment PUTs, where today's folds of the same files made a million content PUTs. In bytes written to the store, a small file costs about four to six times its size over the namespace's growth, where today it costs its size once.
- **Metadata stored bytes grow.** A namespace's `metadata_stored_bytes` includes its bytes rows, for every retained revision of a small file. 100,000 files of 1 KiB add about 103 MiB (their layout rows are in the metadata today). A bytes row for a file of 1 KiB stores about 1,080 bytes, which is about five times the 227 bytes for each file that the inode, binding, revision, and layout families store in the lab's local sandbox smoke run (`20261014T042848Z`). The sandbox's 50,000-file install adds about 200 MiB, because its small files average 4.1 KiB. Content storage falls by about the same amount, but a statistics observation (see [Statistics](../specs/format.md#74-statistics)) doesn't include content, so an application that meters `metadata_stored_bytes` sees the growth and not the saving. `segments_by_family` lists the new family.
- **A small file has two rows, and a cold read makes two lookups.** A small file stored as a bytes row keeps its layout row, so a cold read reads a block of the layouts family and then a block of the small-file bytes family. Today a cold read also makes two lookups (the layouts block and the content object), but a design with one record for each small file would make one.
- **Small files' bytes compete with path resolution for the segment budget.** The block cache keeps blocks of bytes rows under the segment budget (256 MiB by default), beside the blocks that path resolution and listings read, so a burst of small-file reads can evict those blocks. For example, 100,000 files of 1 KiB make about 103 MiB of bytes rows, which is 40% of the budget. A read of one small file loads a whole data block (64 KiB by default), and content IDs are random, so files written together don't share blocks. When reads have no locality, the budget keeps about 4,000 blocks, where the content-object cache (96 MiB) keeps about 24,000 files of 4 KiB. Smaller blocks for the family would keep more files in the same budget, at the cost of a larger index block in each segment.
- **An appended small chain can store its first bytes twice.** Once a fold combines a chain's row extent into a span object, retention keeps the bytes row as long as a revision refers to the chain. So such a chain keeps up to the inline threshold's bytes (64 KiB by default) in both its row and its object.
- **A chain can have both a bytes row and an object for the same bytes.** A copy or a restore that's validated while the chain's pieces are still pending writes them to a span object, and its delta's layout lists that object (see `carry_revision_layouts` in `crates/loonfs-core/src/path/write/session.rs`). If the copy's commit is in the tail that the chain's fold covers, the fold's layout row replaces the copy's layout row in the fold's run, as it does today, and garbage collection deletes the object. If the copy's commit is written after the fold publishes, the next fold writes the copy's layout row, which sorts first when it's as long as the row extent's layout, because it's newer. Reads then use the object, and the chain keeps both its bytes row and the object. This costs space, and reads are correct either way, because both store the same bytes.
- **Forks copy small files when they compact.** A fork shares its source's segments of the small-file bytes family until a base compaction of its own layouts group writes the inherited bytes rows into the fork's segments, as a base compaction does with every inherited row. Today a fork doesn't copy any content object. A fork that writes little rarely compacts its inherited base, because its small runs don't make a size tier with the base.
- **Some requests write an object where today they write none.** An append that starts a new chain from a base whose layout has a row extent writes one span object in validation. A merge writes one span object for each chain with a row extent that it brings. A direct download request writes one span object for a small file stored as a bytes row, where a folded file costs none today.
- **The WAL decoder has two more checks.** A row extent is the first extent of its layout, and a merge commit's layouts contain no row extent.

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
| Reads | The `stat`, `read_small`, `read_revision`, `list_first_page`, and `list_revisions` rows of the lab's feature matrix, the edit loop's `read`, and the restore's cold reads from forks, at p50 and p95, with requests per call, for blocks of 64 KiB and 16 KiB in the small-file bytes family | No row gets slower, and a cold small read sends no more requests than today. |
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
- **Bytes inside the layout row, as a new kind of extent.** No new family would be needed, and a cold read would make one lookup. But a copy, a restore, and a new chain include the chain's layout in their WAL deltas (see [WAL records](../specs/format.md#a5-wal-records)), so each of them would include the file's bytes in its commit.
- **A bytes row as a chain's only record, with no layout row.** Each small file would have one row, and a cold read would make one lookup. But a read would probe the filters of two families and choose between the records, and validation would read the chain's creator from either record. A copy's delta would include neither a layout nor pieces, so the WAL decoder's rule that such a delta needs a layout would move into validation, and the bytes row would need a creator field of its own.
- **A chain stored as a bytes row is never extended, and an append to it starts a new chain that a fold completes.** The commit path would read and write nothing, and a small file that's appended to would stay a row. But commits are validated while a fold runs, so a fold must handle a chain with a bytes row and new pieces in any case. The new chain's layout would also refer to the base chain's bytes row until its fold, and a copy of the new chain validated before that fold would keep that layout afterwards, when nothing keeps the base chain's row.
- **Choosing the form by the file's size.** Reads would need no layout lookup for small files. But uploads, writers with a lower threshold, appended chains, and forks all put small files in objects, and the threshold changes over time, so a file's size doesn't show where its bytes are.
- **A namespace property for which files become bytes rows.** Every process would fold the namespace the same way. But changing the property would need a publication that every fold checks, and it still couldn't move the files that earlier folds wrote, so readers would need each chain's layout to find its bytes anyway.
- **A row threshold separate from the inline threshold.** A deployment could keep inline writes and still write every small file to an object at its fold. But that's a second setting that every fold reads, and no product reason calls for inline writes without bytes rows.
- **A family group of its own.** A compaction of the layouts group wouldn't rewrite bytes. But both groups receive a run from every fold and reach their size tiers at the same folds, so the bytes would be rewritten just as often, and the group would need its own scan of the basis's revisions.
- **A memory budget of its own for bytes rows.** A burst of small-file reads couldn't evict the blocks that path resolution reads. But the block cache would need a second budget for segment blocks, chosen by family, and a split of memory that each deployment has to size.
- **Copies and restores that write an object in validation.** Validation would write the chain's bytes to a content object, as it does today for pending pieces, and no WAL rule would change. But a copy of a tree of folded small files would make one content write per file on the commit path, where today it makes none.
- **Merges that include the bytes in the merge commit.** A merge would write no object. But a merge is published alone in its WAL object, whose inline bytes can't exceed 4 MiB, so a merge of more than 4 MiB of small files couldn't include them all.
- **Time-ordered content IDs for small values.** Files written together would sort together, so they'd share blocks. But LoonFS draws content IDs at random.
