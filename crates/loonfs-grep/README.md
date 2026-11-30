# loonfs-grep

`loonfs-grep` implements LoonFS's optional gram index, which `loonfs grep` uses to search file content. A namespace's index state is grep's entry in the namespace manifest, which lists the index's segments. The segments are stored under `namespaces/{owner_namespace_id}/extensions/grep/segments/`. You need this crate only if you're writing a host (the program that runs the index steps). If you run `loonfs-server`, the server already runs these steps, and you configure them in its `[grep]` table (shown below). To build or collect an index by hand, use the `loonfs maintenance` commands described below.

The index records content values rather than file revisions. A "content value" is the bytes that a content reference refers to, identified by the reference's content ID and size, so the index reads and tokenizes those bytes once, however many files refer to them. Each run of index segments stores its gram postings as positions in the run's own table of content values, and a query finds the files that refer to a matching value through the index's `content_revisions` rows. The design note [Grep across a pool](../../docs/design/grep-across-a-pool.md) explains the design.

Grep never scans the store to discover namespaces. Instead, its host calls typed steps, passing the ID of the namespace to work on. `GrepWorker::steps` starts a run of steps over one namespace, whose changes to grep's entry are kept in memory and published together in one manifest once a publish interval has passed, and when the host calls `GrepSteps::publish`. A publication is an install of the change (`Namespace::install`), which sends one HEAD for each segment that the change adds. A builder, a process other than the namespace's writer, runs one step with `GrepWorker::build` through the worker's read-only runtime instead, which publishes nothing and returns the step's change as a build result for the writer to install. The result lists the segments that the step added in full and keeps the entry's other runs and segments by their numbers and IDs, so its size follows the step's change, not the index. `GrepSteps::step` runs the next step, which is a reorganize step when a reorganization is in progress or a level of the index has reached its run limit, and a build step otherwise. (`GrepSteps::build_step` and `GrepSteps::reorganize_step` run one kind of step.)

Commits don't schedule index work. A host that runs the maintenance scheduler of `loonfs-http` runs index work as the scheduler's index step, unless the runtime's `writer_builds` setting is `false`:

- Every maintenance interval (`maintenance_interval_ms`, 5 seconds by default), the scheduler runs an index step for each writer session the host has open, if the session's last published sequence number has changed since the step last indexed it.
- A round, which runs at start and then every `round_interval_ms` (a day by default), reads every namespace's due report and opens the session of each namespace whose index has work, so that session's index step builds it at the next interval.

An index step runs `GrepSteps::step` for as long as each step does some work (at most 16 steps), so the index is reorganized while it's behind a writer. The steps' changes are published once per maintenance interval, and again when the index step ends.

A query still returns correct results while the index is behind, because it scans the files that were committed after the last commit the index covers.

The CLI runs the same steps one command at a time:

```console
loonfs maintenance index enable --namespace docs
```

On an embedded profile, `maintenance index enable` runs the same steps until the index reaches the namespace's sequence number from when the command started. On a remote profile, it waits for the server to get there. `--max-steps` and `--deadline-ms` limit the wait. A write through an embedded profile doesn't update the index, so to bring an active index up to the namespace head, run `maintenance index enable` again.

The core garbage collector (`loonfs maintenance gc`) collects the index's segments that neither the current manifest nor a manifest that a snapshot keeps lists, and it counts them in the result's `deleted.extension_segments`. A query reads grep's entry from the manifest of its read view, so it sends no request for the index beyond the segment reads. [Grep extension format](../../docs/specs/format.md#appendix-d-grep-extension-format) defines the entry, its publication, and the stored layout.

`GrepWorkerConfig` controls how much work one step can do, and how many steps can read and process content at once. A server reads these values from its `[grep]` table:

```toml
[grep]
serve_queries = true
max_files_per_step = 256
max_content_bytes_per_step = 67108864
max_concurrent_steps = 2
```

Every value must be greater than zero, and `max_files_per_step` can be at most 1,000, the largest page a build step reads. The host builds one `GrepStepBudget` from `max_concurrent_steps` and passes it to `GrepWorker::new`. When a build or reorganize step finds work to do, it waits for one of the budget's permits before it reads file content or index segments, and it keeps the permit until it writes its segments. A step that finds the index up to date, or finds nothing to reorganize, doesn't take a permit. `GrepStepBudget::stats` reports how many steps are running and how many are waiting, and `GrepWorker::publication_stats` counts the worker's publications of grep's entry by how each one ended (published, or refused by the install).

The server's `max_concurrent_maintenance` limits how many namespaces its scheduler runs steps on at once. Separately, `max_concurrent_steps` limits how many grep steps read and process content at once, no matter how many namespaces have steps running.

Clones of a budget share its permits. If your host runs more than one worker (for example, one for each runtime or store), pass a clone of the same budget to each worker. `max_concurrent_steps` then limits the steps of all the workers together. A worker that's given its own budget runs its steps in addition to that limit.
