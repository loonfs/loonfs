# loonfs-http

`loonfs-http` implements the LoonFS HTTP API as a Rust library, so you can serve the API from your own process. It contains the routes and handlers of the v0 API, the OpenAPI document that describes them, the maintenance scheduler, the probe routes, and the order in which a host shuts down. If you just want to run LoonFS, use [`loonfs-server`](../loonfs-server), which is a short host built on this crate. If you want to call LoonFS from your application without HTTP, use the embedded runtime, [`loonfs`](../loonfs). The [API spec](../../docs/specs/api.md) defines the requests that the routes serve.

## Hosting the HTTP API

This section describes what a process that serves the API (a "host") builds, and how it shuts down.

A host builds five parts, in this order:

1. The runtime, a `LoonFs<Writable>` built with `LoonFs::builder_with_store`. Its writer ID identifies the host in the writer block of every namespace that it claims, so each run of the host needs its own. `WriterId::generate` adds a generated ID to a label, such as `loonfs-server-1-srv_3s0drmj8em84yb4mnetqkz2j0x`, so two hosts started with one label, or one host after a restart, get different writer IDs.
2. The table of writer sessions, a `Namespaces<SchedulerState>` built from the runtime and, when the host maintains grep indexes, the grep indexing (a `GrepIndexing`, which is the grep worker and its build policy). A host passes the grep indexing when it serves the grep index routes or installs index builds, whether or not it builds the index itself. The runtime's `writer_builds` setting says where the builds run. Every write request opens its namespace's session through the table, and the scheduler maintains the sessions that the table keeps open. The scheduler and the state both take the runtime and the grep indexing from the table, so the host states each once.
3. The scheduler, built with `Scheduler::new` from a `SchedulerConfig`, the table, and a metrics recorder. `SchedulerConfig::default()` returns the crate's `DEFAULT_*` constants, with both halves of the round on, which suits a store with one host. A deployment of several nodes turns `sends_jobs` off on every node and leaves `makes_collection_pass` on in at most one process.
4. The state, built with `HttpState::new` from an `HttpConfig` and the handles (the table, the issuers of direct transfers, the grep query service, and the metrics). A host can build more than one state from one table, such as a second state that serves the maintenance API group on another port. `HttpConfig::new` takes the two values that have no default, the content token secret and the authentication policy, and uses the crate's defaults for the rest: the maintenance API group served, 256 requests in flight, and proxied reads and uploads capped at the runtime's default read cap of 256 MiB. A host whose runtime has another read cap sets `max_download_bytes` to that cap.
5. The router, `router(&state)` for the contract routes, merged with `probe_routes(&state)`. `GET /health` returns `ok` while the process runs. `GET /readiness` returns `ready` until shutdown begins and 503 `shutting_down` from then on, so a load balancer can take the host out before it stops. Neither probe needs a token, and the request limit admits both when it's full. A host that exposes its metrics also merges `metrics_routes(&state)`. `GET /metrics` returns the recorder's metrics and the caches' stats in the Prometheus text format, and it authenticates requests as the contract routes do. A host that serves the text another way calls `render_metrics(&state)`.

The host then calls `serve_until_shutdown` with the state, the scheduler (not yet started), the shutdown deadline, a function that builds its listener, and its shutdown signal. The call starts the scheduler and serves until the signal. If the host drops the call's future before the signal, the scheduler's loops stop with it. The function receives a future that resolves when the listener should stop accepting connections. With `axum::serve`, pass it to `with_graceful_shutdown`.

When the signal arrives, the call shuts the host down in these steps, so that each open writer session folds its WAL tail and the next writer's claim doesn't replay it:

1. It cancels the scheduler and closes the runtime's admission, so readiness returns 503 and every new mutation fails with `shutting_down`.
2. It waits for the requests in flight, while the listener still accepts, so a probe gets an answer during the drain.
3. It stops the listener and waits for its connections to close.
4. It stops the scheduler, which waits for its running steps.
5. It calls `LoonFs::shutdown`, which closes each open session with its fold.
6. It closes the metadata cache.

The shutdown deadline bounds steps 2 to 5, counted from the signal. At the deadline, the call drops what is still running, logs a warning, and waits for the commits that the runtime admitted without a fold. A close dropped at the deadline leaves its tail for the next writer, as a process that dies does. (`axum::serve` runs each connection in a task of its own, so its requests keep running after the deadline until the process exits. The runtime stays correct, because its admission is closed and its drain waits for the work it admitted.)

A host that doesn't call `serve_until_shutdown`, because one listener serves several runtimes or because it runs the scheduler's steps itself with `run_due_steps` and `run_round`, shuts each runtime down in the same order. It calls `Scheduler::cancel` and then `LoonFs::close_admission`, and drains its requests. `Scheduler::cancel` returns at once, so the host then waits for the scheduler's work that is still running: `RunningScheduler::stop` for a scheduler that it started, or the tasks in which it called `run_due_steps` and `run_round`. Then it calls `LoonFs::shutdown`, and it closes the metadata cache last.

The design notes [Maintenance hosting](../../docs/design/maintenance-hosting.md) and [A deployment of stateless nodes](../../docs/design/a-deployment-of-stateless-nodes.md) explain the scheduler and the shutdown.
