# loonfs-server

`loonfs-server` is the LoonFS development server. It's one binary that serves the [HTTP API](../../docs/specs/api.md) over one object store, so you can try the API on your own machine and test a client or the CLI against it. It isn't a production server. It serves plaintext HTTP, and it has no settings for limits, memory, or maintenance.

To serve the API in production, build a host on [`loonfs-http`](../loonfs-http), which implements the API as a library. This server is that library's shortest host: it composes the library with the library's defaults and reads a config file. If you'd rather run LoonFS inside your own Rust process, use the [`loonfs`](../loonfs) library instead.

All durable data is stored in object storage. The server keeps caches and in-progress work locally, and it rebuilds both when it restarts.

## Run it

```bash
cargo build --release -p loonfs-server
./target/release/loonfs-server --config crates/loonfs-server/config/local-fs.example.toml
```

The example config listens on `127.0.0.1:9400`, uses `dev-token` as its auth token, and writes its objects under `./.loonfs-store`. To connect the CLI to it, create a remote profile:

```bash
LOONFS_AUTH_TOKEN=dev-token loonfs --no-input profile create remote default \
  --server-url http://127.0.0.1:9400
```

The server logs to standard error, at `info` for the LoonFS crates. `RUST_LOG` sets another filter. Ctrl-C or SIGTERM shuts the server down in the order that `loonfs-http` defines: it refuses new requests, waits for the requests in flight, and folds the WAL tail of each open writer session. The shutdown takes at most 30 seconds, and a fold still running then leaves its tail for the next writer.

## Configuration

The config file has four settings. A file with any other setting doesn't load, so a config that asks for something the server doesn't do fails when the server starts.

| Setting | Meaning |
| --- | --- |
| `bind` | The address that the server listens on, such as `127.0.0.1:9400`. |
| `[auth]` | `kind = "bearer_token"` with a `token`, which every request except the two probes sends as `Authorization: Bearer <token>`, or `kind = "open"` to serve every request without authentication. |
| `content_token_secret` | The secret that the server signs content tokens with. |
| `[store]` | The object store. Its `kind` is `local_fs`, `aws_s3`, `gcp_gcs`, `cloudflare_r2`, or `azure_blob`. |

The `config/` directory has one example for each object store, which shows the store's table and its credentials. Copy the one for your store and edit it. [Object storage providers](../../docs/specs/object-storage-providers.md) describes what each provider supports.

Everything else is a default of `loonfs-http` or of the runtime. The server builds grep indexes and serves grep queries, serves the maintenance API, and runs the maintenance scheduler with both halves of its round on, which fits a store with one server.

Besides the API's routes, the server serves `GET /health` and `GET /readiness` without a token, and `GET /metrics`, which returns Prometheus text and needs the token.

## Serving other machines

The server doesn't terminate TLS. A request includes the bearer token, and the upload routes return presigned object-store URLs, so put a proxy that terminates TLS in front of any address that other machines reach.

If your application submits filesystem changes on behalf of its users, read [Actor attribution](docs/actor-attribution.md).
