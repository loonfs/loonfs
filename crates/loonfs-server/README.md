# loonfs-server

`loonfs-server` is the LoonFS development server. It's one binary that serves the [HTTP API](../../docs/specs/api.md) over one object store.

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

## Configuration

The config file has four settings:

| Setting | Meaning |
| --- | --- |
| `bind` | The address that the server listens on. |
| `[auth]` | `kind = "bearer_token"` with a `token`, or `kind = "open"`. |
| `content_token_secret` | The secret that the server signs content tokens with. |
| `[store]` | The object store. Its `kind` is `local_fs`, `aws_s3`, `gcp_gcs`, `cloudflare_r2`, or `azure_blob`. |

The `config/` directory has one example for each object store.

If your application submits filesystem changes on behalf of its users, read [Actor attribution](docs/actor-attribution.md).
