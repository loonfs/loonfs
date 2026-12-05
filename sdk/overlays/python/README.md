# LoonFS Python SDK

One package for LoonFS server and proxy applications.

## Install

```sh
pip install loonfs
```

Choose the module that matches where your code runs.

## Server

```python
import os

from loonfs.server import LoonFS

client = LoonFS(
    base_url=os.environ["LOONFS_URL"],
    token=os.environ["LOONFS_AUTH_TOKEN"],
    actor_id="example-user",
    headers={"Loonfs-Context": "service"},
)

capabilities = client.capabilities.retrieve()
commit = client.files.upload("demo", path="/hello.txt", content=b"hello")
print(commit.commit_id, commit.events)
```

Every request that reads or changes a namespace's contents sends exactly one
of two headers. `Loonfs-Principals` lists the principals that the request acts
for, and the server checks their rights. `Loonfs-Context: service` acts on the
application's own account, and the server checks no rights. A request that
sends neither or both fails with `invalid_request`. A new namespace has no
access rows and no administrators, so grant the first ones with a commit whose
one operation is `update_access` on `/`, sent in the service context.

Publishing helpers return the commit, including its events. Pass `commit_id`
explicitly if you may retry. Use
`request_options={"additional_headers": {"Loonfs-Actor": actor_id}}`
to override the client default for a request.

A commit's `events`, from a publishing helper or the change feed, leave out any
event of a kind that this version of the SDK doesn't define. A stat or a
directory listing keeps an entry of an inode kind that this version doesn't
define, as a `PathEntry_Unknown` with the fields that every entry includes
(such as `inode_id`, `path`, `display_name`, and `binding_version`). Both rules
let a newer server add kinds without breaking older clients.

Use `client.files.download_stream` in a `with` block for bounded download memory:

```python
with client.files.download_stream("demo", path="/large.bin", request_options={"timeout": 60}) as download:
    for chunk in download:
        destination.write(chunk)
```

Successful exhaustion verifies both size and checksum. Leaving the block early
closes the response without claiming verification; bytes already consumed cannot
be recalled if a later check fails. The request's `timeout` (or the client default)
applies to metadata and payload HTTP I/O for direct and proxied reads. Python's
synchronous HTTPX timeout bounds I/O waits, not the time spent processing chunks.
Direct requests do not inherit API authorization, cookies or API headers, and
never follow redirects. Closing the stream or interrupting its `with` block is
the synchronous cancellation mechanism.

A download response contains ordered `ranges`. Each range has a revision
`start_offset`, a `length`, and a presigned URL (`transfer`). Helpers validate
the range list before any object request and read the ranges in order. They keep up to four range responses
open: the one being read and up to three requested after it. They check each
range's length and verify the complete file at the end.
They send the signed headers unchanged. The object Range header can differ from
the revision offset. An empty file needs no object request. Successful EOF checks
the total length, then the checksum of the complete file.

The download helpers read complete files. To resume through the generated download
API, pin `revision_no`, retain the bytes already read, and request a new download
with `start_offset` equal to that prefix's length. Verify prefix plus suffix
against the content reference. Checking only the suffix cannot verify the file.
A complete local file needs no new download.

`client.files.download` collects the same verified stream into memory.
`client.files.upload` accepts in-memory bytes through the same transfer path.
Use `prepare_stream` to retain prepared content for publication retries:

```python
with open("large.bin", "rb") as source:
    prepared = client.files.prepare_stream(
        "demo", content=source, request_options={"timeout": 60}
    )
```

Pass `size_bytes` when known to validate the source and choose the usual transport.
Small files and streams are prepared inline when advertised, up to the smaller
of the server limit and 64 KiB. Preparation reads at most that limit plus one byte
before deciding; it preserves the prefix when continuing through an upload.
Larger unknown-size sources use multipart when available; memory is bounded by a
provider-sized part plus the lookahead prefix. `upload_stream` prepares and
publishes in one operation.
The HTTP I/O timeout applies to both transports. Source and payload failures abort
without replaying bytes. A failed completion response leaves the session available
for inspection. The caller owns the source and must interrupt any
blocking source read; an HTTP timeout cannot interrupt arbitrary Python code.

Preparation returns `PreparedFile`: either `InlinePreparedContent` (immutable
bytes, no upload or expiry) or `PreparedContent` (uploaded reference
and token). Pass either to `upload_prepared`. If inspecting `content_ref` or
`content_token`, first check `isinstance(prepared, PreparedContent)`; those fields
exist only after an upload.

`AsyncLoonFS` provides the same generated API and `files` helpers for async applications.

## Transfer helpers

Both `LoonFS` and `AsyncLoonFS` expose these `files` helpers:

| Helper | Behavior |
| --- | --- |
| `prepare` | Prepare bytes for publication. |
| `prepare_stream` | Prepare a source once. |
| `upload` | Prepare and publish bytes. |
| `upload_stream` | Prepare and publish a stream. |
| `upload_prepared` | Publish retained prepared content. |
| `download` | Read and verify a file in memory. |
| `download_stream` | Read a file with bounded memory and verify at EOF. |
| `append` | Append 1 byte to 256 KiB in one commit. |

Each deployment uses one content checksum algorithm: `crc64nvme` or `crc32c`.
Every open upload session names the required `checksum_algorithm`, including
`service_proxied`. Callers do not choose the algorithm. Store capabilities offer
a fixed set of upload modes. S3 offers PUT and multipart; GCS offers PUT; local
storage uses proxied uploads. Helpers select from the advertised capabilities
and limits. Unknown sizes use multipart when available, otherwise proxied upload.

Append uses `append_file` in one commit, without an upload or content token.
Empty content and content over 256 KiB fail before any request. Supply a stable
commit ID and identical inputs for retries. Inode and revision preconditions are
optional; a path revision precondition requires the inode precondition. The
generated commit API also accepts `append_file_by_inode`.

Async callers await the same helpers and consume downloads with `async with`
and `async for`. Async uploads accept binary readers or async iterators of bytes.
Binary reads run in an executor. Async iterators should yield bounded chunks;
the current chunk stays in memory until consumed. The caller owns and closes
the source.

## Proxy

Use `loonfs.proxy` in your backend to forward client requests while keeping the
LoonFS credential on the server. The proxy forwards
`/v0/capabilities` and the namespace routes for files, uploads, snapshots,
changes, and grep with the path unchanged, and returns 404 for every other
route.

Set `authorize` to check each request and choose the identity that the proxy
stamps on it. The proxy always removes the browser's `Loonfs-Actor`,
`Loonfs-Principals`, and `Loonfs-Context` headers, so the browser can't
choose its own authority. The hook returns one of two
choices:

- `principals`, to act for the signed-in user. LoonFS checks the request
  against the namespace's access rows.
- `service=True`, to act on the application's own account. The proxy sends
  `Loonfs-Context: service`, and LoonFS checks no rights.

A hook that returns neither, or both, forwards a request that LoonFS rejects
with `invalid_request`. The `authorize` hook is required. Any namespace ID in
the path reaches LoonFS, so the hook checks that the caller may use
`context.namespace_id`. Here, `authorized_user` checks the application's
session and namespace access, and returns the user's principals.

```python
from loonfs.proxy import LoonFSProxy, ProxyAuthorization, ProxyRefusal

async def authorize(scope, context):
    user = await authorized_user(scope, context.namespace_id)
    if user is None:
        return ProxyRefusal(status=403)
    return ProxyAuthorization(actor_id=user.id, principals=user.principals)

app = LoonFSProxy(
    os.environ["LOONFS_URL"],
    os.environ["LOONFS_AUTH_TOKEN"],
    authorize=authorize,
)
```

An application without per-user permissions returns the service choice instead:

```python
return ProxyAuthorization(actor_id=user.id, service=True)
```

See the [generated API reference](https://github.com/loonfs/loonfs-sdk-python/blob/main/reference.md).

## Retries

The SDK retries connection failures. It retries an error response from LoonFS
only when the response has `Retry-After`. It takes an error response without
the LoonFS error envelope to come from another server, such as a proxy or a
load balancer in front of LoonFS, and retries it when the status is 408, 429,
500, 502, 503, or 504. It retries a file read before it returns any of the
file's bytes, and never after. It never retries operations that LoonFS marks
`not_idempotent`, and it never retries `uploads.put_content`, because it can't
read the content from an iterator twice. It retries a request up to five
times, and the `max_retries` client or request option sets another count.

For publication retries, call `client.files.prepare(namespace_id,
content=payload)` once and retain its `PreparedFile`. Pass it to
`client.files.upload_prepared(namespace_id, path=path, prepared=prepared,
commit_id=commit_id, request_options={"additional_headers": {"Loonfs-Actor": actor_id}})` on each attempt, keeping all publication
inputs identical. Preparation does not create a visible file or extend the
upload lifetime. Calling `upload` again prepares the source again: it may create a
fresh upload or select a different representation if capabilities changed. Retain the prepared
value for retries, including inline content, and never switch representations
after a failed or uncertain commit.

## Generated code

This SDK is generated from the LoonFS OpenAPI specification. Please report SDK
issues in the [main LoonFS repository](https://github.com/loonfs/loonfs).

## License

Apache-2.0.
