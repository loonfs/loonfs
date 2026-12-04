# LoonFS TypeScript SDK

Install with `npm install @loonfs/sdk`, and import `LoonFSClient` from
`@loonfs/sdk/server`. The same client works in a backend and in a browser.

```ts
import { LoonFSClient } from "@loonfs/sdk/server";

const client = new LoonFSClient({
    baseUrl: process.env.LOONFS_URL!,
    token: process.env.LOONFS_AUTH_TOKEN!,
    actorId: "example-user",
    headers: { "Loonfs-Context": "service" },
});
await client.files.upload({
    namespace_id: "demo",
    path: "/notes.txt",
    content: new TextEncoder().encode("first line\n"),
    commit_id: "cmt_7kn71d9dq885x91hejz3gvf9p0",
});
```

Every request that reads or changes a namespace's contents sends exactly one
of two headers. `Loonfs-Principals` lists the principals that the request acts
for, and the server checks their rights. `Loonfs-Context: service` acts on the
application's own account, and the server checks no rights. A request that
sends neither or both fails with `invalid_request`. A new namespace has no
access rows and no administrators, so grant the first ones with a commit whose
one operation is `update_access` on `/`, sent in the service context.

Set `actorId` when uploading files or creating commits. In a browser, set `baseUrl` to the
application's proxy (see [Proxy](#proxy)) and `token` to the credential that the
proxy's `authorize` hook checks. The proxy replaces that credential with the
server token, so the server token stays in the backend.

## Transfer helpers

The client exposes these `files` helpers:

| Helper | Behavior |
| --- | --- |
| `prepare` | Prepare bytes for publication. |
| `prepareStream` | Prepare a source once. |
| `upload` | Prepare and publish bytes. |
| `uploadStream` | Prepare and publish a stream. |
| `uploadPrepared` | Publish retained prepared content. |
| `download` | Read and verify a file in memory. |
| `downloadStream` | Read a file with bounded memory and verify at EOF. |
| `append` | Append 1 byte to 256 KiB in one commit. |

Each deployment uses one content checksum algorithm: `crc64nvme` or `crc32c`.
Every open upload session names the required `checksum_algorithm`, including
`service_proxied`. Callers do not choose the algorithm. Store capabilities offer
a fixed set of upload modes. S3 offers PUT and multipart; GCS offers PUT; local
storage uses proxied uploads. Helpers select from the advertised capabilities
and limits. Unknown sizes use multipart when available, otherwise proxied upload.

`prepare` and `upload` accept `Uint8Array`. Their streaming forms accept a
`Blob`, `ReadableStream<Uint8Array>`, or `AsyncIterable<Uint8Array>`.
Pass `size_bytes` when known; a Blob supplies its size. Small content stays
inline when advertised, up to the smaller of the server limit and 64 KiB.
Lookahead retains that limit plus one byte and reuses the prefix during upload.
Multipart retains one provider-sized part and at most 10,000 part descriptors.
Sources should yield bounded chunks; the helper reads at most 64 KiB at a time.
Known single-request bodies up to 8 MiB are buffered for browser support.
Larger or unknown bodies require a runtime that supports streaming requests.

Preparation returns `PreparedFile`. `InlinePreparedContent` holds immutable
`inlineContent`; `PreparedContent` holds `contentRef` and optional `contentToken`.
Preparation does not publish a file or extend the upload lifetime. Publishing
returns the commit and its events. For publication retries, retain the prepared
value and use the same `commit_id`, path, actor, preconditions, and other inputs.
Calling `upload` again prepares content again.

Source and payload failures abort without replaying bytes. A failed completion
response leaves the session available for inspection. Upload sources are consumed
once; cancellation returns their iterator or cancels their stream.

Append uses `append_file` in one commit, without an upload or content token.
Empty content and content over 256 KiB fail before any request. Supply a stable
commit ID and identical inputs for retries. Inode and revision preconditions are
optional; a path revision precondition requires the inode precondition. The
generated commit API also accepts `append_file_by_inode`.

`append` accepts `content`, `commit_id`, `expected_inode_id`, and
`expected_revision_no`, along with the namespace and path.

## Downloads and resume

`downloadStream` returns a `ReadableStream<Uint8Array>` in `content`. Consume it
through successful EOF to verify it. Cancel its reader on early exit. Bytes
already consumed are unverified until EOF succeeds. The request's abort signal
and timeout cover metadata and body reads. The default deadline is 60 seconds;
`uploadStream` keeps that deadline through publication.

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

Direct requests carry only signed headers and never follow redirects. Proxied
reads use API authorization and are pinned to the selected revision.

## Proxy

Import `createProxyHandler` from `@loonfs/sdk/proxy`. Configure `serverBaseUrl`,
`token`, and the required `authorize` hook. The proxy forwards
`/v0/capabilities` and the namespace routes for files, uploads, snapshots,
changes, and grep with the path unchanged, and returns 404 for every other
route.

The hook receives the request and the route context, which includes the decoded
`namespaceId`. Any namespace ID in the path reaches LoonFS, so the hook checks
that the caller may use that namespace. Return a `Response` to refuse access, or
an authorization object with one of two choices:

- `principals`, to act for the signed-in user. LoonFS checks the request
  against the namespace's access rows.
- `service: true`, to act on the application's own account. The proxy sends
  `Loonfs-Context: service`, and LoonFS checks no rights.

A hook that returns neither, or both, forwards a request that LoonFS rejects
with `invalid_request`. For example:

```ts
const proxy = createProxyHandler({
    serverBaseUrl: process.env.LOONFS_URL!,
    token: process.env.LOONFS_AUTH_TOKEN!,
    authorize: async (request, context) => {
        const user = await authorizedUser(request, context.namespaceId);
        if (user === undefined) return new Response(null, { status: 403 });
        return { actorId: user.id, principals: user.principals };
    },
});
```

An application without per-user permissions returns
`{ actorId: user.id, service: true }` instead.

The proxy forwards bodies without rewriting JSON. It strips browser credentials,
cookies, `Host`, the `Loonfs-Actor`, `Loonfs-Principals`, and `Loonfs-Context`
headers, and hop-by-hop headers, so the browser can't choose
its own authority. It supplies the configured token and the identity returned
by `authorize`.

## Retries

Generated clients retry connection failures. They retry an error response
from LoonFS only when the response has `Retry-After`. They take an error
response without the LoonFS error envelope to come from another server, such
as a proxy or a load balancer in front of LoonFS, and retry it when the status
is 408, 429, 500, 502, 503, or 504. They never retry operations marked
`not_idempotent` or payload requests, `uploads.putContent` among them. They
retry a request up to five times, and `maxRetries` sets another count.

## Generated API

The client is generated from the LoonFS OpenAPI document. Report issues in the
[LoonFS repository](https://github.com/loonfs/loonfs).

Apache-2.0.
