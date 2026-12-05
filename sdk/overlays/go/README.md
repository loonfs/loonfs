# LoonFS Go SDK

One module for LoonFS server and proxy applications.

## Install

```sh
go get github.com/loonfs/loonfs-sdk-go@latest
```

Choose the package that matches where your code runs.

## Server

```go
package main

import (
	"context"
	"fmt"
	"net/http"
	"os"

	loonfs "github.com/loonfs/loonfs-sdk-go"
	"github.com/loonfs/loonfs-sdk-go/files"
	"github.com/loonfs/loonfs-sdk-go/option"
	"github.com/loonfs/loonfs-sdk-go/server"
)

func main() {
	loon := server.NewClient(
		option.WithBaseURL(os.Getenv("LOONFS_URL")),
		option.WithToken(os.Getenv("LOONFS_AUTH_TOKEN")),
		option.WithActorID(loonfs.String("example-user")),
		option.WithHTTPHeader(http.Header{"Loonfs-Context": []string{"service"}}),
	)

	capabilities, err := loon.Capabilities.Retrieve(context.Background())
	if err != nil {
		panic(err)
	}
	fmt.Println(capabilities.ProtocolVersion)

	commit, err := loon.Files.Upload(context.Background(), files.UploadInput{
		NamespaceID: "demo",
		Path:        "/hello.txt",
		Content:     []byte("hello"),
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(commit.CommitID, commit.Events)
}
```

Every request that reads or changes a namespace's contents sends exactly one
of two headers. `Loonfs-Principals` lists the principals that the request acts
for, and the server checks their rights. `Loonfs-Context: service` acts on the
application's own account, and the server checks no rights. A request that
sends neither or both fails with `invalid_request`. A new namespace has no
access rows and no administrators, so grant the first ones with a commit whose
one operation is `update_access` on `/`, sent in the service context.

Publishing helpers return the commit, including its events. Pass `CommitID`
explicitly if you may retry. Use `option.WithHTTPHeader` with `Loonfs-Actor`
to override the client default for a request.

`client.Files.DownloadStream(ctx, input)` opens a live, verified `io.ReadCloser`
in its `Content` field. Consume it through successful EOF to verify size and
checksum, and always close it. Closing early or cancelling the context releases
the response without claiming verification. A caller deadline covers metadata
and body reads; without one, the operation has a 60-second deadline. Direct and
proxied transfers use the configured HTTP client and the same context. Direct
requests carry only the presigned headers, and do not follow redirects.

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

`client.Files.Download` collects that stream into memory. `client.Files.Upload`
accepts an in-memory byte slice through the same transfer path.
`client.Files.PrepareStream(ctx, namespaceID, reader, sizeBytes)` consumes an
`io.Reader` once and returns prepared content for publication retries. Pass nil
for an unknown size. Small sources are prepared inline when advertised, up to the
smaller of the server limit and 64 KiB. Lookahead consumes at most that limit plus
one byte and preserves the prefix when continuing through an upload. Larger
unknown-size sources use multipart when available, retaining one provider-sized part plus the
lookahead prefix.

Preparation returns `files.PreparedFile`, either `*files.InlinePreparedContent`
(immutable bytes with no upload or expiry) or `*files.PreparedContent`
(uploaded reference and token). Pass either to `UploadPrepared`. Use a type switch
before inspecting staged fields.
`client.Files.UploadStream(ctx, files.StreamUploadInput{...})` prepares and
publishes in one operation. The context covers metadata, bytes and publication;
source and payload failures abort without replaying bytes. A failed completion
response leaves the session available for inspection. The caller owns and
closes the reader, including interrupting any blocking source read. See [reference.md](./reference.md) for the
generated API reference.

## Transfer helpers

The `client.Files` helpers are:

| Helper | Behavior |
| --- | --- |
| `Prepare` | Prepare bytes for publication. |
| `PrepareStream` | Prepare a source once. |
| `Upload` | Prepare and publish bytes. |
| `UploadStream` | Prepare and publish a stream. |
| `UploadPrepared` | Publish retained prepared content. |
| `Download` | Read and verify a file in memory. |
| `DownloadStream` | Read a file with bounded memory and verify at EOF. |
| `Append` | Append 1 byte to 256 KiB in one commit. |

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

`Append` takes `files.AppendInput`, including `Content`, `CommitID`,
`ExpectedInodeID`, and `ExpectedRevisionNo`.

## Proxy

Use the `proxy` package in your backend to forward client requests while
keeping the LoonFS credential on the server. The proxy forwards
`/v0/capabilities` and the namespace routes for files, uploads, snapshots,
changes, and grep with the path unchanged, and returns 404 for every other
route.

Set `Authorize` to check each request and choose the identity that the proxy
stamps on it. The proxy always removes the browser's `Loonfs-Actor`,
`Loonfs-Principals`, and `Loonfs-Context` headers, so the browser can't
choose its own authority. The hook returns one of two
choices:

- `Principals`, to act for the signed-in user. LoonFS checks the request
  against the namespace's access rows.
- `Service: true`, to act on the application's own account. The proxy sends
  `Loonfs-Context: service`, and LoonFS checks no rights.

A hook that returns neither, or both, forwards a request that LoonFS rejects
with `invalid_request`. The `Authorize` hook is required. Any namespace ID in
the path reaches LoonFS, so the hook checks that the caller may use
`route.NamespaceID`. Here, `authorizedUser` checks the application's session
and namespace access, and returns the user's principals.

```go
import (
	"net/http"
	"os"

	"github.com/loonfs/loonfs-sdk-go/proxy"
)

handler, err := proxy.NewHandler(proxy.Config{
	ServerBaseURL: os.Getenv("LOONFS_URL"),
	Token: os.Getenv("LOONFS_AUTH_TOKEN"),
	Authorize: func(r *http.Request, route proxy.RouteContext) (proxy.Authorization, error) {
		user, ok := authorizedUser(r, route.NamespaceID)
		if !ok {
			return proxy.Authorization{}, &proxy.Refusal{Status: http.StatusForbidden}
		}
		return proxy.Authorization{ActorID: user.ID, Principals: user.Principals}, nil
	},
})
if err != nil {
	panic(err)
}
http.Handle("/v0/", handler)
```

An application without per-user permissions returns the service choice instead:

```go
return proxy.Authorization{ActorID: user.ID, Service: true}, nil
```

## Retries

The SDK retries an error response from LoonFS only when the response has
`Retry-After`. It takes an error response without the LoonFS error envelope to
come from another server, such as a proxy or a load balancer in front of
LoonFS, and retries it when the status is 408, 429, 500, 502, 503, or 504. It
never retries operations that LoonFS marks `not_idempotent`, and it never
retries `Uploads.PutContent`, because it can't read the content from an
`io.Reader` twice. It makes up to six attempts, and `option.WithMaxAttempts`
sets another count.

For publication retries, call `client.Files.Prepare(ctx, namespaceID,
payload)` once and retain the returned `files.PreparedFile`. Publish it
with `client.Files.UploadPrepared(ctx, files.PreparedUploadInput{...})`, keeping
the prepared content, commit ID, path, actor, and options identical on every
attempt. Preparation does not create a visible file or extend the upload
lifetime. Calling `Upload` again prepares the source again: it may create a fresh
upload or select a different representation if capabilities changed. Retain the
prepared value for retries, including inline content, and never switch
representations after a failed or uncertain commit.

## Generated code

This SDK is generated from the LoonFS OpenAPI specification. Please report SDK
issues in the [main LoonFS repository](https://github.com/loonfs/loonfs).

## License

Apache-2.0.
