"""The client resends an error response from LoonFS, which has the error
envelope, only when it has Retry-After, and another server's error response
when its status is 408, 429, 500, 502, 503 or 504."""

import asyncio
import gzip

import httpx
import pytest
from loonfs.core import http_client
from loonfs.core.api_error import ApiError
from loonfs.server import AsyncLoonFS, LoonFS

RETRY_AFTER = {"retry-after": "1"}


def from_loonfs(status, headers):
    envelope = {"code": "server_busy", "message": "busy", "request_id": "req_test"}
    return httpx.Response(status, headers={"x-request-id": "req_test", **headers}, json=envelope)


def from_another_server(status, headers):
    # A proxy can set a request ID of its own.
    return httpx.Response(status, headers={"x-request-id": "edge-123", **headers}, text="unavailable")


# Each case's response, and the requests that the client sends for it when it
# may retry once.
CASES = [
    ("loonfs_503_with_retry_after", from_loonfs, 503, RETRY_AFTER, 2),
    ("loonfs_503", from_loonfs, 503, {}, 1),
    ("loonfs_500", from_loonfs, 500, {}, 1),
    ("other_503", from_another_server, 503, {}, 2),
    ("other_429", from_another_server, 429, {}, 2),
    ("other_501", from_another_server, 501, {}, 1),
    ("other_409", from_another_server, 409, {}, 1),
    ("loonfs_409_with_retry_after", from_loonfs, 409, RETRY_AFTER, 2),
    ("other_409_with_retry_after", from_another_server, 409, RETRY_AFTER, 1),
]


def requests_sent(monkeypatch, respond, call):
    """Returns the bodies of the requests that `call` sends to a server that
    answers each of them with `respond`."""
    monkeypatch.setattr(http_client.time, "sleep", lambda seconds: None)
    bodies = []

    def handle(request):
        bodies.append(request.read())
        return respond()

    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        client = LoonFS(base_url="http://api.test", token="token", httpx_client=http)
        with pytest.raises(ApiError):
            call(client)
    return bodies


@pytest.mark.parametrize(
    "response,status,headers,expected", [case[1:] for case in CASES], ids=[case[0] for case in CASES]
)
def test_retry_rule(monkeypatch, response, status, headers, expected):
    requests = requests_sent(
        monkeypatch,
        lambda: response(status, headers),
        lambda client: client.capabilities.retrieve(request_options={"max_retries": 1}),
    )
    assert len(requests) == expected


def test_default_retry_count(monkeypatch):
    requests = requests_sent(
        monkeypatch,
        lambda: from_another_server(503, {}),
        lambda client: client.capabilities.retrieve(),
    )
    assert len(requests) == 6


@pytest.mark.parametrize(
    "response,status,headers,expected", [case[1:] for case in CASES], ids=[case[0] for case in CASES]
)
def test_a_file_read_follows_the_retry_rule(monkeypatch, response, status, headers, expected):
    def read(client):
        # The client sends the request when the caller starts to read.
        for _chunk in client.files.content("demo", path="/file", request_options={"max_retries": 1}):
            pass

    requests = requests_sent(monkeypatch, lambda: response(status, headers), read)
    assert len(requests) == expected


@pytest.mark.parametrize(
    "response,status,headers,expected", [case[1:] for case in CASES], ids=[case[0] for case in CASES]
)
def test_an_asynchronous_file_read_follows_the_retry_rule(monkeypatch, response, status, headers, expected):
    monkeypatch.setattr(http_client, "_retry_timeout", lambda response, retries: 0)
    requests = []

    def handle(request):
        requests.append(request.url.path)
        return response(status, headers)

    async def read():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = AsyncLoonFS(base_url="http://api.test", token="token", httpx_client=http)
            with pytest.raises(ApiError):
                async for _chunk in client.files.content(
                    "demo", path="/file", request_options={"max_retries": 1}
                ):
                    pass

    asyncio.run(read())
    assert len(requests) == expected


class Body(httpx.SyncByteStream, httpx.AsyncByteStream):
    """A response body that records how many of its bytes the client read, and
    that can fail after its chunks."""

    def __init__(self, chunks, error=None):
        self.chunks = chunks
        self.error = error
        self.bytes_read = 0

    def __iter__(self):
        for chunk in self.chunks:
            self.bytes_read += len(chunk)
            yield chunk
        if self.error is not None:
            raise self.error

    async def __aiter__(self):
        for chunk in self:
            yield chunk


def read_file(monkeypatch, respond):
    """Reads a file from a server that answers request number `n` with
    `respond(n)`, and returns the file's bytes and the number of requests."""
    monkeypatch.setattr(http_client.time, "sleep", lambda seconds: None)
    requests = []

    def handle(request):
        requests.append(request.url.path)
        return respond(len(requests))

    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        client = LoonFS(base_url="http://api.test", token="token", httpx_client=http)
        chunks = client.files.content("demo", path="/file", request_options={"max_retries": 1})
        return b"".join(chunks), len(requests)


def test_a_file_read_resends_a_connection_failure(monkeypatch):
    def respond(request_number):
        if request_number == 1:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, content=b"abc")

    assert read_file(monkeypatch, respond) == (b"abc", 2)


def test_an_asynchronous_file_read_resends_a_connection_failure(monkeypatch):
    monkeypatch.setattr(http_client, "_retry_timeout_from_retries", lambda retries: 0)
    requests = []

    def handle(request):
        requests.append(request.url.path)
        if len(requests) == 1:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, content=b"abc")

    async def read():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = AsyncLoonFS(base_url="http://api.test", token="token", httpx_client=http)
            chunks = client.files.content("demo", path="/file", request_options={"max_retries": 1})
            return b"".join([chunk async for chunk in chunks])

    assert asyncio.run(read()) == b"abc"
    assert len(requests) == 2


def test_a_file_read_does_not_resend_after_the_caller_has_the_response(monkeypatch):
    body = Body([b"ab"], error=httpx.RemoteProtocolError("connection closed"))
    requests = []

    def respond(request_number):
        requests.append(request_number)
        return httpx.Response(200, stream=body)

    with pytest.raises(httpx.RemoteProtocolError):
        read_file(monkeypatch, respond)
    assert requests == [1]


def test_a_file_read_resends_without_the_body_when_the_status_and_the_header_decide(monkeypatch):
    """A 503 with Retry-After is resent whichever server it is from, so the
    client doesn't read its body."""
    unavailable = Body([b"unavailable"])

    def respond(request_number):
        if request_number == 1:
            return httpx.Response(503, headers=RETRY_AFTER, stream=unavailable)
        return httpx.Response(200, content=b"abc")

    assert read_file(monkeypatch, respond) == (b"abc", 2)
    assert unavailable.bytes_read == 0


# A proxy's 4 MiB error body in 64 KiB chunks. The client reads at most 1 MiB
# of an error, plus the rest of the chunk that crosses 1 MiB, before it
# resends the request.
LARGE_ERROR_CHUNKS = [b"x" * (64 * 1024)] * 64


def test_a_file_read_resends_after_reading_at_most_1_mib_of_an_error(monkeypatch):
    unavailable = Body(LARGE_ERROR_CHUNKS)

    def respond(request_number):
        if request_number == 1:
            return httpx.Response(503, stream=unavailable)
        return httpx.Response(200, content=b"abc")

    assert read_file(monkeypatch, respond) == (b"abc", 2)
    assert unavailable.bytes_read == 1024 * 1024 + 64 * 1024


def test_an_asynchronous_file_read_resends_after_reading_at_most_1_mib_of_an_error(monkeypatch):
    monkeypatch.setattr(http_client, "_retry_timeout", lambda response, retries: 0)
    unavailable = Body(LARGE_ERROR_CHUNKS)
    requests = []

    def handle(request):
        requests.append(request.url.path)
        if len(requests) == 1:
            return httpx.Response(503, stream=unavailable)
        return httpx.Response(200, content=b"abc")

    async def read():
        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as http:
            client = AsyncLoonFS(base_url="http://api.test", token="token", httpx_client=http)
            chunks = client.files.content("demo", path="/file", request_options={"max_retries": 1})
            return b"".join([chunk async for chunk in chunks])

    assert asyncio.run(read()) == b"abc"
    assert len(requests) == 2
    assert unavailable.bytes_read == 1024 * 1024 + 64 * 1024


def test_a_file_read_returns_a_final_error_with_its_whole_body(monkeypatch):
    """The client doesn't resend another server's 409 with Retry-After, so the
    error carries the whole body, including the bytes after the 1 MiB that the
    retry rule read."""
    conflict = Body(LARGE_ERROR_CHUNKS)

    def respond(request_number):
        return httpx.Response(409, headers=RETRY_AFTER, stream=conflict)

    with pytest.raises(ApiError) as error:
        read_file(monkeypatch, respond)
    assert error.value.status_code == 409
    assert len(error.value.body) == 4 * 1024 * 1024


@pytest.mark.parametrize("size", [3, 4 * 1024 * 1024])
def test_a_file_read_error_has_no_content_length_of_its_compressed_body(monkeypatch, size):
    """The retry rule decompresses an error's body before the caller reads it,
    so a Content-Length that counts the compressed bytes would be wrong."""
    compressed = gzip.compress(b"x" * size)

    def respond(request_number):
        return httpx.Response(409, headers={"content-encoding": "gzip", **RETRY_AFTER}, content=compressed)

    with pytest.raises(ApiError) as error:
        read_file(monkeypatch, respond)
    assert len(error.value.body) == size
    assert error.value.headers.get("content-length") in (None, str(size))


def test_a_raw_upload_is_sent_once(monkeypatch):
    """A raw upload can read its bytes from an iterator, and the first attempt
    reads the iterator to its end, so the client never resends the request."""
    requests = requests_sent(
        monkeypatch,
        lambda: from_another_server(503, {}),
        lambda client: client.uploads.put_content("demo", "upl_test", request=iter([b"abc"])),
    )
    assert requests == [b"abc"]
