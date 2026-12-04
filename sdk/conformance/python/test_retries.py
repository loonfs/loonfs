"""The client resends a response from LoonFS only when it has Retry-After, and
another server's response when its status is 408, 429, 500, 502, 503 or 504."""

import httpx
import pytest
from loonfs.core import http_client
from loonfs.core.api_error import ApiError
from loonfs.server import LoonFS

FROM_LOONFS = {"x-request-id": "req_test"}

# Each case's response, and the requests that the client sends for it when it
# may retry once.
CASES = [
    ("loonfs_503_with_retry_after", 503, {**FROM_LOONFS, "retry-after": "1"}, 2),
    ("loonfs_503", 503, FROM_LOONFS, 1),
    ("loonfs_500", 500, FROM_LOONFS, 1),
    ("other_503", 503, {}, 2),
    ("other_429", 429, {}, 2),
    ("other_501", 501, {}, 1),
    ("other_409", 409, {}, 1),
]


def requests_sent(monkeypatch, status, headers, request_options):
    monkeypatch.setattr(http_client.time, "sleep", lambda seconds: None)
    requests = []

    def handle(request):
        requests.append(request.url.path)
        return httpx.Response(status, headers=headers, text="unavailable")

    with httpx.Client(transport=httpx.MockTransport(handle)) as http:
        client = LoonFS(base_url="http://api.test", token="token", httpx_client=http)
        with pytest.raises(ApiError):
            client.capabilities.retrieve(request_options=request_options)
    return len(requests)


@pytest.mark.parametrize(
    "status,headers,expected", [case[1:] for case in CASES], ids=[case[0] for case in CASES]
)
def test_retry_rule(monkeypatch, status, headers, expected):
    assert requests_sent(monkeypatch, status, headers, {"max_retries": 1}) == expected


def test_default_retry_count(monkeypatch):
    assert requests_sent(monkeypatch, 503, {}, None) == 6
