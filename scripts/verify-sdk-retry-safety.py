#!/usr/bin/env python3
"""Generated SDKs follow the LoonFS response and operation retry rules."""

import json
import re
import sys
from pathlib import Path


REPO_ROOT = Path(__file__).resolve().parents[1]
GENERATED_ROOT = REPO_ROOT / "sdk" / "generated"
SUPPORTED_GROUPS = {"go", "python", "typescript"}


def count_single_attempt_operations(spec_path: Path) -> int:
    """Counts the operations that a generated SDK sends once: the ones marked
    not_idempotent, and the ones whose request body is raw bytes, which an SDK
    can read from a stream that the first attempt reads to its end."""
    spec = json.loads(spec_path.read_text())
    operations = [
        operation
        for path_item in spec["paths"].values()
        for method, operation in path_item.items()
        if method in {"get", "post", "put", "patch", "delete", "options", "head"}
    ]
    single_attempt = 0
    for operation in operations:
        expected = operation.get("x-loonfs-retry") == "not_idempotent" or (
            "application/octet-stream" in operation.get("requestBody", {}).get("content", {})
        )
        if expected != (operation.get("x-fern-retries") == {"disabled": True}):
            operation_id = operation.get("operationId", "<unknown>")
            raise SystemExit(
                f"{operation_id} should {'disable' if expected else 'keep'} generated SDK retries"
            )
        single_attempt += expected
    return single_attempt


def count_token(root: Path, suffix: str, token: str) -> int:
    return sum(
        path.read_text().count(token)
        for path in root.rglob(f"*{suffix}")
        if path.is_file()
    )


def verify_retry_predicate(
    path: Path,
    predicates: tuple[str, ...],
    other_checks: tuple[str, ...],
    retry_budget: str,
    expected_budgets: int = 1,
) -> None:
    """Checks that the SDK resends an error response with the LoonFS error
    envelope only when it has Retry-After, resends any other error response
    on 408, 429, 500, 502, 503 or 504, reads the body only when the two rules
    differ, and makes six attempts by default."""
    source = path.read_text()
    for predicate in predicates:
        actual = source.count(predicate)
        if actual != 1:
            raise SystemExit(f"{path} has {actual} of the retry check {predicate!r}; expected 1")
    for other_check in other_checks:
        if other_check in source:
            raise SystemExit(f"{path} still decides a retry another way: {other_check}")
    if len(re.findall(retry_budget, source, re.MULTILINE)) != expected_budgets:
        raise SystemExit(f"{path} does not default to exactly six HTTP attempts")


def verify_group(group: str) -> None:
    if group not in SUPPORTED_GROUPS:
        choices = "|".join(sorted(SUPPORTED_GROUPS))
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} <{choices}>")

    expected = count_single_attempt_operations(REPO_ROOT / "docs" / "specs" / "openapi.json")
    generated = GENERATED_ROOT / group

    if group == "typescript":
        verify_retry_predicate(
            generated / "core" / "fetcher" / "requestWithRetries.ts",
            (
                "    if (response.status < 400) {\n"
                "        return false;\n"
                "    }\n"
                '    const hasRetryAfter = response.headers.has("retry-after");\n'
                "    const hasResentStatus = [408, 429, 500, 502, 503, 504].includes(response.status);\n"
                "    if (hasRetryAfter !== hasResentStatus && (await hasErrorEnvelope(response))) {\n"
                "        return hasRetryAfter;\n"
                "    }\n"
                "    return hasResentStatus;\n",
                "            if (size > MAX_ERROR_ENVELOPE_BYTES) {\n"
                "                return false;\n",
                '        return typeof body?.code === "string" && typeof body?.message === "string";\n',
                "        if (await isRetryableResponse(response)) {\n",
            ),
            ("statusCode >= 500",),
            r"^\s*const DEFAULT_MAX_RETRIES\s*=\s*5;\s*$",
        )
        # Only generated endpoint clients correspond to operations in the spec.
        # Handwritten transfer helpers independently disable payload retries.
        actual = count_token(generated / "api" / "resources", ".ts", "maxRetries: 0,")
        if actual != expected:
            raise SystemExit(
                f"{group} disables retries at {actual} call sites; expected {expected}"
            )
    elif group == "python":
        verify_retry_predicate(
            generated / "core" / "http_client.py",
            (
                "    if response.status_code < 400:\n"
                "        return False\n"
                "    if _retry_rule_reads_the_body(response) and _has_error_envelope(response):\n"
                '        return "retry-after" in response.headers\n'
                "    return _has_resent_status(response)\n",
                "    return response.status_code in [408, 429, 500, 502, 503, 504]\n",
                "    return response.status_code >= 400 and has_retry_after != _has_resent_status(response)\n",
                '    return isinstance(body, dict) and isinstance(body.get("code"), str) and isinstance(body.get("message"), str)\n',
            ),
            ("status_code >= 500",),
            r"^\s*base_max_retries:\s*int\s*=\s*5,\s*$",
            expected_budgets=2,
        )
        # A file read goes through the synchronous or the asynchronous stream
        # method. Each resends by the same rule, and resends a connection
        # failure, until the caller has the response.
        http_client = (generated / "core" / "http_client.py").read_text()
        for stream_check in (
            "                    if retries >= max_retries or not _should_retry(response=stream):\n"
            "                        caller_has_response = True\n"
            "                        yield stream\n"
            "                        return\n",
            "            except (httpx.ConnectError, httpx.RemoteProtocolError):\n"
            "                # An error from the caller's own read of the response\n"
            "                # arrives here too, and it is final.\n"
            "                if caller_has_response or retries >= max_retries:\n"
            "                    raise\n",
        ):
            streamed = http_client.count(stream_check)
            if streamed != 2:
                raise SystemExit(
                    f"python has {streamed} of the stream retry check {stream_check!r}; expected 2"
                )
        actual = count_token(generated, ".py", "_request_options_with_retries_disabled:")
        expected_call_sites = expected * 2  # Synchronous and asynchronous clients.
        if actual != expected_call_sites:
            raise SystemExit(
                f"python disables retries at {actual} call sites; expected {expected_call_sites}"
            )
    else:
        retrier_path = generated / "internal" / "retrier.go"
        verify_retry_predicate(
            retrier_path,
            (
                "\tif response.StatusCode < http.StatusBadRequest {\n"
                "\t\treturn false\n"
                "\t}\n"
                '\thasRetryAfter := response.Header.Get("Retry-After") != ""\n'
                "\thasResentStatus := false\n"
                "\tswitch response.StatusCode {\n"
                "\tcase http.StatusRequestTimeout,\n",
                "\tif hasRetryAfter != hasResentStatus && hasErrorEnvelope(response) {\n"
                "\t\treturn hasRetryAfter\n"
                "\t}\n"
                "\treturn hasResentStatus\n",
                "\treturn json.NewDecoder(body).Decode(&envelope) == nil && envelope.Code != nil && envelope.Message != nil\n",
            ),
            ("response.StatusCode >= http.StatusInternalServerError",),
            r"^\s*defaultRetryAttempts\s*=\s*6\s*$",
        )
        actual = sum(
            len(re.findall(r"\bDisableRetries:[ \t]+true,", path.read_text()))
            for path in generated.rglob("*.go")
            if path.is_file()
        )
        if actual != expected:
            raise SystemExit(f"go disables retries at {actual} call sites; expected {expected}")

    print(f"Verified generated retry safety for {group}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        choices = "|".join(sorted(SUPPORTED_GROUPS))
        raise SystemExit(f"usage: {Path(sys.argv[0]).name} <{choices}>")
    verify_group(sys.argv[1])
