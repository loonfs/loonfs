import * as assert from "node:assert/strict";
import { test } from "node:test";
import { LoonFSClient } from "../../../generated/typescript/transfers.js";

// The client resends an error response from LoonFS, which has the error
// envelope, only when it has Retry-After. It resends another server's error
// response when its status is 408, 429, 500, 502, 503 or 504.
type Fixture = { name: string; fromLoonFS: boolean; status: number; retryAfter?: string; calls: number };

// Each case's response, and the requests that the client sends for it when it
// may retry once.
const cases: Fixture[] = [
    { name: "loonfs 503 with retry-after", fromLoonFS: true, status: 503, retryAfter: "1", calls: 2 },
    { name: "loonfs 503", fromLoonFS: true, status: 503, calls: 1 },
    { name: "loonfs 500", fromLoonFS: true, status: 500, calls: 1 },
    { name: "other 503", fromLoonFS: false, status: 503, calls: 2 },
    { name: "other 429", fromLoonFS: false, status: 429, calls: 2 },
    { name: "other 501", fromLoonFS: false, status: 501, calls: 1 },
    { name: "other 409", fromLoonFS: false, status: 409, calls: 1 },
    { name: "loonfs 409 with retry-after", fromLoonFS: true, status: 409, retryAfter: "1", calls: 2 },
    { name: "other 409 with retry-after", fromLoonFS: false, status: 409, retryAfter: "1", calls: 1 },
];

function respond(fixture: Pick<Fixture, "fromLoonFS" | "status" | "retryAfter">): Response {
    const retryAfter: Record<string, string> =
        fixture.retryAfter === undefined ? {} : { "retry-after": fixture.retryAfter };
    if (fixture.fromLoonFS) {
        return Response.json(
            { code: "server_busy", message: "busy", request_id: "req_test" },
            { status: fixture.status, headers: { "x-request-id": "req_test", ...retryAfter } },
        );
    }
    // A proxy can set a request ID of its own.
    return new Response("unavailable", {
        status: fixture.status,
        headers: { "x-request-id": "edge-123", ...retryAfter },
    });
}

for (const fixture of cases) {
    test(`retry rule: ${fixture.name}`, async () => {
        let calls = 0;
        const send: typeof fetch = async () => {
            calls += 1;
            return respond(fixture);
        };
        const client = new LoonFSClient({ baseUrl: "http://api.test", token: "token", fetch: send });
        await assert.rejects(client.capabilities.retrieve({ maxRetries: 1 }));
        assert.equal(calls, fixture.calls);
    });
}

// A 503 with Retry-After is resent whichever server it is from, so the client
// doesn't read its body.
test("a resend that the status and the header decide does not read the body", async () => {
    let calls = 0;
    let bodyWasRead = false;
    const send: typeof fetch = async () => {
        calls += 1;
        if (calls > 1) {
            return respond({ fromLoonFS: true, status: 404 });
        }
        const body = new ReadableStream<Uint8Array>(
            {
                pull(controller) {
                    bodyWasRead = true;
                    controller.close();
                },
            },
            { highWaterMark: 0 },
        );
        return new Response(body, { status: 503, headers: { "retry-after": "1" } });
    };
    const client = new LoonFSClient({ baseUrl: "http://api.test", token: "token", fetch: send });
    await assert.rejects(client.capabilities.retrieve({ maxRetries: 1 }));
    assert.equal(calls, 2);
    assert.equal(bodyWasRead, false);
});

// The client reads the start of a body to look for the error envelope. A body
// past that length is not from LoonFS, whatever it starts with.
test("a body longer than an error envelope is from another server", async () => {
    let calls = 0;
    const send: typeof fetch = async () => {
        calls += 1;
        return Response.json({ code: "server_busy", message: "a".repeat(2 << 20) }, { status: 503 });
    };
    const client = new LoonFSClient({ baseUrl: "http://api.test", token: "token", fetch: send });
    await assert.rejects(client.capabilities.retrieve({ maxRetries: 1 }));
    assert.equal(calls, 2);
});

// A raw upload can read its bytes from a stream, and the first attempt reads
// the stream to its end, so the client never resends the request.
test("a raw upload is sent once", async () => {
    let calls = 0;
    const send: typeof fetch = async () => {
        calls += 1;
        return respond({ fromLoonFS: false, status: 503 });
    };
    const client = new LoonFSClient({ baseUrl: "http://api.test", token: "token", fetch: send });
    await assert.rejects(client.uploads.putContent(new Uint8Array([1, 2, 3]), "demo", "upl_test"));
    assert.equal(calls, 1);
});
