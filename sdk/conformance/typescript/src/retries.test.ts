import * as assert from "node:assert/strict";
import { test } from "node:test";
import { LoonFSClient } from "../../../generated/typescript/transfers.js";

// The client resends a response from LoonFS, which has x-request-id, only when
// it has Retry-After. It resends another server's response when its status is
// 408, 429, 500, 502, 503 or 504.
type Fixture = { name: string; status: number; headers: Record<string, string>; calls: number };
const fromLoonFS = { "x-request-id": "req_test" };

// Each case's response, and the requests that the client sends for it when it
// may retry once.
const cases: Fixture[] = [
    { name: "loonfs 503 with retry-after", status: 503, headers: { ...fromLoonFS, "retry-after": "1" }, calls: 2 },
    { name: "loonfs 503", status: 503, headers: fromLoonFS, calls: 1 },
    { name: "loonfs 500", status: 500, headers: fromLoonFS, calls: 1 },
    { name: "other 503", status: 503, headers: {}, calls: 2 },
    { name: "other 429", status: 429, headers: {}, calls: 2 },
    { name: "other 501", status: 501, headers: {}, calls: 1 },
    { name: "other 409", status: 409, headers: {}, calls: 1 },
];

for (const fixture of cases) {
    test(`retry rule: ${fixture.name}`, async () => {
        let calls = 0;
        const send: typeof fetch = async () => {
            calls += 1;
            return new Response("unavailable", { status: fixture.status, headers: fixture.headers });
        };
        const client = new LoonFSClient({ baseUrl: "http://api.test", token: "token", fetch: send });
        await assert.rejects(client.capabilities.retrieve({ maxRetries: 1 }));
        assert.equal(calls, fixture.calls);
    });
}
