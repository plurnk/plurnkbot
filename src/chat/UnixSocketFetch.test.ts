import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { describe, it } from "node:test";
import { createUnixSocketFetch, parseUnixSocketUrl } from "./UnixSocketFetch.ts";

describe("{§plurnkbot-backend-seam} UnixSocketFetch", () => {
    it("{§plurnkbot-backend-seam} parses http+unix URLs, streams responses, and handles body.cancel() without ERR_INVALID_STATE", async (t) => {
        assert.deepEqual(
            parseUnixSocketUrl("http+unix://%2Ftmp%2Fdaemon.sock/health?a=1"),
            {
                socketPath: "/tmp/daemon.sock",
                origin: "http://localhost",
                path: "/health?a=1",
            },
        );
        assert.equal(parseUnixSocketUrl("http://127.0.0.1:1066/health"), null);

        const dir = await mkdtemp(join(tmpdir(), "plurnkbot-uds-fetch-"));
        t.after(() => rm(dir, { recursive: true, force: true }));
        const socketPath = join(dir, "test.sock");

        const server = createServer((req, res) => {
            if (req.url === "/health") {
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ status: "ok" }));
                return;
            }
            if (req.url === "/stream") {
                res.writeHead(200, { "Content-Type": "text/event-stream" });
                res.flushHeaders();
                res.write("data: hello\n\n");
                return;
            }
            res.writeHead(204);
            res.end();
        });
        await new Promise<void>((resolveReady) => server.listen(socketPath, resolveReady));
        t.after(() => {
            const closed = new Promise<void>((resolveClose) => server.close(() => resolveClose()));
            server.closeAllConnections();
            return closed;
        });

        const udsFetch = createUnixSocketFetch(socketPath);

        // 1. Standard JSON read
        const res1 = await udsFetch("http://plurnk.local/health");
        assert.equal(res1.status, 200);
        assert.deepEqual(await res1.json(), { status: "ok" });

        // 2. Canceling response body before EOF must not double-close ReadableStreamDefaultController
        const res2 = await udsFetch("http://plurnk.local/health");
        assert.equal(res2.status, 200);
        await res2.body?.cancel();

        // 3. Canceling an open SSE stream cleanly destroys the upstream socket without errors
        const res3 = await udsFetch("http://plurnk.local/stream");
        assert.equal(res3.status, 200);
        await res3.body?.cancel();

        // Allow next-tick close events to drain cleanly without uncaught ERR_INVALID_STATE
        await new Promise((r) => setTimeout(r, 25));

        // 4. Null-body 204 status
        const res4 = await udsFetch("http://plurnk.local/empty");
        assert.equal(res4.status, 204);
        assert.equal(res4.body, null);
    });
});
