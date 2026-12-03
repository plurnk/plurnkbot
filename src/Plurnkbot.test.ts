import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, it } from "node:test";
import { ConfigurationError } from "@plurnk/plurnk-meta";
import { readConfig } from "./Config.ts";
import Plurnkbot from "./Plurnkbot.ts";
import type {
    AcpBridgePort,
    PassiveStreamAppendRequest,
    PassiveStreamResult,
    PromptSessionReceipt,
    PromptSessionRequest,
} from "./chat/PlurnkAcpBridge.ts";

class StubAcpBridge implements AcpBridgePort {
    readonly prompts: PromptSessionRequest[] = [];
    async promptSession(request: PromptSessionRequest): Promise<PromptSessionReceipt> {
        this.prompts.push(request);
        return {
            messageId: request.messageId,
            loopId: 1,
            acpSessionId: `1#${request.sessionName}`,
            daemonWorkspaceId: 1,
        };
    }
    async appendPassiveStream(request: PassiveStreamAppendRequest): Promise<PassiveStreamResult> {
        return {
            entryId: 1,
            target: request.target,
            channel: "",
            mimetype: request.mimetype ?? "application/jsonl",
            state: "passive",
            firstLine: 1,
            lines: 1,
            retainedBytes: Buffer.byteLength(request.content, "utf8"),
            created: true,
        };
    }
    async stopOwner(): Promise<void> {}
    async stopAll(): Promise<void> {}
}

describe("{§plurnkbot-runner} Standalone Plurnkbot polling lifecycle and getMe auto-discovery", () => {
    it("{§plurnkbot-runner} auto-discovers botHandle via getMe, deletes stale webhook, long-polls updates without opening a port, and shuts down cleanly", async (t) => {
        const apiCalls: Array<{ method: string; body: Record<string, unknown> }> = [];
        let updatesDelivered = false;
        const pendingPollResponses = new Set<ServerResponse>();

        const fakeTelegramApi = createServer((req: IncomingMessage, res: ServerResponse) => {
            const url = req.url ?? "";
            const method = url.slice(url.lastIndexOf("/") + 1);
            const chunks: Buffer[] = [];
            req.on("data", (chunk: Buffer) => chunks.push(chunk));
            req.on("end", () => {
                const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as Record<
                    string,
                    unknown
                >;
                apiCalls.push({ method, body });

                if (method === "getMe") {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(
                        JSON.stringify({
                            ok: true,
                            result: { id: 999, is_bot: true, first_name: "Local Bot", username: "plurnklocalbot" },
                        }),
                    );
                    return;
                }
                if (method === "deleteWebhook" || method === "setMyCommands" || method === "sendChatAction") {
                    res.writeHead(200, { "Content-Type": "application/json" });
                    res.end(JSON.stringify({ ok: true, result: true }));
                    return;
                }
                if (method === "getUpdates") {
                    if (!updatesDelivered) {
                        updatesDelivered = true;
                        res.writeHead(200, { "Content-Type": "application/json" });
                        res.end(
                            JSON.stringify({
                                ok: true,
                                result: [
                                    {
                                        update_id: 500,
                                        message: {
                                            message_id: 7,
                                            date: 1_700_000_000,
                                            from: { id: 1001, is_bot: false, first_name: "Alice", username: "alice" },
                                            chat: { id: 1001, type: "private" },
                                            text: "hello from polling",
                                        },
                                    },
                                ],
                            }),
                        );
                        return;
                    }
                    // Hold subsequent long-poll open until client aborts on app.stop()
                    pendingPollResponses.add(res);
                    res.once("close", () => pendingPollResponses.delete(res));
                    return;
                }
                res.writeHead(200, { "Content-Type": "application/json" });
                res.end(JSON.stringify({ ok: true, result: { message_id: 1 } }));
            });
        });

        await new Promise<void>((resolve) => fakeTelegramApi.listen(0, "127.0.0.1", () => resolve()));
        const apiPort = (fakeTelegramApi.address() as AddressInfo).port;
        t.after(async () => {
            for (const r of pendingPollResponses) r.destroy();
            pendingPollResponses.clear();
            await new Promise<void>((resolve) => {
                fakeTelegramApi.close(() => resolve());
                fakeTelegramApi.closeIdleConnections?.();
            });
        });

        const acpBridge = new StubAcpBridge();
        const config = readConfig({
            ...process.env,
            PLURNK_URL: "http://127.0.0.1:1066",
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_BOT_HANDLE: "",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_TELEGRAM_API_ORIGIN: `http://127.0.0.1:${apiPort}`,
            PLURNKBOT_TRANSPORT: "polling",
            PLURNKBOT_MCP_ENABLED: "0",
            TELEGRAM_BOT_TOKEN: "123456:poll-secret",
        });

        const app = new Plurnkbot({ config, acpBridge });
        const summary = await app.start();
        t.after(() => app.stop());

        assert.equal(summary.botHandle, "plurnklocalbot");
        assert.equal(summary.transport, "polling");
        assert.equal(summary.httpUrl, null, "polling without MCP opens zero listening ports");
        assert.equal(summary.mcpUrl, null);

        const deadline = Date.now() + 4000;
        while (acpBridge.prompts.length === 0) {
            if (Date.now() > deadline) {
                throw new Error("Timed out waiting for polled DM prompt dispatch");
            }
            await new Promise((r) => setTimeout(r, 15));
        }

        assert.equal(acpBridge.prompts[0].text, "hello from polling");
        assert.equal(acpBridge.prompts[0].ownerId, "1001");
        assert.ok(apiCalls.some((c) => c.method === "getMe"));
        assert.ok(apiCalls.some((c) => c.method === "deleteWebhook"));
        assert.ok(apiCalls.some((c) => c.method === "getUpdates" && c.body.offset === 501));

        // Verify stop() aborts the open long-poll cleanly without hanging
        await app.stop();
    });

    it("{§plurnkbot-runner} fails fast when required runtime secrets or owner IDs are absent", async () => {
        const noOwners = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "",
            TELEGRAM_BOT_TOKEN: "123:abc",
        });
        await assert.rejects(() => new Plurnkbot({ config: noOwners }).start(), ConfigurationError);

        const noToken = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "1001",
            TELEGRAM_BOT_TOKEN: "",
        });
        await assert.rejects(() => new Plurnkbot({ config: noToken }).start(), ConfigurationError);

        const noMcpToken = readConfig({
            ...process.env,
            PLURNKBOT_DB_PATH: ":memory:",
            PLURNKBOT_OWNER_TGIDS: "1001",
            PLURNKBOT_MCP_ENABLED: "1",
            PLURNKBOT_MCP_TOKEN: "",
            TELEGRAM_BOT_TOKEN: "123:abc",
        });
        await assert.rejects(() => new Plurnkbot({ config: noMcpToken }).start(), ConfigurationError);
    });
});
