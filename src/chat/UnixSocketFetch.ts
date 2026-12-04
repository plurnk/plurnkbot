// {§plurnkbot-backend-seam}
// Web-standard fetch() adapter over AF_UNIX Unix domain sockets (for plurnk-service PLURNK_SOCKET),
// supporting streaming SSE ReadableStream responses, request bodies, and AbortSignal cancellation.
import { request as httpRequest } from "node:http";

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);

function makeAbortError(signal: AbortSignal): Error {
    const reason: unknown = signal.reason;
    if (reason instanceof Error) return reason;
    return new DOMException(
        typeof reason === "string" && reason.length > 0 ? reason : "The operation was aborted.",
        "AbortError",
    );
}

type FetchBodyInit = NonNullable<Parameters<typeof globalThis.fetch>[1]>["body"];

async function readBodyBytes(body: FetchBodyInit | null | undefined): Promise<Buffer | null> {
    if (body === null || body === undefined) return null;
    if (typeof body === "string") return Buffer.from(body, "utf8");
    if (body instanceof Uint8Array) {
        return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
    }
    if (body instanceof ArrayBuffer) {
        return Buffer.from(body);
    }
    if (ArrayBuffer.isView(body)) {
        return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
    }
    return Buffer.from(await new Response(body).arrayBuffer());
}

export function parseUnixSocketUrl(rawUrl: string): {
    readonly socketPath: string;
    readonly origin: string;
    readonly path: string;
} | null {
    if (!rawUrl.startsWith("http+unix://")) return null;
    const parsed = new URL(rawUrl);
    const socketPath = decodeURIComponent(parsed.hostname);
    if (socketPath.length === 0) return null;
    return {
        socketPath,
        origin: "http://localhost",
        path: `${parsed.pathname || "/"}${parsed.search}`,
    };
}

export function createUnixSocketFetch(socketPath: string): typeof globalThis.fetch {
    return async (input, init) => {
        const reqUrl =
            typeof input === "string"
                ? input
                : input instanceof URL
                  ? input.toString()
                  : input.url;
        const parsed = new URL(reqUrl);
        const method = (
            init?.method ??
            (input instanceof Request ? input.method : "GET")
        ).toUpperCase();
        const signal =
            init?.signal ?? (input instanceof Request ? input.signal : undefined) ?? undefined;
        if (signal?.aborted) {
            throw makeAbortError(signal);
        }

        const mergedHeaders = new Headers(input instanceof Request ? input.headers : undefined);
        if (init?.headers !== undefined) {
            new Headers(init.headers).forEach((value, key) => {
                mergedHeaders.set(key, value);
            });
        }
        const outHeaders: Record<string, string> = {};
        mergedHeaders.forEach((value, key) => {
            outHeaders[key] = value;
        });
        if (outHeaders.host === undefined) {
            outHeaders.host = parsed.host || "localhost";
        }

        let bodyBuffer: Buffer | null = null;
        if (init?.body !== undefined) {
            bodyBuffer = await readBodyBytes(init.body);
        } else if (input instanceof Request && input.body !== null) {
            bodyBuffer = Buffer.from(await input.arrayBuffer());
        }
        if (bodyBuffer !== null && outHeaders["content-length"] === undefined) {
            outHeaders["content-length"] = String(bodyBuffer.byteLength);
        }

        return await new Promise<Response>((resolveResponse, rejectResponse) => {
            let settled = false;
            const req = httpRequest(
                {
                    socketPath,
                    method,
                    path: `${parsed.pathname}${parsed.search}`,
                    headers: outHeaders,
                },
                (res) => {
                    if (settled) {
                        res.destroy();
                        return;
                    }
                    settled = true;
                    const status = res.statusCode ?? 500;
                    const responseHeaders = new Headers();
                    for (const [key, rawValue] of Object.entries(res.headers)) {
                        if (rawValue === undefined) continue;
                        if (Array.isArray(rawValue)) {
                            for (const item of rawValue) {
                                responseHeaders.append(key, item);
                            }
                        } else {
                            responseHeaders.set(key, rawValue);
                        }
                    }

                    if (method === "HEAD" || NULL_BODY_STATUSES.has(status)) {
                        res.resume();
                        signal?.removeEventListener("abort", onAbort);
                        resolveResponse(
                            new Response(null, {
                                status,
                                statusText: res.statusMessage ?? "",
                                headers: responseHeaders,
                            }),
                        );
                        return;
                    }

                    let closed = false;
                    let onStreamAbort: (() => void) | null = null;
                    const bodyStream = new ReadableStream<Uint8Array>({
                        start(controller) {
                            const finish = (): void => {
                                if (closed) return;
                                closed = true;
                                if (onStreamAbort !== null) {
                                    signal?.removeEventListener("abort", onStreamAbort);
                                }
                                controller.close();
                            };
                            const fail = (err: unknown): void => {
                                if (closed) return;
                                closed = true;
                                if (onStreamAbort !== null) {
                                    signal?.removeEventListener("abort", onStreamAbort);
                                }
                                controller.error(err);
                            };
                            onStreamAbort = (): void => {
                                const err = makeAbortError(signal!);
                                res.destroy();
                                req.destroy();
                                fail(err);
                            };
                            if (signal !== undefined) {
                                if (signal.aborted) {
                                    onStreamAbort();
                                    return;
                                }
                                signal.addEventListener("abort", onStreamAbort, { once: true });
                            }
                            res.on("data", (chunk: Buffer | string) => {
                                if (closed) return;
                                const bytes =
                                    typeof chunk === "string"
                                        ? new TextEncoder().encode(chunk)
                                        : new Uint8Array(
                                              chunk.buffer,
                                              chunk.byteOffset,
                                              chunk.byteLength,
                                          );
                                controller.enqueue(bytes);
                                if ((controller.desiredSize ?? 1) <= 0) {
                                    res.pause();
                                }
                            });
                            res.once("end", finish);
                            res.once("close", () => {
                                if (!closed) {
                                    finish();
                                }
                            });
                            res.once("error", fail);
                        },
                        pull() {
                            res.resume();
                        },
                        cancel() {
                            closed = true;
                            if (onStreamAbort !== null) {
                                signal?.removeEventListener("abort", onStreamAbort);
                            }
                            res.destroy();
                            req.destroy();
                        },
                    });

                    signal?.removeEventListener("abort", onAbort);
                    resolveResponse(
                        new Response(bodyStream, {
                            status,
                            statusText: res.statusMessage ?? "",
                            headers: responseHeaders,
                        }),
                    );
                },
            );

            const onAbort = (): void => {
                if (settled) return;
                settled = true;
                req.destroy();
                rejectResponse(makeAbortError(signal!));
            };
            signal?.addEventListener("abort", onAbort, { once: true });

            req.once("error", (err) => {
                if (settled) return;
                settled = true;
                signal?.removeEventListener("abort", onAbort);
                rejectResponse(err);
            });

            if (bodyBuffer !== null && bodyBuffer.byteLength > 0) {
                req.end(bodyBuffer);
            } else {
                req.end();
            }
        });
    };
}
