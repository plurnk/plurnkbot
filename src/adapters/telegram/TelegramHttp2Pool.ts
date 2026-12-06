// {§plurnkbot-chat-bridge}
// Built-in zero-dependency HTTP/2 persistent session pool for https: Telegram Bot API origins.
// Multiplexes concurrent independent Bot API POST/GET requests as binary H2 streams over one
// warm TLS connection, auto-reconnecting on GOAWAY/close/idle timeout and falling back cleanly
// to globalThis.fetch if the remote endpoint does not negotiate ALPN h2.
import {
    connect as connectHttp2,
    constants as http2Constants,
    type ClientHttp2Session,
    type SecureClientSessionOptions,
} from "node:http2";

const NULL_BODY_STATUSES = new Set([101, 204, 205, 304]);
const DEFAULT_IDLE_TIMEOUT_MS = 60_000;

function makeAbortError(signal: AbortSignal): Error {
    const reason: unknown = signal.reason;
    if (reason instanceof Error) return reason;
    return new DOMException(
        typeof reason === "string" && reason.length > 0 ? reason : "The operation was aborted.",
        "AbortError",
    );
}

type FetchBodyInit = NonNullable<Parameters<typeof globalThis.fetch>[1]>["body"];

async function readRequestBody(body: FetchBodyInit | null | undefined): Promise<Buffer | null> {
    if (body === null || body === undefined) return null;
    if (typeof body === "string") return Buffer.from(body, "utf8");
    if (body instanceof Uint8Array) {
        return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
    }
    if (body instanceof ArrayBuffer) return Buffer.from(body);
    if (ArrayBuffer.isView(body)) {
        return Buffer.from(body.buffer, body.byteOffset, body.byteLength);
    }
    return Buffer.from(await new Response(body).arrayBuffer());
}

export interface TelegramHttp2PoolOptions {
    readonly idleTimeoutMs?: number;
    readonly connectOptions?: SecureClientSessionOptions;
    readonly fallbackFetch?: typeof globalThis.fetch;
}

export default class TelegramHttp2Pool {
    readonly #origin: string;
    readonly #authority: string;
    readonly #idleTimeoutMs: number;
    readonly #connectOptions: SecureClientSessionOptions | undefined;
    readonly #fallbackFetch: typeof globalThis.fetch;

    #session: ClientHttp2Session | null = null;
    #connecting: Promise<ClientHttp2Session | null> | null = null;
    #h2Unsupported = false;
    #closed = false;
    #sessionCount = 0;

    constructor(origin: string, options: TelegramHttp2PoolOptions = {}) {
        const parsed = new URL(origin);
        this.#origin = parsed.origin;
        this.#authority = parsed.host;
        this.#idleTimeoutMs = Math.max(1_000, options.idleTimeoutMs ?? DEFAULT_IDLE_TIMEOUT_MS);
        this.#connectOptions = options.connectOptions;
        this.#fallbackFetch = options.fallbackFetch ?? globalThis.fetch.bind(globalThis);
    }

    get sessionCount(): number {
        return this.#sessionCount;
    }

    readonly fetch: typeof globalThis.fetch = async (input, init) => {
        const reqUrl =
            typeof input === "string"
                ? input
                : input instanceof URL
                  ? input.toString()
                  : input.url;
        const parsed = new URL(reqUrl);
        if (this.#closed || this.#h2Unsupported || parsed.origin !== this.#origin) {
            return await this.#fallbackFetch(input, init);
        }

        const signal =
            init?.signal ?? (input instanceof Request ? input.signal : undefined) ?? undefined;
        if (signal?.aborted) {
            throw makeAbortError(signal);
        }

        const session = await this.#acquireSession();
        if (session === null) {
            return await this.#fallbackFetch(input, init);
        }

        const method = (
            init?.method ?? (input instanceof Request ? input.method : "GET")
        ).toUpperCase();
        const mergedHeaders = new Headers(input instanceof Request ? input.headers : undefined);
        if (init?.headers !== undefined) {
            new Headers(init.headers).forEach((value, key) => {
                mergedHeaders.set(key, value);
            });
        }

        let bodyBytes: Buffer | null = null;
        if (init?.body !== undefined) {
            bodyBytes = await readRequestBody(init.body);
        } else if (input instanceof Request && input.body !== null) {
            bodyBytes = Buffer.from(await input.arrayBuffer());
        }

        const h2Headers: Record<string, string> = {
            [http2Constants.HTTP2_HEADER_METHOD]: method,
            [http2Constants.HTTP2_HEADER_PATH]: `${parsed.pathname}${parsed.search}`,
            [http2Constants.HTTP2_HEADER_SCHEME]: parsed.protocol.slice(0, -1),
            [http2Constants.HTTP2_HEADER_AUTHORITY]: this.#authority,
        };
        mergedHeaders.forEach((value, key) => {
            const lower = key.toLowerCase();
            if (
                lower === "connection" ||
                lower === "keep-alive" ||
                lower === "transfer-encoding" ||
                lower === "upgrade" ||
                lower === "host"
            ) {
                return;
            }
            h2Headers[lower] = value;
        });
        if (bodyBytes !== null && h2Headers["content-length"] === undefined) {
            h2Headers["content-length"] = String(bodyBytes.byteLength);
        }

        return await this.#dispatchStream(session, method, h2Headers, bodyBytes, signal);
    };

    close(): void {
        this.#closed = true;
        const current = this.#session;
        this.#session = null;
        this.#connecting = null;
        if (current !== null && !current.closed && !current.destroyed) {
            current.close();
        }
    }

    async #acquireSession(): Promise<ClientHttp2Session | null> {
        if (this.#closed || this.#h2Unsupported) return null;
        if (
            this.#session !== null &&
            !this.#session.closed &&
            !this.#session.destroyed
        ) {
            return this.#session;
        }
        if (this.#connecting !== null) {
            return await this.#connecting;
        }
        const task = new Promise<ClientHttp2Session | null>((resolve) => {
            let settled = false;
            const session = connectHttp2(this.#origin, this.#connectOptions);
            this.#sessionCount += 1;
            session.unref();
            session.setTimeout(this.#idleTimeoutMs, () => {
                if (this.#session === session) {
                    this.#session = null;
                }
                if (!session.closed && !session.destroyed) {
                    session.close();
                }
            });

            const evict = (): void => {
                if (this.#session === session) {
                    this.#session = null;
                }
            };

            session.once("connect", () => {
                const alpn = session.alpnProtocol;
                if (alpn !== undefined && alpn !== "" && alpn !== "h2") {
                    this.#h2Unsupported = true;
                    evict();
                    session.destroy();
                    if (!settled) {
                        settled = true;
                        resolve(null);
                    }
                    return;
                }
                this.#session = session;
                if (!settled) {
                    settled = true;
                    resolve(session);
                }
            });

            session.once("goaway", () => {
                evict();
            });
            session.once("close", () => {
                evict();
                if (!settled) {
                    settled = true;
                    resolve(null);
                }
            });
            session.once("frameError", () => {
                evict();
                session.destroy();
            });
            session.on("error", () => {
                evict();
                if (!settled) {
                    settled = true;
                    resolve(null);
                }
            });
        }).finally(() => {
            this.#connecting = null;
        });
        this.#connecting = task;
        return await task;
    }

    async #dispatchStream(
        session: ClientHttp2Session,
        method: string,
        headers: Readonly<Record<string, string>>,
        bodyBytes: Buffer | null,
        signal?: AbortSignal,
    ): Promise<Response> {
        return await new Promise<Response>((resolveResponse, rejectResponse) => {
            let headersReceived = false;
            let stream;
            try {
                stream = session.request(headers, {
                    endStream: bodyBytes === null || bodyBytes.byteLength === 0,
                });
            } catch (error) {
                if (this.#session === session) {
                    this.#session = null;
                }
                rejectResponse(error);
                return;
            }

            const onAbort = (): void => {
                stream.close(http2Constants.NGHTTP2_CANCEL);
                if (!headersReceived) {
                    headersReceived = true;
                    rejectResponse(makeAbortError(signal!));
                }
            };
            signal?.addEventListener("abort", onAbort, { once: true });

            stream.once("response", (rawHeaders) => {
                if (headersReceived) return;
                headersReceived = true;
                const statusRaw = rawHeaders[http2Constants.HTTP2_HEADER_STATUS];
                const status = typeof statusRaw === "number" ? statusRaw : Number(statusRaw ?? 500);
                const responseHeaders = new Headers();
                for (const [key, value] of Object.entries(rawHeaders)) {
                    if (key.startsWith(":") || value === undefined) continue;
                    if (Array.isArray(value)) {
                        for (const item of value) {
                            responseHeaders.append(key, String(item));
                        }
                    } else {
                        responseHeaders.set(key, String(value));
                    }
                }

                if (method === "HEAD" || NULL_BODY_STATUSES.has(status)) {
                    stream.resume();
                    signal?.removeEventListener("abort", onAbort);
                    resolveResponse(new Response(null, { status, headers: responseHeaders }));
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
                            stream.close(http2Constants.NGHTTP2_CANCEL);
                            fail(makeAbortError(signal!));
                        };
                        if (signal !== undefined) {
                            if (signal.aborted) {
                                onStreamAbort();
                                return;
                            }
                            signal.addEventListener("abort", onStreamAbort, { once: true });
                        }
                        stream.on("data", (chunk: Buffer | string) => {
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
                                stream.pause();
                            }
                        });
                        stream.once("end", finish);
                        stream.once("close", () => {
                            if (!closed) finish();
                        });
                        stream.once("error", fail);
                    },
                    pull() {
                        stream.resume();
                    },
                    cancel() {
                        closed = true;
                        if (onStreamAbort !== null) {
                            signal?.removeEventListener("abort", onStreamAbort);
                        }
                        stream.close(http2Constants.NGHTTP2_CANCEL);
                    },
                });

                signal?.removeEventListener("abort", onAbort);
                resolveResponse(new Response(bodyStream, { status, headers: responseHeaders }));
            });

            stream.once("error", (err) => {
                signal?.removeEventListener("abort", onAbort);
                if (!headersReceived) {
                    headersReceived = true;
                    rejectResponse(err);
                }
            });

            stream.once("close", () => {
                signal?.removeEventListener("abort", onAbort);
                if (!headersReceived) {
                    headersReceived = true;
                    rejectResponse(
                        signal?.aborted
                            ? makeAbortError(signal)
                            : new Error("HTTP/2 stream closed before response headers."),
                    );
                }
            });

            if (bodyBytes !== null && bodyBytes.byteLength > 0) {
                stream.end(bodyBytes);
            }
        });
    }
}
